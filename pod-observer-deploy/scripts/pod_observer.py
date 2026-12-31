"""
pod_observer.py. Async Python functions for Kubernetes pod observation.

Each function:
  - Runs kubectl via asyncio subprocess (non-blocking)
  - Returns a typed Pydantic model (never raw strings)
  - Is JSON-serialisable for Claude tool_result payloads

Designed to be used standalone OR as the execution layer behind Claude tool calls.
See k8s_tools.py for the Claude API integration.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import logging
import os
import re
import ssl
from datetime import datetime, timezone
from typing import Any, Optional

from models import (
    ConfigRefCheck,
    ContainerCreatingStatus,
    ContainerStatus,
    ContainerTerminatedState,
    ContainerWaitingState,
    CrashDiagnosis,
    DeploymentConditionStatus,
    EndpointMismatch,
    EndpointStatus,
    EventType,
    FailureClass,
    HPAStatus,
    K8sEvent,
    NamespaceHealthReport,
    NamespacePod,
    NodeCondition,
    NodePressureCheck,
    PDBStatus,
    PendingDiagnosis,
    PodLogs,
    PodPhase,
    PodStatus,
    QuotaStatus,
    ResourceRequest,
    ResourceUsage,
    ContainerResources,
)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

logger = logging.getLogger("pod-observer")
KUBECTL_TIMEOUT_S = float(os.environ.get("KUBECTL_TIMEOUT_SECONDS", "60"))
# Each kubectl is its own ~40-60 MB process; cap how many run at once so a busy
# incident plus several dashboards can't push Pod Observer past its memory limit.
_KUBECTL_SLOTS = asyncio.Semaphore(int(os.environ.get("KUBECTL_MAX_CONCURRENT", "6")))
MAX_LOG_LINES = 10_000
KUBECTL_VERSIONS: dict = {}          # filled at startup by check_kubectl_version()


async def check_kubectl_version() -> dict:
    """kubectl is supported within one minor version of the API server; record whether this pairing is."""
    rc, v, err = await _kubectl_json("version")
    if rc != 0:
        KUBECTL_VERSIONS.update(error=err[:200])
        return KUBECTL_VERSIONS
    client, server = v.get("clientVersion", {}), v.get("serverVersion", {})
    minor = lambda d: int(re.sub(r"\D.*", "", d.get("minor", "0")) or 0)
    KUBECTL_VERSIONS.update(client=client.get("gitVersion"), server=server.get("gitVersion"),
                            supported=abs(minor(client) - minor(server)) <= 1)
    return KUBECTL_VERSIONS


def _deadline(args: tuple[str, ...]) -> float:
    """A call with its own --timeout=Ns (rollout status) gets N + 30 s; everything else KUBECTL_TIMEOUT_S."""
    for a in args:
        m = re.fullmatch(r"--timeout=(\d+)s", a)
        if m:
            return int(m.group(1)) + 30
    return KUBECTL_TIMEOUT_S


# A Kubernetes object name (DNS-1123 subdomain; namespaces, containers and nodes are
# stricter subsets). Every name from outside. An API request, a Claude tool call:
# must match before it becomes kubectl argv, so "--all" can't be read as a flag.
NAME_PATTERN = r"[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?"
_NAME_RE = re.compile(NAME_PATTERN)


def is_name(value: str) -> bool:
    return bool(_NAME_RE.fullmatch(value))


async def _kubectl(*args: str) -> tuple[int, str, str]:
    """
    Run kubectl with the given args. Returns (returncode, stdout, stderr).
    Never raises. Callers check returncode. A call that hangs (slow API server,
    stuck auth plugin) is killed at its deadline, so it can't hold a watcher slot forever.
    """
    cmd = ["kubectl", *args]
    async with _KUBECTL_SLOTS:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        limit = _deadline(args)
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), limit)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return 124, "", f"kubectl {' '.join(args[:2])} timed out after {limit:.0f}s"
    # replace: a pod may log bytes that aren't UTF-8, and that must not stop its diagnosis
    return proc.returncode, stdout.decode(errors="replace").strip(), stderr.decode(errors="replace").strip()


async def _kubectl_json(*args: str) -> tuple[int, Any, str]:
    """Run kubectl -o json and parse the result. Returns (returncode, parsed_obj, stderr)."""
    rc, out, err = await _kubectl(*args, "-o", "json")
    if rc != 0:
        return rc, {}, err
    try:
        return rc, json.loads(out), err
    except json.JSONDecodeError:
        return 1, {}, f"JSON parse error: {out[:200]}"


def _parse_container_state(state_dict: dict) -> tuple[str, Optional[ContainerWaitingState], Optional[ContainerTerminatedState]]:
    """Parse a .status.containerStatuses[].state dict -> (state_name, waiting, terminated)."""
    if "running" in state_dict:
        return "running", None, None
    if "waiting" in state_dict:
        w = state_dict["waiting"]
        return "waiting", ContainerWaitingState(
            reason=w.get("reason"),
            message=w.get("message"),
        ), None
    if "terminated" in state_dict:
        return "terminated", None, _terminated(state_dict["terminated"])
    return "unknown", None, None


def _terminated(t: dict) -> ContainerTerminatedState:
    return ContainerTerminatedState(
        exit_code=t.get("exitCode", -1),
        reason=t.get("reason"),
        message=t.get("message"),
        started_at=t.get("startedAt"),
        finished_at=t.get("finishedAt"),
        signal=t.get("signal"),
    )


def _parse_last_state(last_state_dict: dict) -> Optional[ContainerTerminatedState]:
    if not last_state_dict or "terminated" not in last_state_dict:
        return None
    return _terminated(last_state_dict["terminated"])


def _parse_container_statuses(raw_statuses: list[dict]) -> list[ContainerStatus]:
    result = []
    for cs in raw_statuses:
        state_name, waiting, terminated = _parse_container_state(cs.get("state", {}))
        last_state = _parse_last_state(cs.get("lastState", {}))
        result.append(ContainerStatus(
            name=cs["name"],
            ready=cs.get("ready", False),
            restart_count=cs.get("restartCount", 0),
            image=cs.get("image", ""),
            state=state_name,
            waiting=waiting,
            terminated=terminated,
            last_state=last_state,
            started_at=(cs.get("state", {}).get("running") or {}).get("startedAt"),
        ))
    return result


def _event_time(ev: dict) -> Optional[str]:
    """When it last happened. Newer reporters (the scheduler) leave lastTimestamp null and set eventTime / series."""
    return (ev.get("lastTimestamp") or (ev.get("series") or {}).get("lastObservedTime") or ev.get("eventTime")
            or ev.get("metadata", {}).get("creationTimestamp"))


def _events_from_json(items: list[dict], filter_type: Optional[str] = None) -> list[K8sEvent]:
    events = []
    for ev in items:
        etype = ev.get("type", "Normal")
        if filter_type and etype != filter_type:
            continue
        events.append(K8sEvent(
            type=EventType.WARNING if etype == "Warning" else EventType.NORMAL,
            reason=ev.get("reason", ""),
            message=ev.get("message", ""),
            count=ev.get("count") or (ev.get("series") or {}).get("count") or 1,
            first_time=ev.get("firstTimestamp") or ev.get("eventTime"),
            last_time=_event_time(ev),
            component=ev.get("source", {}).get("component"),
        ))
    # newest first
    events.sort(key=lambda e: e.last_time or "", reverse=True)
    return events


def _infer_failure_hint(container_statuses: list[ContainerStatus]) -> Optional[str]:
    for cs in container_statuses:
        if cs.waiting and cs.waiting.reason:
            return cs.waiting.reason
        if cs.last_state and cs.last_state.reason:
            return cs.last_state.reason
    return None


def _parse_k8s_quantity(qty: Optional[str]) -> float:
    """Best-effort parser for k8s resource quantities: cpu millicores, memory bytes, or plain counts."""
    if not qty:
        return 0.0
    qty = str(qty)
    if qty.endswith("m"):
        try:
            return float(qty[:-1]) / 1000
        except ValueError:
            return 0.0
    units = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4, "Pi": 1024**5,
             "k": 1000, "K": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4, "P": 1000**5}
    for suffix, mult in units.items():
        if qty.endswith(suffix):
            try:
                return float(qty[:-len(suffix)]) * mult
            except ValueError:
                return 0.0
    try:
        return float(qty)
    except ValueError:
        return 0.0


def _quota_at_or_over(used: Optional[str], hard: Optional[str]) -> bool:
    return _parse_k8s_quantity(used) >= _parse_k8s_quantity(hard)


# ---------------------------------------------------------------------------
# Public observer functions
# ---------------------------------------------------------------------------

async def get_pod_status(pod: str, namespace: str = "default") -> PodStatus:
    """
    Return the full status of a single pod: phase, conditions, container states,
    restart counts, and a failure hint.
    """
    rc, data, err = await _kubectl_json("get", "pod", pod, "-n", namespace)
    if rc != 0:
        return PodStatus(
            pod=pod, namespace=namespace, phase=PodPhase.UNKNOWN,
            failure_hint=f"kubectl error: {err}",
        )

    status = data.get("status", {})
    spec   = data.get("spec", {})
    meta   = data.get("metadata", {})

    phase_raw = status.get("phase", "Unknown")
    try:
        phase = PodPhase(phase_raw)
    except ValueError:
        phase = PodPhase.UNKNOWN

    # Conditions -> dict (+ when Ready / PodScheduled last changed)
    conditions = {
        c["type"]: c["status"]
        for c in status.get("conditions", [])
    }
    since = {c["type"]: c.get("lastTransitionTime") for c in status.get("conditions", [])}

    container_statuses      = _parse_container_statuses(status.get("containerStatuses", []))
    init_container_statuses = _parse_container_statuses(status.get("initContainerStatuses", []))

    total_restarts = sum(cs.restart_count for cs in container_statuses)
    ready = conditions.get("Ready", "False") == "True"

    failure_hint = _infer_failure_hint(container_statuses) if not ready else None

    return PodStatus(
        pod=pod,
        namespace=namespace,
        phase=phase,
        node=spec.get("nodeName"),
        pod_ip=status.get("podIP"),
        ready=ready,
        total_restarts=total_restarts,
        container_statuses=container_statuses,
        init_container_statuses=init_container_statuses,
        conditions=conditions,
        start_time=status.get("startTime"),
        reason=status.get("reason"),
        deletion_timestamp=meta.get("deletionTimestamp"),
        failure_hint=failure_hint,
        ready_since=since.get("Ready"),
        scheduled_since=since.get("PodScheduled"),
        labels=meta.get("labels") or {},
        finalizers=meta.get("finalizers") or [],
        image_pull_secrets=[s.get("name", "") for s in spec.get("imagePullSecrets") or []],
    )


async def resolve_owning_workload(pod: str, namespace: str = "default") -> Optional[tuple[str, str]]:
    """
    (kind, name) of the controller that owns this pod. ("Deployment", …) via
    its ReplicaSet, ("StatefulSet", …) or ("DaemonSet", …). None for bare pods,
    Jobs, or when the chain can't be resolved.
    """
    rc, pod_data, _ = await _kubectl_json("get", "pod", pod, "-n", namespace)
    if rc != 0:
        return None
    owners = pod_data.get("metadata", {}).get("ownerReferences", []) or []
    owner = next((o for o in owners if o.get("controller")), owners[0] if owners else None)
    if not owner:
        return None
    if owner.get("kind") in ("StatefulSet", "DaemonSet"):
        return owner["kind"], owner["name"]
    if owner.get("kind") != "ReplicaSet":
        return None
    rc, rs_data, _ = await _kubectl_json("get", "replicaset", owner["name"], "-n", namespace)
    if rc != 0:
        return None
    rs_owners = rs_data.get("metadata", {}).get("ownerReferences", []) or []
    dep_owner = next((o for o in rs_owners if o.get("kind") == "Deployment"), None)
    return ("Deployment", dep_owner["name"]) if dep_owner else None


def gitops_manager(metadata: dict) -> Optional[str]:
    """Which GitOps controller owns this object, from its labels/annotations. None if it isn't GitOps-managed."""
    labels = metadata.get("labels") or {}
    annotations = metadata.get("annotations") or {}
    if "argocd.argoproj.io/instance" in labels:
        return f"Argo CD app '{labels['argocd.argoproj.io/instance']}'"
    if "argocd.argoproj.io/tracking-id" in annotations:       # "<app>:<group>/<kind>:<ns>/<name>"
        return f"Argo CD app '{annotations['argocd.argoproj.io/tracking-id'].split(':', 1)[0]}'"
    for key, what in (("kustomize.toolkit.fluxcd.io/name", "Flux Kustomization"),
                      ("helm.toolkit.fluxcd.io/name", "Flux HelmRelease")):
        if key in labels:
            return f"{what} '{labels[key]}'"
    return None


OPT_OUT_KEY = "pod-observer.io/auto-remediate"


def opted_out(metadata: dict) -> bool:
    """True if the object carries pod-observer.io/auto-remediate: "false" as a label or annotation."""
    return any(str((metadata.get(src) or {}).get(OPT_OUT_KEY, "")).lower() == "false"
               for src in ("labels", "annotations"))


# Opt-ins for fixes with a cost, as annotations on the workload (or the Job / CronJob).
# The caps are the opt-in: no annotation, no fix.
ALLOW_KEY           = "pod-observer.io/allow"              # comma list: rerun-job, recreate, force-delete, restart-on-config-change
MAX_REPLICAS_KEY    = "pod-observer.io/max-replicas"       # L1 may scale up to this many
MAX_VOLUME_SIZE_KEY = "pod-observer.io/max-volume-size"    # L1 may grow a full volume up to this, e.g. 50Gi


def allows(metadata: dict, what: str) -> bool:
    """True if the object's pod-observer.io/allow annotation lists `what`."""
    value = (metadata.get("annotations") or {}).get(ALLOW_KEY) or ""
    return what in [v.strip() for v in str(value).split(",")]


PAUSE_KEY = "pod-observer.io/pause-until"


def paused_until(metadata: dict) -> Optional[str]:
    """The object's pod-observer.io/pause-until annotation (RFC 3339) if it's still in the future, else None."""
    value = (metadata.get("annotations") or {}).get(PAUSE_KEY)
    try:
        until = datetime.fromisoformat(str(value).replace("Z", "+00:00")) if value else None
    except ValueError:
        return None
    return value if until and until > datetime.now(timezone.utc) else None


class Unreadable(RuntimeError):
    """kubectl failed, so nothing is known about the object. Not the same as "it has no opt-out label"."""


async def get_metadata(kind: str, name: str, namespace: Optional[str] = None) -> dict:
    """metadata of any object (e.g. a workload, or a Namespace with namespace=None); {} if it's gone. Raises Unreadable."""
    rc, data, err = await _kubectl_json("get", kind.lower(), name, *(["-n", namespace] if namespace else []))
    if rc != 0 and "(NotFound)" not in err:
        raise Unreadable(f"couldn't read {kind.lower()}/{name}: {err.strip()[:200]}")
    return data.get("metadata", {}) if rc == 0 else {}


async def get_gitops_manager(kind: str, name: str, namespace: str = "default", strict: bool = False) -> Optional[str]:
    """gitops_manager() for a live workload (kind: Deployment / StatefulSet / DaemonSet). strict: raise Unreadable, for L1."""
    try:
        return gitops_manager(await get_metadata(kind, name, namespace))
    except Unreadable:
        if strict:
            raise
        return None


async def resolve_owning_deployment(pod: str, namespace: str = "default") -> Optional[str]:
    """Owning Deployment name, or None if the pod isn't Deployment-managed."""
    owner = await resolve_owning_workload(pod, namespace)
    return owner[1] if owner and owner[0] == "Deployment" else None


async def get_pod_logs(
    pod: str,
    namespace: str = "default",
    container: Optional[str] = None,
    previous: bool = False,
    tail: int = 100,
) -> PodLogs:
    """
    Fetch pod logs. Set previous=True to get the last crashed container's output.
    Returns structured PodLogs with lines as a list.
    """
    tail = max(1, min(tail, MAX_LOG_LINES))      # --tail=-1 is the WHOLE log, read into our memory
    args = ["logs", pod, "-n", namespace, f"--tail={tail}"]
    if container:
        args += ["-c", container]
    if previous:
        args += ["--previous"]

    rc, out, err = await _kubectl(*args)

    # If no container specified, figure out the first one
    resolved_container = container or pod  # best effort

    # Some runtimes (e.g. Docker) exit 0 but print this instead of the logs of a
    # container that has already been cleaned up. That's an error, not log content.
    if rc == 0 and out.startswith("unable to retrieve container logs"):
        rc, err = 1, out
    if rc != 0:
        return PodLogs(
            pod=pod, namespace=namespace,
            container=resolved_container,
            previous=previous,
            lines=[f"[error] {err}"],
        )

    lines = out.splitlines()
    return PodLogs(
        pod=pod,
        namespace=namespace,
        container=resolved_container,
        previous=previous,
        lines=lines,
        truncated=len(lines) >= tail,
    )


async def get_pod_events(pod: str, namespace: str = "default") -> list[K8sEvent]:
    """
    Return all events involving this pod, sorted newest first.
    """
    rc, data, _ = await _kubectl_json(
        "get", "events", "-n", namespace,
        f"--field-selector=involvedObject.name={pod}",
    )
    if rc != 0 or not data:
        return []
    return _events_from_json(data.get("items", []))


def pod_gone(status: PodStatus) -> bool:
    """The API server said the pod doesn't exist. Any other kubectl error also reads as phase Unknown, but proves nothing."""
    return status.phase == PodPhase.UNKNOWN and "(NotFound)" in (status.failure_hint or "")


async def get_namespace_pods(
    namespace: str = "default",
    all_namespaces: bool = False,
    strict: bool = False,
) -> list[NamespacePod]:
    """
    List all pods in a namespace (or cluster-wide). Returns structured summaries.
    strict: raise if kubectl fails, for callers where "no pods" would read as "all healthy".
    """
    args = ["get", "pods"]
    if all_namespaces:
        args += ["-A"]
    else:
        args += ["-n", namespace]

    rc, data, err = await _kubectl_json(*args)
    if rc != 0:
        if strict:
            raise RuntimeError(err or "kubectl get pods failed")
        return []

    pods = []
    for item in data.get("items", []):
        meta   = item.get("metadata", {})
        status = item.get("status", {})
        container_statuses = status.get("containerStatuses", [])

        ready_count = sum(1 for cs in container_statuses if cs.get("ready"))
        total_count = len(container_statuses)
        restarts    = sum(cs.get("restartCount", 0) for cs in container_statuses)

        pods.append(NamespacePod(
            name=meta.get("name", ""),
            namespace=meta.get("namespace", namespace),
            phase=status.get("phase", "Unknown"),
            ready=f"{ready_count}/{total_count}",
            restarts=restarts,
            node=item.get("spec", {}).get("nodeName"),
        ))

    return pods


async def get_namespace_events(
    namespace: str = "default",
    warnings_only: bool = True,
    limit: int = 30,
) -> list[K8sEvent]:
    """
    Fetch events from a namespace. Set warnings_only=True (default) for fast triage.
    """
    rc, data, _ = await _kubectl_json("get", "events", "-n", namespace)
    if rc != 0:
        return []

    filter_type = "Warning" if warnings_only else None
    events = _events_from_json(data.get("items", []), filter_type=filter_type)
    return events[:limit]


async def get_pod_resource_usage(pod: str, namespace: str = "default") -> ResourceUsage:
    """
    Get live CPU + memory usage from metrics-server.
    If metrics-server is unavailable, returns the limit/request config only.
    """
    # First get requests/limits from the pod spec
    rc_spec, spec_data, _ = await _kubectl_json("get", "pod", pod, "-n", namespace)
    containers_config: list[ContainerResources] = []

    if rc_spec == 0:
        for c in spec_data.get("spec", {}).get("containers", []):
            res = c.get("resources", {})
            req = res.get("requests", {})
            lim = res.get("limits", {})
            containers_config.append(ContainerResources(
                container=c["name"],
                requests=ResourceRequest(cpu=req.get("cpu"), memory=req.get("memory")),
                limits=ResourceRequest(cpu=lim.get("cpu"), memory=lim.get("memory")),
            ))

    # Try metrics-server
    rc_top, top_out, _ = await _kubectl("top", "pod", pod, "-n", namespace, "--containers", "--no-headers")
    if rc_top == 0:
        # Parse "pod  container  cpu  memory"
        usage_map: dict[str, tuple[str, str]] = {}
        for line in top_out.splitlines():
            parts = line.split()
            if len(parts) >= 4:
                usage_map[parts[1]] = (parts[2], parts[3])

        for cr in containers_config:
            if cr.container in usage_map:
                cr.cpu_usage, cr.memory_usage = usage_map[cr.container]

        return ResourceUsage(pod=pod, namespace=namespace, containers=containers_config)

    return ResourceUsage(
        pod=pod, namespace=namespace,
        containers=containers_config,
        metrics_unavailable=True,
    )


_HEALTH_ORDER = {"bad": 0, "warn": 1, "ok": 2}


async def get_cluster_containers() -> dict:
    """
    Full per-container inventory across ALL namespaces for an at-a-glance
    view: phase, ready, restarts, state (Running/Waiting:reason/Terminated),
    image, node, plus live CPU + memory usage vs configured limits.

    One `kubectl get pods -A` plus one `kubectl top` call. Rows are sorted
    unhealthy-first. `metrics_unavailable` is True when metrics-server can't
    be reached.
    """
    rc_pods, pods_data, err = await _kubectl_json("get", "pods", "-A")
    if rc_pods != 0:
        return {"error": err or "kubectl get pods failed", "count": 0, "healthy": 0, "unhealthy": 0, "total_mem_bytes": 0.0,
                "namespaces": [], "metrics_unavailable": True, "items": []}

    # Live usage from metrics-server (one call). Best-effort.
    rc_top, top_out, _ = await _kubectl(
        "top", "pod", "-A", "--containers", "--no-headers"
    )
    usage: dict[tuple[str, str, str], tuple[str, str]] = {}
    if rc_top == 0:
        for line in top_out.splitlines():
            parts = line.split()
            # `-A --containers`: NAMESPACE POD CONTAINER CPU MEMORY
            if len(parts) >= 5:
                ns, pod, container, cpu, mem = parts[:5]
                usage[(ns, pod, container)] = (cpu, mem)

    items: list[dict] = []
    total_mem = 0.0
    for item in pods_data.get("items", []):
        meta = item.get("metadata", {})
        spec = item.get("spec", {})
        status = item.get("status", {})
        ns = meta.get("namespace", "")
        pod = meta.get("name", "")
        phase = status.get("phase", "Unknown")
        res_by_ctr = {c.get("name", ""): c.get("resources", {}) for c in spec.get("containers", [])}

        # Unscheduled / still-creating pods have no containerStatuses yet. Synthesize
        # waiting rows from the spec so they still show up (reason: e.g. Unschedulable).
        sched = next((c for c in status.get("conditions", []) if c.get("type") == "PodScheduled"), {})
        pending_reason = sched.get("reason") if sched.get("status") == "False" else phase
        statuses = status.get("containerStatuses") or [
            {"name": c.get("name", ""), "image": c.get("image", ""), "ready": False, "restartCount": 0,
             "state": {"waiting": {"reason": pending_reason}}}
            for c in spec.get("containers", [])
        ]
        for cs in statuses:
            name = cs.get("name", "")
            ready = bool(cs.get("ready"))
            restarts = cs.get("restartCount", 0)
            st = cs.get("state") or {}
            kind = next(iter(st), "unknown")
            state, reason = kind.capitalize(), (st.get(kind) or {}).get("reason")

            res = res_by_ctr.get(name, {})
            mem_limit = res.get("limits", {}).get("memory")
            cpu_use, mem_use = usage.get((ns, pod, name), (None, None))
            mem_use_b = _parse_k8s_quantity(mem_use)
            total_mem += mem_use_b
            mem_basis = _parse_k8s_quantity(mem_limit) or _parse_k8s_quantity(res.get("requests", {}).get("memory"))
            mem_pct = mem_use_b / mem_basis * 100.0 if mem_basis and mem_use else None
            if mem_pct is None:
                mem_state = "none"
            elif mem_pct >= 90:
                mem_state = "bad"
            elif mem_pct >= 75:
                mem_state = "warn"
            else:
                mem_state = "ok"

            # Why it last restarted, and whether that's recent enough to still matter:
            # restartCount never resets, so an old restart (e.g. a node reboot) isn't a live issue.
            last = (cs.get("lastState") or {}).get("terminated") or {}
            last_exit = f"{last.get('reason') or 'exited'} ({last.get('exitCode')})" if last else None
            last_at = last.get("finishedAt")
            recent_restart = bool(last_at) and (
                datetime.now(timezone.utc) - datetime.fromisoformat(last_at.replace("Z", "+00:00"))
            ).total_seconds() < 3600

            # Health rollup for the row.
            bad_reason = reason in (
                "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull",
                "CreateContainerConfigError", "RunContainerError", "OOMKilled",
            )
            if (state == "Terminated" and reason != "Completed") or bad_reason or (not ready and phase != "Succeeded"):
                health = "bad"
            elif (restarts > 0 and recent_restart) or mem_state in ("warn", "bad"):
                health = "warn"
            else:
                health = "ok"

            items.append({
                "namespace": ns, "pod": pod, "container": name,
                "phase": phase, "node": spec.get("nodeName"), "image": cs.get("image", ""),
                "ready": ready, "restarts": restarts,
                "state": state, "reason": reason,
                "last_exit": last_exit, "last_exit_at": last_at,
                "cpu_usage": cpu_use,
                "cpu_limit": res.get("limits", {}).get("cpu"),
                "mem_usage": mem_use,
                "mem_limit": mem_limit,
                "mem_pct": (round(mem_pct, 1) if mem_pct is not None else None),
                "mem_state": mem_state,
                "health": health,
            })

    items.sort(key=lambda i: (_HEALTH_ORDER[i["health"]], i["namespace"], i["pod"], i["container"]))
    healthy = sum(1 for i in items if i["health"] == "ok")
    return {
        "count": len(items),
        "healthy": healthy,
        "unhealthy": len(items) - healthy,
        "total_mem_bytes": total_mem,
        "namespaces": sorted({i["namespace"] for i in items}),
        "metrics_unavailable": rc_top != 0,
        "items": items,
    }


SCALED_UP_KEY = "pod-observer.io/scaled-up"    # on a workload L1 scaled up: {"from", "to", "at"}, so it can scale back
CORDONED_KEY = "pod-observer.io/cordoned"      # on a node Pod Observer cordoned because it was NotReady
SUSPECT_KEY  = "pod-observer.io/suspect"       # on a node L1 cordoned because pods kept failing on it. A human uncordons it


async def get_cluster_nodes() -> dict:
    """
    Every node with readiness, pressure conditions, cordon state, taints,
    allocatable vs live CPU/memory usage (metrics-server, best-effort).
    """
    rc, data, err = await _kubectl_json("get", "nodes")
    if rc != 0:
        return {"items": [], "error": err}

    rc_top, top_out, _ = await _kubectl("top", "nodes", "--no-headers")
    usage: dict[str, tuple[str, str]] = {}
    if rc_top == 0:
        for line in top_out.splitlines():
            parts = line.split()
            # NAME CPU(cores) CPU% MEMORY(bytes) MEMORY%
            if len(parts) >= 5:
                usage[parts[0]] = (parts[1], parts[3])

    items = []
    totals = {"cpu_used": 0.0, "cpu_alloc": 0.0, "mem_used": 0.0, "mem_alloc": 0.0}
    for node in data.get("items", []):
        meta, spec, status = node.get("metadata", {}), node.get("spec", {}), node.get("status", {})
        name = meta.get("name", "")
        conds = {c.get("type"): c for c in status.get("conditions", [])}
        ready = conds.get("Ready", {}).get("status") == "True"
        pressures = [t for t in ("MemoryPressure", "DiskPressure", "PIDPressure")
                     if conds.get(t, {}).get("status") == "True"]
        alloc = status.get("allocatable", {})
        cpu_use, mem_use = usage.get(name, (None, None))
        cpu_alloc, mem_alloc = _parse_k8s_quantity(alloc.get("cpu")), _parse_k8s_quantity(alloc.get("memory"))
        totals["cpu_alloc"] += cpu_alloc
        totals["mem_alloc"] += mem_alloc
        totals["cpu_used"] += _parse_k8s_quantity(cpu_use)
        totals["mem_used"] += _parse_k8s_quantity(mem_use)
        cpu_pct = round(_parse_k8s_quantity(cpu_use) / cpu_alloc * 100, 1) if cpu_use and cpu_alloc else None
        mem_pct = round(_parse_k8s_quantity(mem_use) / mem_alloc * 100, 1) if mem_use and mem_alloc else None
        unschedulable = bool(spec.get("unschedulable"))
        if not ready or pressures:
            health = "bad"
        elif unschedulable or (cpu_pct or 0) >= 85 or (mem_pct or 0) >= 85:
            health = "warn"
        else:
            health = "ok"
        items.append({
            "name": name,
            "roles": sorted(k.split("/", 1)[1] for k in meta.get("labels", {})
                            if k.startswith("node-role.kubernetes.io/")) or ["worker"],
            "ready": ready,
            "ready_reason": conds.get("Ready", {}).get("reason"),
            "ready_message": conds.get("Ready", {}).get("message"),
            "pressures": pressures,
            "unschedulable": unschedulable,
            "cordoned_by_us": CORDONED_KEY in (meta.get("annotations") or {}),
            "suspect": SUSPECT_KEY in (meta.get("annotations") or {}),
            "ready_since": conds.get("Ready", {}).get("lastTransitionTime"),
            "taints": [f"{t.get('key')}={t.get('value', '')}:{t.get('effect')}" for t in spec.get("taints", [])],
            "kubelet_version": status.get("nodeInfo", {}).get("kubeletVersion"),
            "created": meta.get("creationTimestamp"),
            "cpu_alloc": alloc.get("cpu"), "mem_alloc": alloc.get("memory"),
            "cpu_usage": cpu_use, "mem_usage": mem_use,
            "cpu_pct": cpu_pct, "mem_pct": mem_pct,
            "health": health,
        })

    items.sort(key=lambda i: (_HEALTH_ORDER[i["health"]], i["name"]))
    # Cluster-wide capacity; used == 0 when metrics-server is unavailable.
    return {"items": items, "totals": totals, "metrics_available": rc_top == 0}


async def get_cluster_workloads() -> dict:
    """
    Deployments, StatefulSets and DaemonSets across all namespaces with
    desired/ready/updated/available counts, rollout condition and images.
    One kubectl call.
    """
    rc, data, err = await _kubectl_json("get", "deployments,statefulsets,daemonsets", "-A")
    if rc != 0:
        return {"items": [], "error": err}

    items = []
    for w in data.get("items", []):
        kind = w.get("kind", "")
        meta, spec, status = w.get("metadata", {}), w.get("spec", {}), w.get("status", {})
        if kind == "DaemonSet":
            desired = status.get("desiredNumberScheduled", 0)
            ready = status.get("numberReady", 0)
            updated = status.get("updatedNumberScheduled", 0)
            available = status.get("numberAvailable", 0)
        else:
            desired = spec.get("replicas", 1)
            ready = status.get("readyReplicas", 0)
            updated = status.get("updatedReplicas", 0)
            available = status.get("availableReplicas", ready)
        conds = {c.get("type"): c for c in status.get("conditions", [])}
        progressing = conds.get("Progressing", {})
        stuck = progressing.get("reason") == "ProgressDeadlineExceeded"
        paused = bool(spec.get("paused"))
        if stuck or (desired > 0 and ready == 0):
            health = "bad"
        elif ready < desired or updated < desired or paused or (kind == "Deployment" and status.get("replicas", 0) > updated):
            # The last: old pods are still there. With 1 replica, the old pod alone makes ready == desired
            # while the new one can't even start (`kubectl rollout status` waits for the same thing).
            health = "warn"
        else:
            health = "ok"
        items.append({
            "kind": kind, "namespace": meta.get("namespace", ""), "name": meta.get("name", ""),
            "desired": desired, "ready": ready, "updated": updated, "available": available,
            "images": [c.get("image", "") for c in spec.get("template", {}).get("spec", {}).get("containers", [])],
            "revision": meta.get("annotations", {}).get("deployment.kubernetes.io/revision"),
            "progress_reason": progressing.get("reason"),
            "message": (progressing.get("message") if stuck else None)
                       or conds.get("ReplicaFailure", {}).get("message"),
            # e.g. FailedCreate: pods exceed a ResourceQuota / rejected by an admission webhook
            "replica_failure": conds.get("ReplicaFailure", {}).get("message")
                               if conds.get("ReplicaFailure", {}).get("status") == "True" else None,
            "gitops": gitops_manager(meta),
            "restart_on_config_change": allows(meta, "restart-on-config-change"),
            "max_volume_size": (meta.get("annotations") or {}).get(MAX_VOLUME_SIZE_KEY),
            "scaled_up": (meta.get("annotations") or {}).get(SCALED_UP_KEY),
            "paused": paused, "stuck": stuck,
            "health": health,
        })

    items.sort(key=lambda i: (_HEALTH_ORDER[i["health"]], i["namespace"], i["kind"], i["name"]))
    return {"items": items}


async def get_cluster_events(limit: int = 300) -> dict:
    """
    Recent events across all namespaces, newest first, with the involved
    object so each row can be traced back to a pod/workload/node.
    """
    rc, data, err = await _kubectl_json("get", "events", "-A")
    if rc != 0:
        return {"items": [], "error": err}
    items = []
    for ev in data.get("items", []):
        obj = ev.get("involvedObject", {})
        items.append({
            "type": ev.get("type", "Normal"),
            "namespace": ev.get("metadata", {}).get("namespace", ""),
            "kind": obj.get("kind"), "name": obj.get("name"),
            "reason": ev.get("reason", ""), "message": ev.get("message", ""),
            "count": ev.get("count") or (ev.get("series") or {}).get("count") or 1,
            "last_time": _event_time(ev),
        })
    items.sort(key=lambda e: e["last_time"] or "", reverse=True)
    return {"items": items[:limit]}


async def describe(kind: str, name: str, namespace: Optional[str] = None) -> str:
    """Raw `kubectl describe` text. The catch-all view for anything the structured fields miss."""
    args = ["describe", kind, name] + (["-n", namespace] if namespace else [])
    rc, out, err = await _kubectl(*args)
    return out if rc == 0 else f"[error] {err}"


async def get_node_conditions(pressure_only: bool = True) -> list[NodeCondition]:
    """
    Return node conditions. Set pressure_only=True to surface MemoryPressure /
    DiskPressure / PIDPressure / NotReady nodes only.
    """
    rc, data, _ = await _kubectl_json("get", "nodes")
    if rc != 0:
        return []

    results = []
    for node in data.get("items", []):
        name = node["metadata"]["name"]
        for cond in node.get("status", {}).get("conditions", []):
            ctype  = cond.get("type", "")
            status = cond.get("status", "Unknown")

            # Pressure conditions are bad when True; Ready is bad when not True
            is_bad = (
                (ctype in ("MemoryPressure", "DiskPressure", "PIDPressure") and status == "True")
                or (ctype == "Ready" and status != "True")
            )

            if pressure_only and not is_bad:
                continue

            results.append(NodeCondition(
                node=name,
                condition=ctype,
                status=status,
                reason=cond.get("reason"),
                message=cond.get("message"),
            ))

    return results


async def get_endpoints(service: str, namespace: str = "default") -> EndpointStatus:
    """
    Check whether a Service has ready endpoint addresses (i.e., pods are actually receiving traffic).
    """
    rc, data, err = await _kubectl_json("get", "endpoints", service, "-n", namespace)
    if rc != 0:
        return EndpointStatus(service=service, namespace=namespace)

    ready: list[str]     = []
    not_ready: list[str] = []

    for subset in data.get("subsets", []):
        port = subset.get("ports", [{}])[0].get("port", "")
        for addr in subset.get("addresses", []):
            ready.append(f"{addr.get('ip')}:{port}")
        for addr in subset.get("notReadyAddresses", []):
            not_ready.append(f"{addr.get('ip')}:{port}")

    # Get selector from the Service itself
    rc_svc, svc_data, _ = await _kubectl_json("get", "service", service, "-n", namespace)
    selector = {}
    if rc_svc == 0:
        selector = svc_data.get("spec", {}).get("selector", {})

    return EndpointStatus(
        service=service,
        namespace=namespace,
        ready_addresses=ready,
        not_ready_addresses=not_ready,
        selector=selector,
    )


async def check_pod_node_pressure(pod: str, namespace: str = "default") -> NodePressureCheck:
    """
    Check whether the node a Running pod is scheduled on has active pressure
    conditions (MemoryPressure/DiskPressure/PIDPressure/NotReady). Unlike
    diagnose_pending(), this is meaningful for pods that are already Running:
    it catches pressure building up on a node before eviction happens.
    """
    status = await get_pod_status(pod, namespace)
    if not status.node:
        return NodePressureCheck(
            pod=pod, namespace=namespace,
            summary="Pod not yet scheduled to a node.",
        )

    all_conditions = await get_node_conditions(pressure_only=True)
    node_conditions = [c for c in all_conditions if c.node == status.node]
    pressured = len(node_conditions) > 0

    summary = (
        f"Node '{status.node}' has active pressure: "
        f"{', '.join(c.condition for c in node_conditions)}."
        if pressured else
        f"Node '{status.node}' has no active pressure conditions."
    )

    return NodePressureCheck(
        pod=pod, namespace=namespace, node=status.node,
        conditions=node_conditions, pressured=pressured, summary=summary,
    )


async def diagnose_endpoint_mismatch(
    pod: str,
    namespace: str = "default",
    service: Optional[str] = None,
) -> EndpointMismatch:
    """
    Check whether a pod's labels actually satisfy a Service's selector.
    A common, hard-to-spot bug: the pod is perfectly healthy but a label typo
    means no Service ever routes traffic to it.

    If `service` is omitted, best-effort discovers a candidate by scanning
    Services in the namespace for a selector that matches (or partially
    overlaps) the pod's labels.
    """
    rc, pod_data, err = await _kubectl_json("get", "pod", pod, "-n", namespace)
    if rc != 0:
        return EndpointMismatch(pod=pod, namespace=namespace, summary=f"kubectl error: {err}")

    pod_labels = pod_data.get("metadata", {}).get("labels", {}) or {}

    if service:
        rc_svc, svc_data, _ = await _kubectl_json("get", "service", service, "-n", namespace)
        candidate_services = [svc_data] if rc_svc == 0 else []
    else:
        rc_list, list_data, _ = await _kubectl_json("get", "services", "-n", namespace)
        candidate_services = list_data.get("items", []) if rc_list == 0 else []

    best_service: Optional[str] = None
    best_selector: dict[str, str] = {}
    best_match = False

    for svc in candidate_services:
        selector = svc.get("spec", {}).get("selector", {}) or {}
        if not selector:
            continue
        matches = all(pod_labels.get(k) == v for k, v in selector.items())
        overlap = any(k in pod_labels for k in selector)
        if matches:
            best_service, best_selector, best_match = svc["metadata"]["name"], selector, True
            break
        if overlap and best_service is None:
            best_service, best_selector = svc["metadata"]["name"], selector

    if best_service is None:
        return EndpointMismatch(
            pod=pod, namespace=namespace, pod_labels=pod_labels,
            summary="No Service in the namespace selects this pod's labels.",
        )

    endpoints = await get_endpoints(best_service, namespace)
    pod_ip = pod_data.get("status", {}).get("podIP")
    pod_in_endpoints = bool(pod_ip) and any(pod_ip in addr for addr in endpoints.ready_addresses)

    summary = (
        f"Service '{best_service}' selector matches pod labels; pod_in_endpoints={pod_in_endpoints}."
        if best_match else
        f"Service '{best_service}' selector does NOT fully match pod labels. "
        f"selector={best_selector}, pod_labels={pod_labels}."
    )

    return EndpointMismatch(
        pod=pod, namespace=namespace, service=best_service,
        pod_labels=pod_labels, selector=best_selector,
        labels_match=best_match, pod_in_endpoints=pod_in_endpoints,
        summary=summary,
    )


async def get_rollout_state(deployment: str, namespace: str = "default", kind: str = "Deployment") -> dict:
    """
    Revision history for bad-deploy rollback decisions, newest revision first.
    Deployments: their ReplicaSets (with ready counts) plus the Progressing /
    ReplicaFailure conditions. StatefulSets / DaemonSets: their
    ControllerRevisions (no per-revision ready counts). Each revision has
    name, revision, created and images; `deployment` is the workload name.
    """
    if kind != "Deployment":
        rc, crs, err = await _kubectl_json("get", "controllerrevisions", "-n", namespace)
        if rc != 0:
            return {"error": err, "replicasets": []}
        revs = []
        for cr in crs.get("items", []):
            meta = cr.get("metadata", {})
            if not any(o.get("kind") == kind and o.get("name") == deployment for o in meta.get("ownerReferences") or []):
                continue
            tmpl = (cr.get("data") or {}).get("spec", {}).get("template", {}).get("spec", {})
            revs.append({"name": meta.get("name", ""), "revision": int(cr.get("revision", 0)),
                         "created": meta.get("creationTimestamp"), "replicas": 0, "ready": 0,
                         "images": [c.get("image", "") for c in tmpl.get("containers", [])]})
        revs.sort(key=lambda r: r["revision"], reverse=True)
        return {"progress_reason": None, "progress_message": None, "replica_failure": None, "replicasets": revs}

    (rc_d, dep, err), (rc_r, rss, _) = await asyncio.gather(
        _kubectl_json("get", "deployment", deployment, "-n", namespace),
        _kubectl_json("get", "replicasets", "-n", namespace),
    )
    if rc_d != 0:
        return {"error": err, "replicasets": []}
    conds = {c.get("type"): c for c in dep.get("status", {}).get("conditions", [])}
    progressing = conds.get("Progressing", {})
    failure = conds.get("ReplicaFailure", {})
    owned = []
    for rs in rss.get("items", []) if rc_r == 0 else []:
        meta = rs.get("metadata", {})
        if not any(o.get("kind") == "Deployment" and o.get("name") == deployment for o in meta.get("ownerReferences") or []):
            continue
        owned.append({
            "name": meta.get("name", ""),
            "revision": int((meta.get("annotations") or {}).get("deployment.kubernetes.io/revision", 0) or 0),
            "created": meta.get("creationTimestamp"),
            "replicas": rs.get("spec", {}).get("replicas", 0),
            "ready": rs.get("status", {}).get("readyReplicas", 0),
            "images": [c.get("image", "") for c in rs.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])],
        })
    owned.sort(key=lambda r: r["revision"], reverse=True)
    return {
        "progress_reason": progressing.get("reason"),
        "progress_message": progressing.get("message"),
        # e.g. FailedCreate: "exceeded quota" / admission webhook denied. Pods can't even be created
        "replica_failure": failure.get("message") if failure.get("status") == "True" else None,
        "replicasets": owned,
    }


async def get_deployment_conditions(deployment: str, namespace: str = "default") -> DeploymentConditionStatus:
    """
    Read a Deployment's .status.conditions. Flags ProgressDeadlineExceeded:
    a stuck rollout that a new ReplicaSet never became healthy from.
    """
    rc, data, err = await _kubectl_json("get", "deployment", deployment, "-n", namespace)
    if rc != 0:
        return DeploymentConditionStatus(
            deployment=deployment, namespace=namespace,
            summary=f"kubectl error: {err}",
        )

    status = data.get("status", {})
    conditions = {c["type"]: c for c in status.get("conditions", [])}
    progressing_cond = conditions.get("Progressing", {})
    available_cond   = conditions.get("Available", {})

    progressing     = progressing_cond.get("status")
    progress_reason = progressing_cond.get("reason")
    available       = available_cond.get("status")
    stuck           = progress_reason == "ProgressDeadlineExceeded"

    summary = (
        f"Deployment stuck: {progress_reason}." if stuck else
        f"Progressing={progressing}, Available={available}."
    )

    return DeploymentConditionStatus(
        deployment=deployment, namespace=namespace,
        progressing=progressing, progress_reason=progress_reason, available=available,
        replicas_desired=data.get("spec", {}).get("replicas", 0),
        replicas_available=status.get("availableReplicas", 0),
        replicas_updated=status.get("updatedReplicas", 0),
        stuck=stuck, summary=summary,
    )


async def get_resourcequota_status(namespace: str = "default") -> QuotaStatus:
    """
    Read ResourceQuota objects in a namespace and flag any dimension at or over its hard limit.
    Diagnose-only. Quota limits are a namespace policy decision, never auto-adjusted.
    """
    rc, data, err = await _kubectl_json("get", "resourcequota", "-n", namespace)
    if rc != 0:
        return QuotaStatus(namespace=namespace, summary=f"kubectl error: {err}")

    quotas: list[dict] = []
    exceeded: list[str] = []
    for item in data.get("items", []):
        name   = item["metadata"]["name"]
        status = item.get("status", {})
        hard   = status.get("hard", {})
        used   = status.get("used", {})
        quotas.append({"name": name, "hard": hard, "used": used})
        for dim, hard_val in hard.items():
            used_val = used.get(dim)
            if used_val is not None and _quota_at_or_over(used_val, hard_val):
                exceeded.append(f"{name}/{dim}: {used_val}/{hard_val}")

    if exceeded:
        summary = f"{len(exceeded)} quota dimension(s) at/over limit: {'; '.join(exceeded[:3])}"
    elif quotas:
        summary = f"{len(quotas)} ResourceQuota object(s), none exceeded."
    else:
        summary = "No ResourceQuota in this namespace."

    return QuotaStatus(namespace=namespace, quotas=quotas, exceeded=exceeded, summary=summary)


async def get_pdb_status(namespace: str = "default", name: Optional[str] = None) -> PDBStatus:
    """
    Read PodDisruptionBudget status. If `name` is omitted, returns the most
    restrictive PDB in the namespace (disruptionsAllowed == 0) if any, else the first.
    Diagnose-only. PDBs are never patched automatically.
    """
    args = ["get", "poddisruptionbudget"]
    if name:
        args.append(name)
    args += ["-n", namespace]

    rc, data, err = await _kubectl_json(*args)
    if rc != 0:
        return PDBStatus(namespace=namespace, name=name or "", summary=f"kubectl error: {err}")

    items = [data] if name else data.get("items", [])
    if not items:
        return PDBStatus(namespace=namespace, name=name or "", summary="No PodDisruptionBudget found.")

    chosen = None
    for item in items:
        if item.get("status", {}).get("disruptionsAllowed", 1) == 0:
            chosen = item
            break
    chosen = chosen or items[0]

    status = chosen.get("status", {})
    disruptions_allowed = status.get("disruptionsAllowed", 0)
    blocking = disruptions_allowed == 0

    summary = (
        f"PDB '{chosen['metadata']['name']}' allows 0 disruptions. Voluntary eviction/drain will be blocked."
        if blocking else
        f"PDB '{chosen['metadata']['name']}' allows {disruptions_allowed} disruption(s)."
    )

    return PDBStatus(
        namespace=namespace, name=chosen["metadata"]["name"],
        disruptions_allowed=disruptions_allowed,
        current_healthy=status.get("currentHealthy", 0),
        desired_healthy=status.get("desiredHealthy", 0),
        blocking=blocking, summary=summary,
    )


async def get_hpa_status(name: str, namespace: str = "default") -> HPAStatus:
    """
    Read a HorizontalPodAutoscaler's .status.conditions. Flags AbleToScale=False
    or ScalingActive=False. Usually metrics-server unavailable or misconfigured metrics.
    """
    rc, data, err = await _kubectl_json("get", "horizontalpodautoscaler", name, "-n", namespace)
    if rc != 0:
        return HPAStatus(namespace=namespace, name=name, summary=f"kubectl error: {err}")

    status = data.get("status", {})
    conditions = {c["type"]: c for c in status.get("conditions", [])}
    able_cond   = conditions.get("AbleToScale", {})
    active_cond = conditions.get("ScalingActive", {})

    able_to_scale  = (able_cond.get("status") == "True") if able_cond else None
    scaling_active = (active_cond.get("status") == "True") if active_cond else None
    degraded = (able_to_scale is False) or (scaling_active is False)

    reason = None
    if degraded:
        reason = able_cond.get("reason") if able_to_scale is False else active_cond.get("reason")

    summary = (
        f"HPA degraded: {reason}." if degraded else
        f"HPA healthy. Able_to_scale={able_to_scale}, scaling_active={scaling_active}."
    )

    return HPAStatus(
        namespace=namespace, name=name,
        able_to_scale=able_to_scale, scaling_active=scaling_active,
        current_replicas=status.get("currentReplicas", 0),
        desired_replicas=status.get("desiredReplicas", 0),
        degraded=degraded, reason=reason, summary=summary,
    )


async def has_hpa(kind: str, name: str, namespace: str) -> Optional[bool]:
    """Does any HPA scale this workload (matched by its target: HPA names are arbitrary)? None if they can't be read."""
    rc, data, _ = await _kubectl_json("get", "horizontalpodautoscaler", "-n", namespace)
    if rc != 0:
        return None
    targets = [h.get("spec", {}).get("scaleTargetRef") or {} for h in data.get("items", [])]
    return any(t.get("kind") == kind and t.get("name") == name for t in targets)


# ---------------------------------------------------------------------------
# Composite diagnostic functions
# ---------------------------------------------------------------------------

def _failing_container(statuses: list[ContainerStatus]) -> Optional[ContainerStatus]:
    """The container behind a crash: one that isn't ready and has died, not a healthy sidecar that restarted long ago."""
    died = [cs for cs in statuses if cs.terminated or cs.last_state or (cs.waiting and cs.waiting.reason == "CrashLoopBackOff")]
    return next((cs for cs in died if not cs.ready), died[0] if died else None)


async def diagnose_crash(pod: str, namespace: str = "default") -> CrashDiagnosis:
    """
    Full crash diagnosis: exit code, kill reason, previous logs, recent events.
    This is the primary function for CrashLoopBackOff / OOMKilled investigations.
    """
    # Gather in parallel
    status_task   = asyncio.create_task(get_pod_status(pod, namespace))
    events_task   = asyncio.create_task(get_pod_events(pod, namespace))
    usage_task    = asyncio.create_task(get_pod_resource_usage(pod, namespace))

    status   = await status_task
    events   = await events_task
    culprit  = _failing_container(status.container_statuses)
    name     = culprit.name if culprit else None
    prev_log = await get_pod_logs(pod, namespace, container=name, previous=True, tail=100)
    if prev_log.lines[:1] and prev_log.lines[0].startswith("[error]"):
        # No readable previous instance (first crash, or the runtime already cleaned it up):
        # a container that's crashing right now IS the current instance.
        prev_log = await get_pod_logs(pod, namespace, container=name, previous=False, tail=100)
    usage    = await usage_task

    # Determine failure class, exit code, kill reason
    failure_class = FailureClass.UNKNOWN
    exit_code: Optional[int] = None
    kill_reason: Optional[str] = None
    memory_limit: Optional[str] = None
    memory_usage: Optional[str] = None

    for cs in [culprit] if culprit else []:
        # Waiting state -> CrashLoopBackOff
        if cs.waiting and cs.waiting.reason == "CrashLoopBackOff":
            failure_class = FailureClass.CRASH_LOOP

        # Exit info: the current terminated state (it JUST died) beats the previous one
        if cs.terminated or cs.last_state:
            ls = cs.terminated or cs.last_state
            exit_code   = ls.exit_code
            kill_reason = ls.reason
            if ls.reason == "OOMKilled":
                failure_class = FailureClass.OOM_KILLED

    # Map memory from resource usage
    if usage.containers:
        c = next((u for u in usage.containers if u.container == name), usage.containers[0])
        memory_limit = c.limits.memory
        memory_usage = c.memory_usage

    # Summary
    if failure_class == FailureClass.OOM_KILLED:
        summary = (
            f"OOMKilled (exit 137). Container exceeded memory limit "
            f"({memory_limit or 'unset'}). "
            f"{'Live usage: ' + memory_usage + '.' if memory_usage else ''} "
            f"Increase resources.limits.memory or fix the memory leak."
        )
    elif failure_class == FailureClass.CRASH_LOOP:
        log_tail = prev_log.lines[-5:] if prev_log.lines else []
        summary = (
            f"CrashLoopBackOff. Exit {exit_code}, reason: {kill_reason or 'unknown'}. "
            f"Last log lines: {' | '.join(log_tail)}"
        )
    else:
        summary = f"Exit {exit_code}, reason: {kill_reason or 'unknown'}. Check previous logs."

    return CrashDiagnosis(
        pod=pod,
        namespace=namespace,
        failure_class=failure_class,
        container=name,
        exit_code=exit_code,
        kill_reason=kill_reason,
        restart_count=status.total_restarts,
        previous_logs=prev_log.lines,
        recent_events=[e for e in events if e.type == EventType.WARNING],
        memory_limit=memory_limit,
        memory_usage=memory_usage,
        summary=summary,
    )


async def diagnose_container_config_error(pod: str, namespace: str = "default") -> ConfigRefCheck:
    """
    Audit a pod spec's env/envFrom/volumes for ConfigMap and Secret references
    and check each referenced object actually exists.

    If everything referenced exists, CreateContainerConfigError is usually a
    startup race (pod scheduled before the object was created). Safe to
    restart. If something is missing, it needs a human to create/fix it.
    """
    rc, data, err = await _kubectl_json("get", "pod", pod, "-n", namespace)
    if rc != 0:
        return ConfigRefCheck(pod=pod, namespace=namespace, all_present=False, summary=f"kubectl error: {err}")

    refs = _config_refs(data.get("spec", {}))
    results = await asyncio.gather(*[_kubectl("get", kind, name, "-n", namespace) for kind, name in refs])

    missing: list[str] = []
    present: list[str] = []
    unverified: list[str] = []
    for (kind, name), (rc2, _, err2) in zip(refs, results):
        label = f"{kind}/{name}"
        if rc2 == 0:
            present.append(label)
        elif "(NotFound)" in err2:
            missing.append(label)
        else:                                  # no RBAC, or the API didn't answer. That's not the same as missing
            unverified.append(label)

    all_present = not missing and not unverified
    summary = (
        f"Missing referenced object(s): {', '.join(missing)}. Needs a human to create/fix them." if missing else
        f"Couldn't verify {', '.join(unverified)} (no permission to read them, or the API didn't answer)." if unverified else
        "All referenced ConfigMaps/Secrets exist. Likely a startup race, safe to restart."
    )

    return ConfigRefCheck(
        pod=pod, namespace=namespace,
        missing_refs=missing, present_refs=present, unverified_refs=unverified,
        all_present=all_present, summary=summary,
    )


async def external_secrets_for(names: set[str], namespace: str) -> list[str]:
    """ExternalSecrets that write any of these Secrets. [] if External Secrets isn't installed or can't be read."""
    rc, data, _ = await _kubectl_json("get", "externalsecrets.external-secrets.io", "-n", namespace) if names else (1, {}, "")
    return [e["metadata"]["name"] for e in data.get("items", [])
            if ((e.get("spec", {}).get("target") or {}).get("name") or e["metadata"]["name"]) in names] if rc == 0 else []


async def pod_claims(pod: str, namespace: str, container: Optional[str] = None) -> Optional[list[dict]]:
    """
    The pod's PersistentVolumeClaims: [{"claim", "mounts": [paths]}]; only those `container`
    mounts when it's given. None = the pod couldn't be read, which isn't the same as "it has none".
    """
    rc, data, _ = await _kubectl_json("get", "pod", pod, "-n", namespace)
    if rc != 0:
        return None
    spec, out = data.get("spec", {}), []
    for v in spec.get("volumes") or []:
        # A generic ephemeral volume's claim is named <pod>-<volume>.
        claim = (v.get("persistentVolumeClaim") or {}).get("claimName") or (f"{pod}-{v['name']}" if v.get("ephemeral") else None)
        if claim:
            mounts = [m["mountPath"].rstrip("/") for c in spec.get("containers", []) + (spec.get("initContainers") or [])
                      if container in (None, c["name"])
                      for m in c.get("volumeMounts") or [] if m["name"] == v["name"]]
            if mounts or container is None:
                out.append({"claim": claim, "mounts": mounts})
    return out


SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
_VOLUME_METRIC = re.compile(r'^kubelet_volume_stats_(used|capacity)_bytes\{([^}]*)\} (\S+)', re.M)


def parse_volume_usage(text: str) -> dict[tuple[str, str], float]:
    """{(namespace, claim): percent used} from a kubelet's /metrics."""
    seen: dict[tuple[str, str], dict[str, float]] = {}
    for what, labels, value in _VOLUME_METRIC.findall(text):
        found = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        seen.setdefault((found.get("namespace", ""), found.get("persistentvolumeclaim", "")), {})[what] = float(value)
    return {k: 100 * v["used"] / v["capacity"] for k, v in seen.items() if v.get("capacity") and "used" in v}


def _kubelet_metrics(host: str, port: int) -> str:
    # Straight to the kubelet: going through the API server needs nodes/proxy, which also allows running
    # commands in every container. The certificate is verified, or the token could go to an impostor.
    with open(f"{SA_DIR}/token") as f:
        token = f.read().strip()
    conn = http.client.HTTPSConnection(host, port, timeout=10, context=ssl.create_default_context(cafile=f"{SA_DIR}/ca.crt"))
    try:
        conn.request("GET", "/metrics", headers={"Authorization": f"Bearer {token}"})
        resp = conn.getresponse()
        if resp.status != 200:
            raise OSError(f"HTTP {resp.status}")
        # Only our lines are kept: the whole page is megabytes, times every node.
        return b"".join(line for line in resp if line.startswith(b"kubelet_volume_stats_")).decode()
    finally:
        conn.close()


async def volume_usage(nodes: set[str]) -> dict[tuple[str, str], float]:
    """{(namespace, claim): percent used} for the volumes mounted on these nodes. A node that can't be read is left out."""
    async def one(name: str) -> dict:
        rc, node, err = await _kubectl_json("get", "node", name)
        try:
            if rc != 0:
                raise OSError(err)
            st = node["status"]
            host = next(a["address"] for a in st["addresses"] if a["type"] == "InternalIP")
            return parse_volume_usage(await asyncio.to_thread(_kubelet_metrics, host, st["daemonEndpoints"]["kubeletEndpoint"]["Port"]))
        except (OSError, http.client.HTTPException, KeyError, StopIteration, ValueError) as e:
            logger.warning("disk usage of volumes on node %s couldn't be read: %s: %s", name, type(e).__name__, e)
            return {}
    out: dict = {}
    for part in await asyncio.gather(*map(one, sorted(nodes))):
        out |= part
    return out


async def mounted_claims(kind: str, name: str, namespace: str) -> Optional[tuple[set[str], set[str]]]:
    """(claims, nodes) of a workload's running pods. None: couldn't be read."""
    rc, w, _ = await _kubectl_json("get", kind.lower(), name, "-n", namespace)
    labels = (w.get("spec", {}).get("selector") or {}).get("matchLabels") if rc == 0 else None
    if not labels:
        return None
    rc, pods, _ = await _kubectl_json("get", "pods", "-n", namespace, "-l", ",".join(f"{k}={v}" for k, v in labels.items()))
    if rc != 0:
        return None
    claims, nodes = set(), set()
    for p in pods.get("items", []):
        found = {(v.get("persistentVolumeClaim") or {}).get("claimName") for v in p["spec"].get("volumes") or []} - {None}
        if found and p["spec"].get("nodeName") and p.get("status", {}).get("phase") == "Running":
            claims |= found
            nodes.add(p["spec"]["nodeName"])
    return claims, nodes


async def cpu_demand(deployment: str, namespace: str) -> Optional[float]:
    """
    How many replicas the Deployment's CPU use would keep at 100% of their limit (its busiest
    container counts). None: no limits, or not every pod has metrics yet.
    """
    rc, w, _ = await _kubectl_json("get", "deployment", deployment, "-n", namespace)
    labels = (w.get("spec", {}).get("selector") or {}).get("matchLabels") if rc == 0 else None
    if not labels:
        return None
    limits = {c["name"]: _parse_k8s_quantity(limit) for c in w["spec"]["template"]["spec"]["containers"]
              if (limit := ((c.get("resources") or {}).get("limits") or {}).get("cpu"))}
    rc, out, _ = await _kubectl("top", "pod", "-n", namespace, "-l", ",".join(f"{k}={v}" for k, v in labels.items()), "--containers", "--no-headers")
    used: dict[str, list[float]] = {}
    for parts in map(str.split, out.splitlines() if rc == 0 else []):
        if len(parts) >= 4:
            used.setdefault(parts[1], []).append(_parse_k8s_quantity(parts[2]))      # POD CONTAINER CPU MEMORY
    if not limits or any(len(used.get(c, [])) < w["spec"].get("replicas", 1) for c in limits):
        return None
    return max(sum(used[c]) / limit for c, limit in limits.items())


async def ready_siblings(pod: str, namespace: str) -> list[dict]:
    """
    Ready pods with the same controller and the same revision as `pod`: [{"name", "start_s"}].
    start_s: seconds from its last container start to Ready. Healthy ones prove the image,
    config and dependencies work, so what's wrong is this one pod.
    """
    rc, data, _ = await _kubectl_json("get", "pods", "-n", namespace)
    pods = data.get("items", []) if rc == 0 else []

    def key(p: dict) -> Optional[tuple]:
        owner = next((o for o in p["metadata"].get("ownerReferences") or [] if o.get("controller")), None)
        return (owner.get("uid"), (p["metadata"].get("labels") or {}).get("controller-revision-hash")) if owner else None

    mine = next((key(p) for p in pods if p["metadata"]["name"] == pod), None)
    out = []
    for p in pods if mine else []:
        ready = next((c for c in p.get("status", {}).get("conditions") or [] if c.get("type") == "Ready"), {})
        if p["metadata"]["name"] == pod or key(p) != mine or p["metadata"].get("deletionTimestamp") or ready.get("status") != "True":
            continue
        starts = [t for c in p["status"].get("containerStatuses") or []
                  if (t := ((c.get("state") or {}).get("running") or {}).get("startedAt"))]
        took = (datetime.fromisoformat(ready["lastTransitionTime"].replace("Z", "+00:00"))
                - datetime.fromisoformat(max(starts).replace("Z", "+00:00"))).total_seconds() if starts and ready.get("lastTransitionTime") else 0.0
        out.append({"name": p["metadata"]["name"], "start_s": max(0.0, took)})
    return out


def _config_refs(spec: dict) -> set[tuple[str, str]]:
    """Every ConfigMap / Secret a pod spec needs: env, envFrom, volumes, projected volumes. Not `optional: true` ones."""
    refs: set[tuple[str, str]] = set()

    def add(kind: str, ref: Optional[dict], key: str = "name") -> None:
        if ref and ref.get(key) and not ref.get("optional"):
            refs.add((kind, ref[key]))
    for c in spec.get("containers", []) + spec.get("initContainers", []):
        for ef in c.get("envFrom", []):
            add("configmap", ef.get("configMapRef"))
            add("secret", ef.get("secretRef"))
        for e in c.get("env", []):
            vf = e.get("valueFrom") or {}
            add("configmap", vf.get("configMapKeyRef"))
            add("secret", vf.get("secretKeyRef"))
    for v in spec.get("volumes", []):
        add("configmap", v.get("configMap"))
        add("secret", v.get("secret"), "secretName")
        for src in (v.get("projected") or {}).get("sources", []):
            add("configmap", src.get("configMap"))
            add("secret", src.get("secret"))
    return refs


async def recent_config_changes(pod: str, namespace: str, window_s: float = 3600) -> list[str]:
    """
    ConfigMaps/Secrets this pod references that were modified within window_s:
    a crash that started right after a config change points straight at it.
    Uses managedFields timestamps; unreadable objects are skipped.
    """
    rc, data, _ = await _kubectl_json("get", "pod", pod, "-n", namespace)
    if rc != 0:
        return []
    now = datetime.now(timezone.utc).timestamp()
    return [f"{ref} changed {(now - at) / 60:.0f} min ago" for ref, at in (await config_changed_at(data.get("spec", {}), namespace)).items()
            if now - at <= window_s]


async def config_changed_at(pod_spec: dict, namespace: str) -> dict[str, float]:
    """{"configmap/app": when its data was last written} for every readable ConfigMap / Secret the pod spec uses."""
    refs = sorted(_config_refs(pod_spec))
    # kubectl hides managedFields unless asked.
    objs = await asyncio.gather(*[_kubectl_json("get", kind, name, "-n", namespace, "--show-managed-fields") for kind, name in refs])
    out = {}
    for (kind, name), (rc, obj, _) in zip(refs, objs):
        # Only writers of the data itself: a new label or annotation isn't a config change.
        times = [f["time"] for f in obj.get("metadata", {}).get("managedFields") or []
                 if f.get("time") and {"f:data", "f:binaryData"} & set(f.get("fieldsV1") or {})] if rc == 0 else []
        if times:
            out[f"{kind}/{name}"] = datetime.fromisoformat(max(times).replace("Z", "+00:00")).timestamp()
    return out


async def oldest_pod_start(selector: dict, namespace: str) -> Optional[float]:
    """When the oldest running pod matching the labels started. None: no pods, or they couldn't be read."""
    if not selector:
        return None
    rc, data, _ = await _kubectl_json("get", "pods", "-n", namespace, "-l", ",".join(f"{k}={v}" for k, v in selector.items()))
    starts = [p["status"]["startTime"] for p in data.get("items", [])
              if p.get("status", {}).get("startTime") and p["status"].get("phase") == "Running"      # evicted pods stay listed as Failed
              and not p["metadata"].get("deletionTimestamp")] if rc == 0 else []
    return datetime.fromisoformat(min(starts).replace("Z", "+00:00")).timestamp() if starts else None


BAD_NODE_WORKLOADS = 3      # this many different workloads must fail on a node, and run elsewhere


def find_bad_node(pods: list[dict], nodes: list[dict], now: float, failing_for_s: float) -> Optional[tuple[str, list[dict]]]:
    """
    (node, its failing pods) if one Ready node breaks pods that run fine on other nodes. Pure.
    A workload counts against a node when a pod has been not Ready there for failing_for_s, no
    pod of the same revision is Ready there, and one is Ready on another node. The node is bad
    when BAD_NODE_WORKLOADS of them agree and they outnumber the workloads that do run there.
    Several such nodes = a wider problem, so none is blamed.
    """
    ready_on: dict[tuple, set] = {}
    failing: dict[str, dict[tuple, list]] = {}
    for p in pods:
        meta, node = p["metadata"], p.get("spec", {}).get("nodeName")
        owner = next((o for o in meta.get("ownerReferences") or [] if o.get("controller")), None)
        if not owner or owner["kind"] not in ("ReplicaSet", "StatefulSet", "DaemonSet") or not node or meta.get("deletionTimestamp"):
            continue
        key = (owner["uid"], (meta.get("labels") or {}).get("controller-revision-hash"))
        ready = next((c for c in p.get("status", {}).get("conditions") or [] if c.get("type") == "Ready"), {})
        if ready.get("status") == "True":
            ready_on.setdefault(key, set()).add(node)
        elif (p.get("status", {}).get("phase") in ("Pending", "Running") and ready.get("lastTransitionTime")
                and now - datetime.fromisoformat(ready["lastTransitionTime"].replace("Z", "+00:00")).timestamp() >= failing_for_s):
            failing.setdefault(node, {}).setdefault(key, []).append(p)
    bad = []
    for n in nodes:
        if not n["ready"] or n["unschedulable"]:
            continue
        blamed = {k: ps for k, ps in failing.get(n["name"], {}).items() if ready_on.get(k) and n["name"] not in ready_on[k]}
        fine = sum(n["name"] in where for where in ready_on.values())
        if len(blamed) >= BAD_NODE_WORKLOADS and len(blamed) > fine:
            bad.append((n["name"], [p for ps in blamed.values() for p in ps]))
    return bad[0] if len(bad) == 1 else None


async def secrets_exist(names: list[str], namespace: str) -> dict[str, str]:
    """{name: "exists" | "missing" | "can't check (…)"} for Secrets (e.g. imagePullSecrets)."""
    results = await asyncio.gather(*[_kubectl("get", "secret", n, "-n", namespace) for n in names])
    return {n: "exists" if rc == 0 else "missing" if "(NotFound)" in err
            else "can't check (no RBAC)" if "forbidden" in err.lower() else "can't check (API error)"
            for n, (rc, _, err) in zip(names, results)}


async def get_node_state(name: Optional[str]) -> dict:
    """{"exists", "ready", "not_ready_s": seconds NotReady (0 if Ready), "reason"} for one node."""
    if not name:
        return {"exists": False, "ready": False, "not_ready_s": 0.0, "reason": "no node assigned"}
    rc, node, err = await _kubectl_json("get", "node", name)
    if rc != 0:
        if "notfound" in err.lower().replace(" ", ""):       # the node object is gone -> its pods are lost
            return {"exists": False, "ready": False, "not_ready_s": float("inf"), "reason": "node no longer exists"}
        # Couldn't read it (API hiccup, RBAC): UNKNOWN. Never treat that as a lost node.
        return {"exists": True, "ready": None, "not_ready_s": 0.0, "reason": f"unknown: {err}"}
    cond = next((c for c in node.get("status", {}).get("conditions", []) if c.get("type") == "Ready"), {})
    ready = cond.get("status") == "True"
    since = cond.get("lastTransitionTime")
    not_ready_s = 0.0 if ready or not since else (
        datetime.now(timezone.utc) - datetime.fromisoformat(since.replace("Z", "+00:00"))).total_seconds()
    return {"exists": True, "ready": ready, "not_ready_s": not_ready_s,
            "reason": cond.get("reason") or cond.get("message") or ""}


async def pods_using_pv(pv: str) -> list[dict]:
    """Pods whose PVC is bound to PersistentVolume `pv`: [{"namespace", "name", "node", "deleting"}]."""
    rc, pv_obj, _ = await _kubectl_json("get", "pv", pv)
    claim = (pv_obj.get("spec", {}).get("claimRef") or {}) if rc == 0 else {}
    if not claim.get("name"):
        return []
    rc, pods, _ = await _kubectl_json("get", "pods", "-n", claim["namespace"])
    out = []
    for p in pods.get("items", []) if rc == 0 else []:
        vols = p.get("spec", {}).get("volumes", [])
        if any((v.get("persistentVolumeClaim") or {}).get("claimName") == claim["name"] for v in vols):
            out.append({"namespace": claim["namespace"], "name": p["metadata"]["name"],
                        "node": p.get("spec", {}).get("nodeName"),
                        "deleting": bool(p["metadata"].get("deletionTimestamp"))})
    return out


RERUN_OF_KEY = "pod-observer.io/rerun-of"      # on a Job L1 created to retry a failed one


async def get_failed_jobs(strict: bool = False) -> list[dict]:
    """
    Jobs whose Failed condition is True: [{"namespace", "name", "reason", "message", "cronjob", "failed_at"}].
    strict: raise if kubectl fails, for callers where "no failed Jobs" would read as "fixed".
    """
    rc, data, err = await _kubectl_json("get", "jobs", "-A")
    if rc != 0 and strict:
        raise RuntimeError(err or "kubectl get jobs failed")
    out = []
    for j in data.get("items", []) if rc == 0 else []:
        meta = j.get("metadata", {})
        failed = next((c for c in j.get("status", {}).get("conditions", [])
                       if c.get("type") == "Failed" and c.get("status") == "True"), None)
        if failed:
            owner = next((o["name"] for o in meta.get("ownerReferences") or [] if o.get("kind") == "CronJob"), None)
            out.append({"namespace": meta.get("namespace"), "name": meta.get("name"), "uid": meta.get("uid"),
                        "rerun_of": (meta.get("annotations") or {}).get(RERUN_OF_KEY), "may_rerun": allows(meta, "rerun-job"),
                        "reason": failed.get("reason"),
                        "message": failed.get("message"), "cronjob": owner, "failed_at": failed.get("lastTransitionTime")})
    return out


async def diagnose_init_container_crash(pod: str, namespace: str = "default") -> CrashDiagnosis:
    """
    Init-container equivalent of diagnose_crash(). Pinpoints which init
    container is failing, its exit code/reason, and that container's
    previous-crash logs specifically (not the main container's).
    """
    status = await get_pod_status(pod, namespace)
    init_statuses = status.init_container_statuses

    exit_code: Optional[int] = None
    kill_reason: Optional[str] = None
    crashing_container: Optional[str] = None

    for cs in init_statuses:
        if cs.waiting and cs.waiting.reason == "CrashLoopBackOff" and crashing_container is None:
            crashing_container = cs.name
        term = cs.last_state or cs.terminated
        if term and term.exit_code not in (None, 0) and exit_code is None:
            exit_code = term.exit_code
            kill_reason = term.reason
            crashing_container = crashing_container or cs.name

    events = await get_pod_events(pod, namespace)

    if crashing_container:
        prev_log = await get_pod_logs(pod, namespace, container=crashing_container, previous=True, tail=100)
        if prev_log.lines[:1] and prev_log.lines[0].startswith("[error]"):
            prev_log = await get_pod_logs(pod, namespace, container=crashing_container, previous=False, tail=100)
        summary = (
            f"Init container '{crashing_container}' failed. Exit {exit_code}, "
            f"reason: {kill_reason or 'unknown'}. "
            f"Last log lines: {' | '.join(prev_log.lines[-5:])}"
        )
        logs = prev_log.lines
    else:
        summary = "No failing init container found in current status."
        logs = []

    return CrashDiagnosis(
        pod=pod, namespace=namespace,
        failure_class=FailureClass.INIT_FAILURE,
        exit_code=exit_code,
        kill_reason=kill_reason,
        restart_count=sum(cs.restart_count for cs in init_statuses),
        previous_logs=logs,
        recent_events=[e for e in events if e.type == EventType.WARNING],
        summary=summary,
    )


async def diagnose_stuck_container_creating(pod: str, namespace: str = "default") -> ContainerCreatingStatus:
    """
    How long a pod has been in ContainerCreating, and whether events point to
    a specific cause (volume attach delay, CNI/sandbox failure) vs. just a
    slow-but-progressing image pull.
    """
    rc, data, err = await _kubectl_json("get", "pod", pod, "-n", namespace)
    if rc != 0:
        return ContainerCreatingStatus(pod=pod, namespace=namespace, summary=f"kubectl error: {err}")

    start_time_str = data.get("status", {}).get("startTime")
    stuck_seconds = 0.0
    if start_time_str:
        try:
            start_dt = datetime.fromisoformat(start_time_str.replace("Z", "+00:00"))
            stuck_seconds = (datetime.now(timezone.utc) - start_dt).total_seconds()
        except ValueError:
            pass

    events = await get_pod_events(pod, namespace)
    adverse_reasons = {"FailedMount", "FailedAttachVolume", "FailedCreatePodSandBox", "NetworkNotReady"}
    adverse = [e for e in events if e.reason in adverse_reasons]

    likely_cause: Optional[str] = None
    if any(e.reason in ("FailedMount", "FailedAttachVolume") for e in adverse):
        likely_cause = "volume_attach"
    elif any(e.reason in ("FailedCreatePodSandBox", "NetworkNotReady") for e in adverse):
        likely_cause = "cni"
    elif stuck_seconds >= 300:
        likely_cause = "unknown_stuck"

    summary = f"ContainerCreating for {int(stuck_seconds)}s. "
    summary += f"Likely cause: {likely_cause}. " if likely_cause else ""
    summary += (
        f"{len(adverse)} adverse event(s): {adverse[0].message[:120]}"
        if adverse else "No adverse events observed."
    )

    return ContainerCreatingStatus(
        pod=pod, namespace=namespace,
        stuck_seconds=stuck_seconds, adverse_events=adverse,
        likely_cause=likely_cause, summary=summary,
    )


async def diagnose_pending(pod: str, namespace: str = "default") -> PendingDiagnosis:
    """
    Pending pod analysis: scheduling events, node pressure, unbound PVCs, resource requests.
    """
    # Gather in parallel
    events_task  = asyncio.create_task(get_pod_events(pod, namespace))
    nodes_task   = asyncio.create_task(get_node_conditions(pressure_only=True))
    usage_task   = asyncio.create_task(get_pod_resource_usage(pod, namespace))

    rc_pvc, pvc_data, _ = await _kubectl_json("get", "pvc", "-n", namespace)

    events   = await events_task
    nodes    = await nodes_task
    usage    = await usage_task

    scheduling_events = [
        e for e in events
        if e.reason in ("FailedScheduling", "FailedMount", "ProvisioningFailed")
    ]

    pressure_nodes = [n.node for n in nodes]

    unbound_pvcs: list[str] = []
    if rc_pvc == 0:
        for item in pvc_data.get("items", []):
            if item.get("status", {}).get("phase") != "Bound":
                unbound_pvcs.append(item["metadata"]["name"])

    # Build summary
    causes = []
    if scheduling_events:
        causes.append(scheduling_events[0].message[:120])
    if pressure_nodes:
        causes.append(f"Node pressure: {', '.join(pressure_nodes)}")
    if unbound_pvcs:
        causes.append(f"Unbound PVCs: {', '.join(unbound_pvcs)}")

    summary = "; ".join(causes) if causes else "No scheduling events found. Check node capacity and affinity rules."

    return PendingDiagnosis(
        pod=pod,
        namespace=namespace,
        scheduling_events=scheduling_events,
        node_pressure_nodes=pressure_nodes,
        unbound_pvcs=unbound_pvcs,
        resource_requests=usage.containers,
        summary=summary,
    )


async def namespace_health_sweep(namespace: str = "default") -> NamespaceHealthReport:
    """
    Full namespace sweep: non-running pods, high-restart pods, warning events,
    node pressure, unbound PVCs. Primary triage entry point.
    """
    pods_task   = asyncio.create_task(get_namespace_pods(namespace))
    events_task = asyncio.create_task(get_namespace_events(namespace, warnings_only=True))
    nodes_task  = asyncio.create_task(get_node_conditions(pressure_only=True))

    rc_pvc, pvc_data, _ = await _kubectl_json("get", "pvc", "-n", namespace)

    pods   = await pods_task
    events = await events_task
    nodes  = await nodes_task

    non_running    = [p for p in pods if p.phase not in ("Running", "Succeeded")]
    high_restart   = [p for p in pods if p.restarts > 3]

    unbound_pvcs: list[str] = []
    if rc_pvc == 0:
        for item in pvc_data.get("items", []):
            if item.get("status", {}).get("phase") != "Bound":
                unbound_pvcs.append(item["metadata"]["name"])

    healthy = (
        len(non_running) == 0
        and len(high_restart) == 0
        and len(events) == 0
        and len(nodes) == 0
    )

    issues = []
    if non_running:
        issues.append(f"{len(non_running)} non-running pod(s): {', '.join(p.name for p in non_running[:3])}")
    if high_restart:
        issues.append(f"{len(high_restart)} high-restart pod(s): {', '.join(p.name for p in high_restart[:3])}")
    if events:
        issues.append(f"{len(events)} warning event(s)")
    if nodes:
        issues.append(f"Node pressure on: {', '.join(n.node for n in nodes)}")

    summary = "Healthy. No issues detected." if healthy else " | ".join(issues)

    return NamespaceHealthReport(
        namespace=namespace,
        total_pods=len(pods),
        running_pods=sum(1 for p in pods if p.phase == "Running"),
        non_running_pods=non_running,
        high_restart_pods=high_restart,
        warning_events=events,
        pressure_nodes=nodes,
        unbound_pvcs=unbound_pvcs,
        healthy=healthy,
        summary=summary,
    )
