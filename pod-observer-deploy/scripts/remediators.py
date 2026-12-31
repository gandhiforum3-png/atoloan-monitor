"""
remediators.py. Safe kubectl write operations for L1 remediation.

Design principles:
  - Every function does a dry-run first, then the real operation
  - Every function returns RemediationResult. Never raises on k8s errors
  - Destructive operations (force-delete) require explicit force=True flag
  - Nothing touches namespaces or Secrets. PVCs only ever grow, and only up to the
    workload's own cap annotation; nodes are only cordoned / uncordoned

Functions:
  restart_pod()           Delete pod so the deployment recreates it
  rollback_deployment() . Kubectl rollout undo
  scale_replicas()        Kubectl scale (min 1, safety cap)
  patch_memory_limit()    Increase a container's memory limit
  force_image_repull()    Rollout restart to force a fresh image pull
  delete_stuck_pod()      Force-delete a stuck Terminating pod (explicit opt-in)
  delete_failed_pod()     Remove a Failed (e.g. Evicted) pod object its controller already replaced
  grow_volume()           Expand a full PersistentVolumeClaim (opt-in, capped)
  use_recreate_strategy() Unblock a rollout whose old pod holds the volume (opt-in)
  sync_external_secret()  Ask External Secrets to fetch a Secret again now
  renew_certificate()     Make cert-manager retry a failed certificate now
  uncordon_node()         Undo our own cordon once the node is back
  rerun_job()             Run a failed Job once more (opt-in)
  verify_workload_healthy()  Poll until every replica of a workload is Ready or timeout
  budget_check/record() . Rate limits for AUTOMATIC actions (per workload and cluster-wide)
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from collections import deque
from typing import Optional

import metrics
import ops_jobs
import state
from models import RemediationResult
from pod_observer import (ALLOW_KEY, CORDONED_KEY, RERUN_OF_KEY, SCALED_UP_KEY, SUSPECT_KEY, Unreadable, _kubectl, _kubectl_json,
                          _parse_k8s_quantity, get_metadata, get_node_state, get_pod_status, gitops_manager)

logger = logging.getLogger("pod-observer.remediators")

# Hard cap: never scale above this without human approval
MAX_REPLICA_SCALE = 10

# Memory limit increase cap: never more than 4× the ORIGINAL limit, which is
# recorded in this annotation the first time the limit is auto-raised.
MAX_MEMORY_MULTIPLIER = 4.0
ORIGINAL_LIMITS_ANNOTATION = "pod-observer.io/original-memory-limits"   # JSON {container: limit}

# Automatic-remediation budgets. Once spent, the runbook stops acting and
# escalates instead. This is what stops restart loops and runaway patches.
BUDGET_PER_WORKLOAD = int(os.environ.get("REMEDIATION_BUDGET_PER_WORKLOAD", "3"))   # actions per workload per hour
BUDGET_CLUSTER      = int(os.environ.get("REMEDIATION_BUDGET_CLUSTER", "10"))       # actions cluster-wide per 10 minutes


# Workloads being changed right now: "ns/name" -> who ("L1" or "An engineer"). Two `rollout undo`s
# at once would return to the bad revision, so whoever comes second is refused.
changing: dict[str, str] = {}


def _bytes_to_mi(b: int) -> str:
    return f"{b // (1024**2)}Mi"


# ---------------------------------------------------------------------------
# Automatic-remediation budgets
# ---------------------------------------------------------------------------

# Persisted via state.py, so a restart (or a crash loop of Pod Observer itself)
# doesn't hand L1 a fresh budget. Single writer: the chart runs one replica.
_auto_actions: deque[tuple[float, str]] = deque()


def _load_budget(entries: list) -> None:
    cutoff = time.time() - 3600
    _auto_actions.extend((t, w) for t, w in entries if t > cutoff)


state.register("budget", dump=lambda: list(_auto_actions), load=_load_budget)


def budget_check(workload: str, now: Optional[float] = None) -> Optional[str]:
    """Return why an automatic action on `workload` ("ns/name") must NOT run, or None if allowed."""
    now = time.time() if now is None else now
    while _auto_actions and now - _auto_actions[0][0] > 3600:
        _auto_actions.popleft()
    mine = sum(1 for _, w in _auto_actions if w == workload)
    if mine >= BUDGET_PER_WORKLOAD:
        return f"{mine} automatic actions on {workload} in the last hour (limit {BUDGET_PER_WORKLOAD})"
    recent = sum(1 for t, _ in _auto_actions if now - t <= 600)
    if recent >= BUDGET_CLUSTER:
        return f"{recent} automatic actions cluster-wide in the last 10 minutes (limit {BUDGET_CLUSTER})"
    return None


def acted_recently(workload: str) -> bool:
    """L1 already tried something on this workload within the hour. For fixes worth trying only once."""
    return any(w == workload and time.time() - t <= 3600 for t, w in _auto_actions)


def budget_record(workload: str, now: Optional[float] = None) -> None:
    """Count one automatic action (successful or not. Failed attempts still count)."""
    _auto_actions.append((time.time() if now is None else now, workload))


# ---------------------------------------------------------------------------
# Action log. Every write to the cluster, recorded the moment it happens
# ---------------------------------------------------------------------------

action_log: deque[dict] = deque(maxlen=200)
state.register("actions", dump=lambda: list(action_log), load=lambda items: action_log.extend(items),
               trim=state.trim_oldest(action_log))


# One JSON line per real change to the cluster, on stdout, for the log pipeline / SIEM
# to keep for good (the action log above is capped at 200 entries).
_audit_log = logging.getLogger("pod-observer.audit")


def audit(action: str, result: RemediationResult, actor: str, request: Optional[dict] = None) -> None:
    """Record a real (non-dry-run) action: who did it, to what, and the outcome."""
    if not result.dry_run:
        metrics.inc("pod_observer_fixes_total", action=action, actor=actor, result="ok" if result.success else "failed")
        entry = {"at": time.time(), "action": action, "actor": actor, "request": request or {}, "result": result.model_dump()}
        action_log.appendleft(entry)
        _audit_log.info(json.dumps({"audit": "pod-observer", **entry}, default=str, sort_keys=True))


# ---------------------------------------------------------------------------
# Remediator functions
# ---------------------------------------------------------------------------

async def restart_pod(
    pod: str,
    namespace: str = "default",
    dry_run: bool = False,
    require_not_ready: bool = False,
) -> RemediationResult:
    """
    Delete a pod so its controller (Deployment/StatefulSet/DaemonSet) recreates it.
    Safe: the controller guarantees a replacement pod is created.
    Not safe for bare pods (no controller). Caller should check first.

    require_not_ready (automatic callers): re-read the pod and refuse if it is
    Ready. L1 never takes serving capacity away. A human may still choose to.
    """
    if require_not_ready:
        current = await get_pod_status(pod, namespace)
        if current.phase.value == "Unknown":         # kubectl failed, or the pod is gone: it may well be Ready
            return RemediationResult(
                action="restart_pod", target=pod, namespace=namespace, success=False, dry_run=dry_run,
                message=f"Refused: can't tell if the pod is Ready ({current.failure_hint or 'phase Unknown'}).",
            )
        if current.ready and not current.deletion_timestamp:
            return RemediationResult(
                action="restart_pod", target=pod, namespace=namespace, success=False, dry_run=dry_run,
                message="Refused: the pod is Ready again. L1 doesn't restart serving pods.",
            )

    t0 = time.monotonic()

    # Dry-run validation
    rc, _, err = await _kubectl(
        "delete", "pod", pod, "-n", namespace, "--dry-run=client"
    )
    if rc != 0:
        return RemediationResult(
            action="restart_pod", target=pod, namespace=namespace,
            success=False, dry_run=True,
            message=f"Dry-run failed: {err}",
        )

    if dry_run:
        return RemediationResult(
            action="restart_pod", target=pod, namespace=namespace,
            success=True, dry_run=True,
            message="Dry-run OK. Would delete pod for controller-managed restart.",
        )

    # Don't wait for the pod to go: a hung app uses its whole grace period, which can outlast
    # the kubectl deadline and would report a delete that worked as failed.
    rc, _, err = await _kubectl("delete", "pod", pod, "-n", namespace, "--wait=false")
    duration = time.monotonic() - t0

    return RemediationResult(
        action="restart_pod", target=pod, namespace=namespace,
        success=(rc == 0), dry_run=False,
        duration_s=round(duration, 2),
        message="Pod deleted. Controller will recreate it." if rc == 0 else f"Delete failed: {err}",
    )


async def rollback_deployment(
    deployment: str,
    namespace: str = "default",
    dry_run: bool = False,
    kind: str = "deployment",   # deployment | statefulset | daemonset
) -> RemediationResult:
    """
    Roll back a deployment to its previous revision (kubectl rollout undo).
    Use when a recent deploy introduced the crash.
    """
    t0 = time.monotonic()

    if dry_run:
        rc, out, err = await _kubectl(
            "rollout", "undo", f"{kind}/{deployment}", "-n", namespace, "--dry-run=client"
        )
        return RemediationResult(
            action="rollback_deployment", target=deployment, namespace=namespace,
            success=(rc == 0), dry_run=True,
            message=out if rc == 0 else err,
        )

    rc, out, err = await _kubectl(
        "rollout", "undo", f"{kind}/{deployment}", "-n", namespace
    )

    if rc == 0:
        # Wait for rollout to complete (up to 120s)
        rc2, out2, _ = await _kubectl(
            "rollout", "status", f"{kind}/{deployment}",
            "-n", namespace, "--timeout=120s"
        )
        message = f"Rollback initiated. Rollout status: {out2}" if rc2 == 0 else f"Rollback sent but status check failed: {out2}"
    else:
        message = f"Rollback failed: {err}"

    return RemediationResult(
        action="rollback_deployment", target=deployment, namespace=namespace,
        success=(rc == 0), dry_run=False,
        duration_s=round(time.monotonic() - t0, 2),
        message=message,
    )


async def scale_replicas(
    deployment: str,
    namespace: str = "default",
    replicas: int = 2,
    dry_run: bool = False,
    kind: str = "deployment",   # deployment | statefulset | daemonset
) -> RemediationResult:
    """
    Scale a deployment to the specified replica count.
    Safety caps: replicas must be 1–MAX_REPLICA_SCALE (default cap: 10).
    """
    if replicas < 1:
        return RemediationResult(
            action="scale_replicas", target=deployment, namespace=namespace,
            success=False, dry_run=dry_run,
            message=f"Refused: scale to {replicas} is forbidden. Minimum is 1.",
        )
    if replicas > MAX_REPLICA_SCALE:
        return RemediationResult(
            action="scale_replicas", target=deployment, namespace=namespace,
            success=False, dry_run=dry_run,
            message=f"Refused: {replicas} exceeds safety cap of {MAX_REPLICA_SCALE}. Escalate to L2.",
        )

    t0 = time.monotonic()
    dry_flag = ["--dry-run=client"] if dry_run else []

    rc, out, err = await _kubectl(
        "scale", f"{kind}/{deployment}",
        f"--replicas={replicas}",
        "-n", namespace,
        *dry_flag,
    )

    return RemediationResult(
        action="scale_replicas", target=deployment, namespace=namespace,
        success=(rc == 0), dry_run=dry_run,
        duration_s=round(time.monotonic() - t0, 2),
        message=f"Scaled to {replicas} replicas." if rc == 0 else f"Scale failed: {err}",
    )


def scaled_up(value: Optional[str]) -> dict:
    """The {"from", "to", "at"} mark on a workload L1 scaled up; {} if there's none or it isn't ours."""
    try:
        mark = json.loads(value or "{}")
        return {k: int(mark[k]) for k in ("from", "to", "at")}
    except (ValueError, KeyError, TypeError):
        return {}


async def remember_scale_up(deployment: str, namespace: str, before: int, after: int) -> None:
    """Note the replica count to go back to. A second scale-up keeps the first one's, unless someone changed it in between."""
    try:
        old = scaled_up(((await get_metadata("Deployment", deployment, namespace)).get("annotations") or {}).get(SCALED_UP_KEY))
    except Unreadable:
        old = {}
    mark = {"from": old["from"] if old and old["to"] == before else before, "to": after, "at": int(time.time())}
    rc, _, err = await _kubectl("annotate", "deployment", deployment, "-n", namespace, "--overwrite", f"{SCALED_UP_KEY}={json.dumps(mark)}")
    if rc != 0:
        logger.warning("couldn't mark %s/%s as scaled up, so L1 won't scale it back: %s", namespace, deployment, err)


async def forget_scale_up(deployment: str, namespace: str) -> None:
    await _kubectl("annotate", "deployment", deployment, "-n", namespace, f"{SCALED_UP_KEY}-")


async def patch_memory_limit(
    deployment: str,
    namespace: str = "default",
    container: Optional[str] = None,
    new_limit: Optional[str] = None,
    increase_pct: float = 50.0,
    dry_run: bool = False,
    kind: str = "deployment",   # deployment | statefulset | daemonset
) -> RemediationResult:
    """
    Increase a container's memory limit to resolve OOMKilled pods.

    Either pass new_limit explicitly (e.g. '512Mi') OR let the function
    auto-calculate current_limit × (1 + increase_pct/100).

    Safety cap (auto-increase only): never exceed MAX_MEMORY_MULTIPLIER × the
    ORIGINAL limit, recorded in ORIGINAL_LIMITS_ANNOTATION on first patch. So
    repeated OOMs can't compound 256Mi -> 384 -> 576 -> … without bound. An
    explicit new_limit is a human decision and isn't capped.
    """
    t0 = time.monotonic()

    # Get current deployment spec
    rc, data, err = await _kubectl_json("get", kind, deployment, "-n", namespace)
    if rc != 0:
        return RemediationResult(
            action="patch_memory_limit", target=deployment, namespace=namespace,
            success=False, dry_run=dry_run,
            message=f"Could not fetch {kind}/{deployment}: {err}",
        )

    containers = data.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
    if not containers:
        return RemediationResult(
            action="patch_memory_limit", target=deployment, namespace=namespace,
            success=False, dry_run=dry_run,
            message="No containers found in deployment spec.",
        )

    # Pick the target container
    target_container = None
    for c in containers:
        if container is None or c["name"] == container:
            target_container = c
            break

    if target_container is None:
        return RemediationResult(
            action="patch_memory_limit", target=deployment, namespace=namespace,
            success=False, dry_run=dry_run,
            message=f"Container '{container}' not found. Available: {[c['name'] for c in containers]}",
        )

    container_name = target_container["name"]
    current_limit  = target_container.get("resources", {}).get("limits", {}).get("memory")
    annotations    = data.get("metadata", {}).get("annotations", {}) or {}
    try:
        originals = json.loads(annotations.get(ORIGINAL_LIMITS_ANNOTATION, "{}"))
    except ValueError:
        originals = {}
    original_limit = originals.get(container_name) or current_limit

    if new_limit is None:
        current_bytes  = int(_parse_k8s_quantity(current_limit))
        original_bytes = int(_parse_k8s_quantity(original_limit))
        if current_bytes <= 0 or original_bytes <= 0:
            return RemediationResult(
                action="patch_memory_limit", target=deployment, namespace=namespace,
                success=False, dry_run=dry_run,
                message=f"No usable memory limit set ({current_limit!r}). Cannot auto-increase. Pass new_limit explicitly.",
            )
        ceiling = int(original_bytes * MAX_MEMORY_MULTIPLIER)
        if current_bytes >= ceiling:
            return RemediationResult(
                action="patch_memory_limit", target=deployment, namespace=namespace,
                success=False, dry_run=dry_run,
                message=(f"Refused: '{container_name}' is already at {current_limit}, the {MAX_MEMORY_MULTIPLIER:g}× ceiling "
                         f"of its original {original_limit}. Still OOMing points to a leak. Escalate."),
            )
        new_limit = _bytes_to_mi(min(int(current_bytes * (1 + increase_pct / 100)), ceiling))

    refused = await _memory_preflight(kind, deployment, namespace, data, current_limit, new_limit)
    if refused:
        return RemediationResult(
            action="patch_memory_limit", target=deployment, namespace=namespace,
            success=False, dry_run=dry_run, message=f"Refused: {refused}",
        )

    if original_limit:
        originals.setdefault(container_name, original_limit)
    patch = json.dumps({
        "metadata": {"annotations": {ORIGINAL_LIMITS_ANNOTATION: json.dumps(originals, sort_keys=True)}},
        "spec": {
            "template": {
                "spec": {
                    "containers": [{
                        "name": container_name,
                        "resources": {"limits": {"memory": new_limit}},
                    }]
                }
            }
        }
    })

    dry_flag = ["--dry-run=client"] if dry_run else []
    rc, out, err = await _kubectl(
        "patch", kind, deployment,
        "-n", namespace,
        "--type=strategic",
        f"--patch={patch}",
        *dry_flag,
    )

    return RemediationResult(
        action="patch_memory_limit", target=deployment, namespace=namespace,
        success=(rc == 0), dry_run=dry_run,
        duration_s=round(time.monotonic() - t0, 2),
        message=(
            f"Memory limit for '{container_name}' updated: {current_limit} -> {new_limit}."
            if rc == 0 else f"Patch failed: {err}"
        ),
    )


async def _memory_preflight(kind: str, name: str, namespace: str, workload: dict,
                            current_limit: Optional[str], new_limit: str) -> Optional[str]:
    """
    Why raising the limit would make things WORSE, or None if it's safe:
    it must fit the namespace's ResourceQuota for every replica (otherwise new
    pods fail FailedCreate), and fit on at least one node.
    """
    new_b = _parse_k8s_quantity(new_limit)
    delta = new_b - _parse_k8s_quantity(current_limit)
    if delta <= 0:
        return None         # lowering (a revert) always fits
    spec, st = workload.get("spec", {}), workload.get("status", {})
    replicas = st.get("desiredNumberScheduled", 1) if kind == "daemonset" else spec.get("replicas", 1)
    (rc_q, quotas, _), (rc_n, nodes, _) = await asyncio.gather(
        _kubectl_json("get", "resourcequota", "-n", namespace), _kubectl_json("get", "nodes"))
    for q in quotas.get("items", []) if rc_q == 0 else []:
        hard = (q.get("status", {}).get("hard") or {}).get("limits.memory")
        used = (q.get("status", {}).get("used") or {}).get("limits.memory")
        if hard and _parse_k8s_quantity(used) + delta * replicas > _parse_k8s_quantity(hard):
            return (f"{new_limit} × {replicas} replica(s) would exceed ResourceQuota {q['metadata']['name']} "
                    f"(limits.memory used {used} of {hard}). New pods would fail to be created.")
    allocatable = [_parse_k8s_quantity(n.get("status", {}).get("allocatable", {}).get("memory"))
                   for n in nodes.get("items", [])] if rc_n == 0 else []
    if allocatable and new_b > max(allocatable):
        return f"{new_limit} is more than any node's allocatable memory. The pod could never fit."
    return None


async def cordon_node(node: str, dry_run: bool = False, suspect: bool = False) -> RemediationResult:
    """
    Mark a node unschedulable (existing pods keep running; draining stays with a human). Approval tier.
    A NotReady node also gets CORDONED_KEY, so L1 uncordons it once it's back. A healthy node
    doesn't: someone is taking it out on purpose. suspect: L1 cordons a Ready node that breaks
    pods (SUSPECT_KEY). Being Ready proves nothing there, so a human uncordons it.
    """
    t0 = time.monotonic()
    broken = not suspect and (await get_node_state(node))["ready"] is False
    patch = {"spec": {"unschedulable": True}}
    if broken or suspect:
        patch["metadata"] = {"annotations": {SUSPECT_KEY if suspect else CORDONED_KEY: str(int(time.time()))}}
    rc, _, err = await _kubectl("patch", "node", node, f"--patch={json.dumps(patch)}", *(["--dry-run=client"] if dry_run else []))
    back = " L1 uncordons it once it has been Ready for a while." if broken else ""
    return RemediationResult(
        action="cordon_node", target=node, namespace="", success=(rc == 0), dry_run=dry_run,
        duration_s=round(time.monotonic() - t0, 2),
        message=(f"Would cordon {node}." if dry_run else f"Cordoned {node}. No new pods will be scheduled there.{back}")
                if rc == 0 else f"Cordon failed: {err}",
    )


async def uncordon_node(node: str, dry_run: bool = False) -> RemediationResult:
    """Undo cordon_node(): schedulable again, and our mark removed. The caller checks that the cordon was ours."""
    patch = json.dumps({"metadata": {"annotations": {CORDONED_KEY: None}}, "spec": {"unschedulable": None}})
    rc, _, err = await _kubectl("patch", "node", node, f"--patch={patch}", *(["--dry-run=client"] if dry_run else []))
    return RemediationResult(
        action="uncordon_node", target=node, namespace="", success=(rc == 0), dry_run=dry_run,
        message=f"{'Would uncordon' if dry_run else 'Uncordoned'} {node}." if rc == 0 else f"Uncordon failed: {err}")


async def forget_cordon(node: str) -> None:
    """Someone uncordoned the node themselves: drop our marks, so a later cordon of theirs isn't taken for ours."""
    await _kubectl("annotate", "node", node, f"{CORDONED_KEY}-", f"{SUSPECT_KEY}-")


async def use_recreate_strategy(deployment: str, namespace: str, dry_run: bool = False) -> RemediationResult:
    """
    strategy -> Recreate: the old pod stops before the new one starts. The controller applies it to the
    rollout in progress. Deleting the old pod instead wouldn't do: its ReplicaSet recreates it, and it can take the volume again.
    """
    patch = json.dumps({"spec": {"strategy": {"type": "Recreate", "rollingUpdate": None}}})
    rc, _, err = await _kubectl("patch", "deployment", deployment, "-n", namespace, f"--patch={patch}",
                                *(["--dry-run=client"] if dry_run else []))
    return RemediationResult(
        action="use_recreate_strategy", target=deployment, namespace=namespace, success=(rc == 0), dry_run=dry_run,
        message="Rollout strategy set to Recreate, so the old pod releases the volume first." if rc == 0 else f"Patch failed: {err}")


SYNC_WAIT_S, RESIZE_WAIT_S, POLL_S = 45, 180, 3


async def sync_external_secret(name: str, namespace: str, dry_run: bool = False) -> RemediationResult:
    """Make External Secrets fetch the value again now (its documented force-sync annotation), and wait for the result."""
    def result(ok: bool, msg: str) -> RemediationResult:
        return RemediationResult(action="sync_external_secret", target=name, namespace=namespace, success=ok, dry_run=dry_run, message=msg)

    ref = ("externalsecrets.external-secrets.io", name, "-n", namespace)
    rc, before, err = await _kubectl_json("get", *ref)
    if rc != 0:
        return result(False, f"Could not read ExternalSecret {name}: {err}")
    rc, _, err = await _kubectl("annotate", *ref, f"force-sync={time.time_ns()}", "--overwrite", *(["--dry-run=client"] if dry_run else []))
    if rc != 0 or dry_run:
        return result(rc == 0, f"Would sync ExternalSecret {name} again." if rc == 0 else f"Could not trigger a sync: {err}")
    ready: dict = {}
    deadline = time.monotonic() + SYNC_WAIT_S
    while time.monotonic() < deadline:
        await asyncio.sleep(POLL_S)
        rc, now, _ = await _kubectl_json("get", *ref)
        st = now.get("status", {}) if rc == 0 else {}
        ready = next((c for c in st.get("conditions") or [] if c.get("type") == "Ready"), ready)
        if st.get("refreshTime") != (before.get("status") or {}).get("refreshTime") and st and ready.get("status") == "True":
            return result(True, f"ExternalSecret {name} synced.")
    return result(False, f"ExternalSecret {name} didn't sync within {SYNC_WAIT_S}s: {ready.get('message') or 'no status reported'}")


async def renew_certificate(name: str, namespace: str, dry_run: bool = False) -> RemediationResult:
    """
    Make cert-manager try to issue the certificate now instead of at the end of its back-off (up to 32 h).
    Sets the Issuing condition, which is what `cmctl renew` does.
    """
    def result(ok: bool, msg: str) -> RemediationResult:
        return RemediationResult(action="renew_certificate", target=name, namespace=namespace, success=ok, dry_run=dry_run, message=msg)

    ref = ("certificates.cert-manager.io", name, "-n", namespace)
    rc, cert, err = await _kubectl_json("get", *ref)
    if rc != 0:
        return result(False, f"Could not read Certificate {name}: {err}")
    if dry_run:                 # kubectl's own dry run reads certificates/status, which shadow mode may not
        return result(True, f"Would trigger a renewal of Certificate {name}.")
    conditions = [c for c in cert.get("status", {}).get("conditions") or [] if c.get("type") != "Issuing"]
    issuing = {"type": "Issuing", "status": "True", "reason": "ManuallyTriggered", "message": "Renewal triggered by Pod Observer",
               "observedGeneration": cert["metadata"].get("generation", 0), "lastTransitionTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    # The resourceVersion makes the API server refuse this if cert-manager wrote its status meanwhile.
    patch = json.dumps({"metadata": {"resourceVersion": cert["metadata"].get("resourceVersion")}, "status": {"conditions": conditions + [issuing]}})
    rc, _, err = await _kubectl("patch", *ref, "--subresource=status", "--type=merge", f"--patch={patch}")
    return result(rc == 0, f"Triggered a renewal of Certificate {name}." if rc == 0 else f"Could not trigger a renewal: {err}")


GI = 1024 ** 3


async def grow_volume(claim: str, namespace: str, max_size: str, dry_run: bool = False) -> RemediationResult:
    """
    Grow a PersistentVolumeClaim by half (at least 1 GiB), never past max_size (the workload's opt-in),
    and wait for the storage to follow. A volume can't be shrunk again.
    """
    def result(ok: bool, msg: str) -> RemediationResult:
        return RemediationResult(action="grow_volume", target=claim, namespace=namespace, success=ok, dry_run=dry_run, message=msg)

    cap = _parse_k8s_quantity(max_size)
    if cap <= 0:
        return result(False, f"Refused: max-volume-size {max_size!r} isn't a size like 50Gi.")
    rc, pvc, err = await _kubectl_json("get", "pvc", claim, "-n", namespace)
    if rc != 0:
        return result(False, f"Could not read PVC {claim}: {err}")
    if manager := gitops_manager(pvc.get("metadata", {})):
        return result(False, f"Refused: PVC {claim} is managed by {manager}. Raise its size in Git.")
    asked = pvc["spec"]["resources"]["requests"]["storage"]
    size, actual = _parse_k8s_quantity(asked), _parse_k8s_quantity((pvc.get("status", {}).get("capacity") or {}).get("storage"))
    if actual < size:
        return result(False, f"Refused: PVC {claim} is still being resized to {asked}.")     # some clouds allow one resize every 6 h
    if size >= cap:
        return result(False, f"Refused: PVC {claim} is already {asked}, at the {max_size} cap.")
    sc = pvc["spec"].get("storageClassName") or ""
    rc, cls, err = await _kubectl_json("get", "storageclass", sc) if sc else (1, {}, "it has no storage class")
    if rc != 0 or not cls.get("allowVolumeExpansion"):
        return result(False, f"Refused: PVC {claim} can't be expanded ({err or f'storage class {sc} does not allow it'}).")
    new = int(min(max(-(-size * 1.5 // GI) * GI, size + GI), cap))
    want = f"{new // GI}Gi" if new % GI == 0 else str(new)
    patch = json.dumps({"spec": {"resources": {"requests": {"storage": want}}}})
    rc, _, err = await _kubectl("patch", "pvc", claim, "-n", namespace, f"--patch={patch}", *(["--dry-run=client"] if dry_run else []))
    if rc != 0 or dry_run:
        return result(rc == 0, f"Would grow PVC {claim}: {asked} -> {want}." if rc == 0 else f"Resize refused: {err}")
    deadline = time.monotonic() + RESIZE_WAIT_S
    while time.monotonic() < deadline:
        await asyncio.sleep(POLL_S)
        rc, pvc, _ = await _kubectl_json("get", "pvc", claim, "-n", namespace)
        st = pvc.get("status", {}) if rc == 0 else {}
        if (_parse_k8s_quantity((st.get("capacity") or {}).get("storage")) >= new
                or any(c.get("type") == "FileSystemResizePending" for c in st.get("conditions") or [])):    # finishes when the pod restarts
            return result(True, f"PVC {claim} grown: {asked} -> {want}. Raise the size in its manifest too.")
    return result(False, f"Asked for PVC {claim} {asked} -> {want}, but the storage hasn't followed after {RESIZE_WAIT_S}s.")


def rerun_name(job: str, uid: str) -> str:
    """The retry's name. Fixed per failed Job, so the API server itself refuses a second retry."""
    return f"{job[:44].rstrip('-.')}-rerun-{hashlib.sha256(uid.encode()).hexdigest()[:8]}"


async def rerun_job(job: str, namespace: str, dry_run: bool = False) -> RemediationResult:
    """Run a failed Job once more, as a copy. The caller checks its owner opted in: rerunning isn't safe for every Job."""
    def result(ok: bool, msg: str) -> RemediationResult:
        return RemediationResult(action="rerun_job", target=job, namespace=namespace, success=ok, dry_run=dry_run, message=msg)

    rc, j, err = await _kubectl_json("get", "job", job, "-n", namespace)
    if rc != 0:
        return result(False, f"Could not read Job {job}: {err}")
    meta, spec = j["metadata"], j["spec"]
    # Kubernetes sets these per Job and refuses a copy that carries another Job's.
    own = ("controller-uid", "job-name", "batch.kubernetes.io/controller-uid", "batch.kubernetes.io/job-name")
    clean = lambda d: {k: v for k, v in (d or {}).items() if k not in own}
    if not spec.get("manualSelector"):
        spec.pop("selector", None)
    tmeta = spec["template"].setdefault("metadata", {})
    tmeta["labels"] = clean(tmeta.get("labels"))
    spec.setdefault("ttlSecondsAfterFinished", ops_jobs.KEEP_FINISHED_S)        # no owner, so nothing else would clean it up
    drop = (ALLOW_KEY, "kubectl.kubernetes.io/last-applied-configuration")
    manifest = {"apiVersion": "batch/v1", "kind": "Job", "spec": spec, "metadata": {
        "name": rerun_name(job, meta["uid"]), "namespace": namespace, "labels": clean(meta.get("labels")),
        "annotations": {k: v for k, v in (meta.get("annotations") or {}).items() if k not in drop} | {RERUN_OF_KEY: job}}}
    rc, msg = await ops_jobs._create(manifest, dry_run)
    return result(rc == 0, (f"Would rerun it as {manifest['metadata']['name']}." if dry_run else f"Rerunning it as {manifest['metadata']['name']}.")
                  if rc == 0 else f"Rerun refused: {msg}")


async def patch_startup_probe(
    deployment: str,
    namespace: str = "default",
    container: Optional[str] = None,
    dry_run: bool = False,
    kind: str = "deployment",
) -> RemediationResult:
    """
    Stop a liveness probe from killing a slow-starting app: add a startupProbe
    (a copy of the liveness probe allowing up to 5 minutes to start), or double
    an existing startupProbe's failureThreshold (max 60). Approval tier.
    """
    t0 = time.monotonic()
    rc, data, err = await _kubectl_json("get", kind, deployment, "-n", namespace)
    containers = data.get("spec", {}).get("template", {}).get("spec", {}).get("containers", []) if rc == 0 else []
    c = next((c for c in containers if container in (None, c.get("name"))), None)
    fail = lambda msg: RemediationResult(action="patch_startup_probe", target=deployment, namespace=namespace,
                                         success=False, dry_run=dry_run, message=msg)
    if c is None:
        return fail(f"Could not read {kind}/{deployment}: {err or 'container not found'}")
    if c.get("startupProbe"):
        current = c["startupProbe"].get("failureThreshold", 3)
        if current >= 60:
            return fail(f"The startupProbe already allows {current} failures. The app isn't just slow to start; check why.")
        probe = {**c["startupProbe"], "failureThreshold": min(current * 2, 60)}
        what = f"startupProbe.failureThreshold -> {probe['failureThreshold']}"
    elif c.get("livenessProbe"):
        probe = {k: v for k, v in c["livenessProbe"].items() if k != "initialDelaySeconds"}
        probe.update(periodSeconds=10, failureThreshold=30)
        what = "added a startupProbe (liveness check, up to 5 min to start)"
    else:
        return fail("The container has no liveness probe, so nothing is killing it during startup.")
    patch = json.dumps({"spec": {"template": {"spec": {"containers": [{"name": c["name"], "startupProbe": probe}]}}}})
    rc, _, err = await _kubectl("patch", kind, deployment, "-n", namespace, "--type=strategic", f"--patch={patch}",
                                *(["--dry-run=client"] if dry_run else []))
    return RemediationResult(
        action="patch_startup_probe", target=deployment, namespace=namespace, success=(rc == 0), dry_run=dry_run,
        duration_s=round(time.monotonic() - t0, 2),
        message=f"'{c['name']}': {what}." if rc == 0 else f"Patch failed: {err}",
    )


async def kubectl_set(
    what: str,              # image | env | resources
    workload: str,
    namespace: str,
    args: list[str],
    dry_run: bool = False,
    kind: str = "deployment",
) -> RemediationResult:
    """
    L2 (human-only) workload edit via `kubectl set image|env|resources`. Never
    called by L1. These change what the app runs with, so a person decides.
    `args` must be validated by the caller.
    """
    t0 = time.monotonic()
    rc, out, err = await _kubectl("set", what, f"{kind}/{workload}", "-n", namespace, *args,
                                  *(["--dry-run=server"] if dry_run else []))
    return RemediationResult(
        action=f"set_{what}", target=workload, namespace=namespace, success=(rc == 0), dry_run=dry_run,
        duration_s=round(time.monotonic() - t0, 2),
        # args aren't echoed: an env value may be a credential.
        message=(f"kubectl set {what} {kind}/{workload}: {out or 'no change'}"
                 if rc == 0 else f"kubectl set {what} failed: {err}"),
    )


async def force_image_repull(
    deployment: str,
    namespace: str = "default",
    dry_run: bool = False,
    kind: str = "deployment",   # deployment | statefulset | daemonset
) -> RemediationResult:
    """
    Force a fresh image pull by triggering a rollout restart.
    Useful for transient ImagePullBackOff (registry hiccup, cached stale layer).
    Not useful for bad image tags. Fix the tag first.
    """
    t0 = time.monotonic()

    if dry_run:
        return RemediationResult(
            action="force_image_repull", target=deployment, namespace=namespace,
            success=True, dry_run=True,
            message=f"Would run: kubectl rollout restart {kind}/{deployment} -n {namespace}",
        )

    rc, out, err = await _kubectl(
        "rollout", "restart", f"{kind}/{deployment}", "-n", namespace
    )

    if rc == 0:
        rc2, out2, _ = await _kubectl(
            "rollout", "status", f"{kind}/{deployment}",
            "-n", namespace, "--timeout=90s"
        )
        message = f"Rollout restart triggered. Status: {out2}"
    else:
        message = f"Rollout restart failed: {err}"

    return RemediationResult(
        action="force_image_repull", target=deployment, namespace=namespace,
        success=(rc == 0), dry_run=False,
        duration_s=round(time.monotonic() - t0, 2),
        message=message,
    )


async def delete_stuck_pod(
    pod: str,
    namespace: str = "default",
    dry_run: bool = False,
    force: bool = False,
) -> RemediationResult:
    """
    Force-delete a pod stuck in Terminating state.
    Requires force=True as an explicit opt-in. This is the one destructive L1 action.
    Only use when the pod has been Terminating for > 5 minutes and has no finalizers you own.
    """
    if not force:
        return RemediationResult(
            action="delete_stuck_pod", target=pod, namespace=namespace,
            success=False, dry_run=dry_run,
            message="Refused: force=True required. This is a destructive action. Confirm intent.",
        )

    t0 = time.monotonic()
    dry_flag = ["--dry-run=client"] if dry_run else []

    rc, out, err = await _kubectl(
        "delete", "pod", pod,
        "-n", namespace,
        "--force", "--grace-period=0",
        *dry_flag,
    )

    return RemediationResult(
        action="delete_stuck_pod", target=pod, namespace=namespace,
        success=(rc == 0), dry_run=dry_run,
        duration_s=round(time.monotonic() - t0, 2),
        message="Force-deleted stuck pod." if rc == 0 else f"Force-delete failed: {err}",
    )


async def delete_failed_pod(
    pod: str,
    namespace: str = "default",
    dry_run: bool = False,
) -> RemediationResult:
    """
    Delete a pod object that has already FAILED (phase=Failed, e.g. Evicted).
    Nothing is running in it, so this only removes the stale object. The
    controller replaced it long ago. Refuses anything not in phase Failed.
    """
    rc, data, err = await _kubectl_json("get", "pod", pod, "-n", namespace)
    phase = data.get("status", {}).get("phase") if rc == 0 else None
    if phase != "Failed":
        return RemediationResult(
            action="delete_failed_pod", target=pod, namespace=namespace, success=False, dry_run=dry_run,
            message=f"Refused: pod phase is {phase or 'unknown'} ({err or 'not Failed'}), only Failed pods are cleaned up.",
        )
    t0 = time.monotonic()
    rc, _, err = await _kubectl("delete", "pod", pod, "-n", namespace, *(["--dry-run=client"] if dry_run else []))
    return RemediationResult(
        action="delete_failed_pod", target=pod, namespace=namespace, success=(rc == 0), dry_run=dry_run,
        duration_s=round(time.monotonic() - t0, 2),
        message="Deleted the failed pod object (its controller already replaced it)." if rc == 0 else f"Delete failed: {err}",
    )


# ---------------------------------------------------------------------------
# Health verification (poll until Ready or timeout)
# ---------------------------------------------------------------------------

def _workload_ready(kind: str, obj: dict) -> tuple[bool, str]:
    """(every replica is ready, "2/3 ready") from a live Deployment / StatefulSet / DaemonSet object."""
    spec, st = obj.get("spec", {}), obj.get("status", {})
    if kind.lower() == "daemonset":
        desired, ready = st.get("desiredNumberScheduled", 0), st.get("numberReady", 0)
    else:
        desired, ready = spec.get("replicas", 1), st.get("readyReplicas", 0)
    done = desired > 0 and ready >= desired and st.get("observedGeneration", 0) >= obj.get("metadata", {}).get("generation", 0)
    if kind.lower() == "deployment" and not spec.get("paused"):
        # Mid-rollout the OLD pods are what's ready: only count it once they're gone.
        updated = st.get("updatedReplicas", 0)
        done = done and updated >= desired and st.get("replicas", 0) <= updated
    return done, f"{ready}/{desired} ready"


async def verify_workload_healthy(
    kind: str,
    name: str,
    namespace: str = "default",
    timeout_s: int = 120,
    poll_interval_s: int = 10,
) -> tuple[bool, str]:
    """
    Poll until every replica of the workload is Ready (and its rollout is done), or timeout.
    Returns (is_healthy: bool, message: str).

    Asks the workload, not its pods by name: one healthy sibling replica, or a pod of
    another workload sharing the name prefix (api / api-gateway), proves nothing.
    """
    deadline = time.monotonic() + timeout_s
    seen = "unknown"
    while time.monotonic() < deadline:
        rc, obj, err = await _kubectl_json("get", kind.lower(), name, "-n", namespace)
        if rc == 0:
            ok, seen = _workload_ready(kind, obj)
            if ok:
                return True, f"{kind}/{name}: {seen}."
        else:
            seen = err[:200]
        await asyncio.sleep(poll_interval_s)

    return False, f"Timeout after {timeout_s}s. {kind}/{name} is not healthy ({seen})."
