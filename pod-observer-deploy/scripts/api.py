"""
api.py. FastAPI HTTP service wrapping the k8s-pod-observer toolkit.

Exposes the L1 runbook and observer functions as REST endpoints so any
service (another monitor, alertmanager webhook, CI/CD pipeline) can
trigger a diagnosis or L1 remediation over HTTP.

Endpoints:
  GET  /health                   Liveness probe
  GET  /ready                    Readiness probe (checks kubectl connectivity)
  POST /observe/namespace        namespace_health_sweep
  POST /l1/diagnose              Run the full L1 runbook for a pod
  GET  /cluster/{nodes,workloads,events,describe} . Cluster-wide views for the dashboard
  GET  /pod/detail               Everything about one pod in a single call
  POST /fix/{action}             One remediation (dry-run by default); GET /fix/log audits them
  POST /agent/propose            Claude investigates a pod and names the likely cause (writes nothing)

All responses are JSON-serialised Pydantic models.
ANTHROPIC_API_KEY is read from the environment (injected via Kubernetes Secret).

No built-in authentication: this service is meant for internal use. Keep it
on a ClusterIP Service and reach it with kubectl port-forward (or behind your
own authenticating proxy).
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal, Optional
from urllib.parse import urlsplit

import anthropic
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, StringConstraints

import addons
import backups
import explain
import images
import l2
import metrics
import ops_jobs
import pod_observer as obs
import remediators as rem
import state
import watcher
import web_guard
from l1_runbook import run_l1_runbook
from orchestrator import find_issue


# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------

# uvicorn only configures its own loggers; without this every INFO line (watcher
# decisions, the audit trail) is dropped. Audit lines are bare JSON, one per line.
logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
_audit_handler = logging.StreamHandler()
_audit_handler.setFormatter(logging.Formatter("%(message)s"))
logging.getLogger("pod-observer.audit").addHandler(_audit_handler)
logging.getLogger("pod-observer.audit").propagate = False

API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
SHUTDOWN_DRAIN_S = float(os.environ.get("SHUTDOWN_DRAIN_SECONDS", "120"))
VERSION = os.environ.get("POD_OBSERVER_VERSION", "dev")          # the chart's appVersion
WATCHER_ENABLED = os.environ.get("WATCHER_ENABLED", "true").lower() == "true"


@asynccontextmanager
async def _lifespan(app: FastAPI):
    # Restore budgets, history, dedupe and the action log BEFORE the watcher can act.
    await state.load_all()
    v = await obs.check_kubectl_version()
    if v.get("supported") is False:
        logging.getLogger("pod-observer").warning(
            "kubectl %s is more than one minor version from the API server %s. Unsupported; "
            "rebuild the image with --build-arg KUBECTL_VERSION=<server version>", v["client"], v["server"])
    saver = asyncio.create_task(state.run())
    if WATCHER_ENABLED:
        watcher.start()
    yield
    await watcher.shutdown(SHUTDOWN_DRAIN_S)
    saver.cancel()
    await state.flush()


# Cluster-wide views, shared by every dashboard: one fetch every few seconds no
# matter how many people are watching, and concurrent requests wait for the same
# fetch instead of each listing every pod. A real fix clears it (see /fix).
VIEW_TTL_S = float(os.environ.get("VIEW_CACHE_SECONDS", "4"))
_views: dict[str, tuple[float, asyncio.Future]] = {}


async def _shared(key: str, fetch):
    now = time.monotonic()
    hit = _views.get(key)
    if hit and (not hit[1].done() or now - hit[0] < VIEW_TTL_S):      # still fetching (slow cluster): wait for it
        return await asyncio.shield(hit[1])
    fut = asyncio.ensure_future(fetch())
    _views[key] = (now, fut)
    try:
        return await asyncio.shield(fut)
    except Exception:
        if _views.get(key, (0, None))[1] is fut:
            del _views[key]                     # never serve a cached failure
        raise


app = FastAPI(
    title="k8s-pod-observer",
    description="L1 Kubernetes pod observation and remediation service",
    version=VERSION,
    lifespan=_lifespan,
)

# Only these Host names may reach the dashboard and API (see web_guard.py).
_OWN_NS = os.environ.get("POD_NAMESPACE", "pod-observer")
ALLOWED_HOSTS = {h.strip().lower() for h in os.environ.get("ALLOWED_HOSTS", "").split(",") if h.strip()} | {
    "localhost", "127.0.0.1", "::1",
    "pod-observer", f"pod-observer.{_OWN_NS}", f"pod-observer.{_OWN_NS}.svc", f"pod-observer.{_OWN_NS}.svc.cluster.local",
    *([urlsplit(os.environ["DASHBOARD_URL"]).hostname] if urlsplit(os.environ.get("DASHBOARD_URL", "")).hostname else []),
}

# The dashboard page and its lists shrink ~5-10x, which is what a port-forward or VPN feels.
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=5)

web_guard.install(app, ALLOWED_HOSTS, open_paths={"/health", "/ready", "/metrics"}, setting="dashboard.allowedHosts")


STATIC_DIR = Path(__file__).parent / "static"


# ---------------------------------------------------------------------------
# Dashboard UI
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse, tags=["ui"])
async def dashboard() -> HTMLResponse:
    """Serves the built-in incident timeline / diagnose / logs dashboard."""
    return HTMLResponse((STATIC_DIR / "dashboard.html").read_text())


# ---------------------------------------------------------------------------
# Request / response schemas
# ---------------------------------------------------------------------------

# Object names from callers become kubectl argv: they must be valid names (empty allowed:
# "missing" is reported per action), never something kubectl would read as a flag.
_NAME = rf"^(?:{obs.NAME_PATTERN})?$"
Name = Annotated[str, StringConstraints(pattern=_NAME)]
NameQ = Annotated[str, Query(pattern=_NAME)]


class L1DiagnoseRequest(BaseModel):
    pod:        Name
    namespace:  Name = "default"
    api_key:    Optional[str] = None    # overrides ANTHROPIC_API_KEY for this call


class L1SweepRequest(BaseModel):
    namespace: Name = "default"


# ---------------------------------------------------------------------------
# Probes
# ---------------------------------------------------------------------------

@app.get("/health", tags=["probes"])
async def health():
    """
    Liveness probe. 503 when the watcher is enabled but no longer watching (thread
    gone, or no successful watch for a while), so Kubernetes restarts the pod
    instead of leaving a green-but-blind watcher running.
    """
    problem = watcher.problem() if WATCHER_ENABLED else None
    if problem:
        return JSONResponse({"status": "unhealthy", "problem": problem}, status_code=503)
    return {"status": "ok", "version": VERSION}


@app.get("/metrics", tags=["probes"], response_class=PlainTextResponse)
async def prometheus_metrics() -> str:
    """Prometheus metrics: incidents, fixes, budgets, Claude calls, watcher health."""
    s = watcher.status()
    last_ok = s["stream_ok_at"] or s["started_at"]
    return metrics.render({
        "pod_observer_watcher_up": ("1 when the watcher is watching the cluster (0 if stopped or unhealthy).",
                                    int(WATCHER_ENABLED and s["running"] and not s["problem"])),
        "pod_observer_watch_last_success_age_seconds": ("Seconds since the pod watch last worked.",
                                                        time.time() - last_ok if last_ok else -1),
        "pod_observer_in_flight": ("Incidents being diagnosed or fixed right now.", s["in_flight"]),
        "pod_observer_paused": ("1 during a maintenance window (automatic fixes paused).", int(bool(s["pause"].get("active")))),
        "pod_observer_enforcing": ("1 when L1 applies fixes (0 in shadow mode or with remediation off).",
                                   int(s["remediation_enabled"] and s["remediation_mode"] != "shadow")),
        "pod_observer_state_saved": ("0 when the state ConfigMap could not be saved.", int(not s["state"]["last_error"])),
        "pod_observer_l2_open_tickets": ("L2 tickets not yet resolved.", sum(t["status"] != "resolved" for t in l2.tickets.values())),
    })


@app.get("/ready", tags=["probes"])
async def ready() -> dict:
    """Readiness probe. Checks that kubectl runs and the Anthropic API key is set."""
    kubectl_ok = (await obs._kubectl("version", "--client"))[0] == 0
    api_key_set = bool(API_KEY)
    return {
        "status": "ready" if kubectl_ok and api_key_set else "degraded",
        "kubectl_ok": kubectl_ok,
        "api_key_set": api_key_set,
    }


# ---------------------------------------------------------------------------
# Watcher endpoints
# ---------------------------------------------------------------------------

@app.get("/watch/status", tags=["watch"])
async def watch_status() -> dict:
    """
    Watcher loop status: whether the Kubernetes watch stream is connected,
    how many pod events it has seen, and how many diagnoses it has triggered.
    """
    return {**watcher.status(), "actions_enabled": ACTIONS_ENABLED, "kubectl": obs.KUBECTL_VERSIONS, "version": VERSION}


async def _all_pods() -> list:
    try:
        return await _shared("pods", lambda: obs.get_namespace_pods(all_namespaces=True, strict=True))
    except RuntimeError as e:       # an empty list would read as "all healthy"
        raise HTTPException(status_code=503, detail=f"Can't read the cluster: {e}")


@app.get("/watch/live", tags=["watch"])
async def watch_live() -> dict:
    """
    Pods that are unhealthy RIGHT NOW, cluster-wide. Derived from current
    cluster state, not the history log. A pod that was escalated an hour ago
    but has since recovered, been rescheduled, or deleted will not appear
    here even though it's still in /watch/history.
    """
    pods = await _all_pods()
    unhealthy = []
    for p in pods:
        ready_count, _, total_count = p.ready.partition("/")
        ready_count = int(ready_count) if ready_count.isdigit() else 0
        total_count = int(total_count) if total_count.isdigit() else 0
        # Succeeded (completed Jobs) are healthy by definition even though
        # their containers show 0/N ready after exiting. Don't flag those.
        # Historical restart counts don't matter here either: a pod that's
        # Running and fully ready right now is not a live issue, no matter
        # how many times it crashed in the past (that's what /watch/history
        # is for). Only current phase/readiness counts as "live".
        is_unhealthy = (
            p.phase == "Failed"
            or p.phase in ("Pending", "Unknown")
            or (p.phase == "Running" and ready_count < total_count)
        )
        if is_unhealthy:
            unhealthy.append(p.model_dump())
    return {"count": len(unhealthy), "items": unhealthy}


@app.get("/watch/history", tags=["watch"])
async def watch_history(limit: int = 50) -> dict:
    """
    Recent diagnoses the watcher triggered on its own (newest first), without
    waiting for a manual /l1/diagnose call. An incident that stays broken keeps
    one row: re-checks update it, and detected_at stays when it started.
    `recovery` (state, at, detail) is added once it's over; see recovery.py.
    """
    items = list(watcher.history)[:limit]
    return {"count": len(items), "items": items}


@app.get("/watch/needs-attention", tags=["watch"])
async def watch_needs_attention() -> dict:
    return await _shared("needs-attention", _needs_attention)


async def _needs_attention() -> dict:
    """
    Things L1 couldn't fix on its own and a human should look at. I.e. the
    most recent history entry per pod where resolution was "escalated" or
    "needs_human", filtered down to ones that are still actually a problem
    right now (the pod still exists and hasn't since become healthy on its
    own). A pod that recovered or was deleted after being escalated won't
    show up here even though the escalation is still in /watch/history.
    """
    latest_by_pod: dict[tuple[str, str], dict] = {}
    for item in watcher.history:
        key = (item["pod"], item["namespace"])
        if key not in latest_by_pod:  # history is newest-first
            latest_by_pod[key] = item

    candidates = [
        item for item in latest_by_pod.values()
        if item["resolution"] in ("escalated", "needs_human")
    ]

    # Workload / Job / node incidents: drop once fixed (healthy for l2.RECOVERED_AFTER_S) or gone.
    others = [i for i in candidates if i.get("kind", "Pod") != "Pod"]
    workloads, nodes = await asyncio.gather(obs.get_cluster_workloads(), obs.get_cluster_nodes()) if others else ({}, {})
    wl_health = {(w["namespace"], w["kind"], w["name"]): w.get("health") for w in workloads.get("items", [])}
    node_ready = {n["name"]: n["ready"] for n in nodes.get("items", [])}

    failed_jobs = None                   # None: not known, so no Job counts as gone
    if any(i["kind"] == "Job" for i in others):
        try:
            failed_jobs = {(j["namespace"], j["name"]) for j in await obs.get_failed_jobs(strict=True)}
        except RuntimeError:
            pass

    def _fixed(item: dict) -> bool:
        kind, ns, name = item["kind"], item["namespace"], item["pod"]
        if kind == "Node":
            if item["failure_class"] == "NodeSuspect":          # Ready all along: over once someone has uncordoned it
                return not nodes.get("error") and not any(n["name"] == name and n.get("unschedulable") for n in nodes.get("items", []))
            return not nodes.get("error") and node_ready.get(name, True)
        if kind in ("Certificate", "ExternalSecret", "PersistentVolumeClaim"):
            return False                                        # the watcher records "resolved" once it's healthy or gone
        if kind == "Job":
            return failed_jobs is not None and (ns, name) not in failed_jobs     # stays failed until it's deleted
        return not workloads.get("error") and wl_health.get((ns, kind, name), "ok") == "ok"

    pods = {(p.namespace, p.name): p for p in await _all_pods()} if len(others) < len(candidates) else {}

    def _still_needs_attention(item: dict) -> Optional[dict]:
        if item.get("kind", "Pod") != "Pod":
            key = f"incident:{item['kind']}/{item['namespace']}/{item['pod']}"
            return None if l2.settled(key, _fixed(item)) else item
        p = pods.get((item["namespace"], item["pod"]))
        if p is None or p.phase == "Succeeded":
            return None  # gone, or finished
        up, _, total = p.ready.partition("/")
        ready = p.phase == "Running" and up == total
        return None if ready else {**item, "current_phase": p.phase, "current_ready": ready}   # ready: recovered on its own

    items = [r for r in map(_still_needs_attention, candidates) if r is not None]
    items.sort(key=lambda i: i["detected_at"], reverse=True)
    return {"count": len(items), "items": items}


@app.get("/watch/containers", tags=["watch"])
async def watch_containers() -> dict:
    """
    Full per-container inventory across all namespaces for the Containers tab:
    phase, ready, restarts, state/reason, image, node, and live CPU + memory
    usage vs limits. Rows are sorted unhealthy-first.
    """
    out = await _shared("containers", obs.get_cluster_containers)
    if out.get("error"):
        raise HTTPException(status_code=503, detail=f"Can't read the cluster: {out['error']}")
    return out


# ---------------------------------------------------------------------------
# Cluster-wide views (dashboard tabs)
# ---------------------------------------------------------------------------

@app.get("/cluster/nodes", tags=["cluster"])
async def cluster_nodes() -> dict:
    """Every node: readiness, pressure, cordon state, taints, CPU/memory vs allocatable."""
    return await _shared("nodes", obs.get_cluster_nodes)


@app.get("/cluster/images", tags=["cluster"])
async def cluster_images() -> dict:
    """Every workload's images: tag kind (digest / version / mutable) and the build (digest) each pod runs."""
    return await _shared("images", images.get_images)


@app.get("/cluster/addons", tags=["cluster"])
async def cluster_addons() -> dict:
    """cert-manager Certificates / Issuers, ExternalSecrets / stores, Ingresses and ingress controllers: health of each."""
    return await _shared("addons", addons.get_addons)


@app.get("/cluster/backups", tags=["cluster"])
async def cluster_backups() -> dict:
    """Backup CronJobs (age of the last good run) and volumes nothing backs up."""
    return await _shared("backups", backups.get_backups)


@app.get("/cluster/workloads", tags=["cluster"])
async def cluster_workloads() -> dict:
    """Deployments / StatefulSets / DaemonSets with replica counts and rollout state."""
    return await _shared("workloads", obs.get_cluster_workloads)


@app.get("/cluster/events", tags=["cluster"])
async def cluster_events(limit: int = 300) -> dict:
    """Recent events across all namespaces, newest first."""
    return await _shared(f"events:{limit}", lambda: obs.get_cluster_events(limit))


@app.get("/cluster/describe", tags=["cluster"])
async def cluster_describe(kind: str, name: NameQ, namespace: Optional[NameQ] = None) -> dict:
    """Raw `kubectl describe` for a pod, deployment, statefulset, daemonset or node."""
    if kind not in ("pod", "deployment", "statefulset", "daemonset", "node"):
        raise HTTPException(status_code=400, detail=f"Unsupported kind '{kind}'.")
    return {"text": await obs.describe(kind, name, namespace)}


@app.get("/pod/detail", tags=["cluster"])
async def pod_detail(pod: NameQ, namespace: NameQ = "default") -> dict:
    """
    Everything about one pod in a single call. Status, events, live resource
    usage, owning workload (+ rollout state for Deployments), namespace quota, and raw
    `kubectl describe`. So the dashboard's pod drawer needs nothing else.
    """
    status, events, usage, workload, quota, text = await asyncio.gather(
        obs.get_pod_status(pod, namespace),
        obs.get_pod_events(pod, namespace),
        obs.get_pod_resource_usage(pod, namespace),
        obs.resolve_owning_workload(pod, namespace),
        obs.get_resourcequota_status(namespace),
        obs.describe("pod", pod, namespace),
    )
    deployment = workload[1] if workload and workload[0] == "Deployment" else None
    rollout, gitops = await asyncio.gather(
        obs.get_deployment_conditions(deployment, namespace) if deployment else asyncio.sleep(0),
        obs.get_gitops_manager(*workload, namespace) if workload else asyncio.sleep(0),
    )
    return {
        "status": status.model_dump(),
        "events": [e.model_dump() for e in events],
        "usage": usage.model_dump(),
        "deployment": deployment,
        "workload": {"kind": workload[0], "name": workload[1]} if workload else None,
        "rollout": rollout.model_dump() if rollout else None,
        "gitops": gitops,
        "quota": quota.model_dump(),
        "describe": text,
    }


@app.get("/pod/why", tags=["cluster"])
async def pod_why(pod: NameQ, namespace: NameQ = "default") -> dict:
    """Why this pod is broken: cause, what changed (deploy, config), the error line it died on, and the fix that fits."""
    return await explain.explain(pod, namespace)


# ---------------------------------------------------------------------------
# Fix actions. Every one dry-runs by default; the dashboard previews the
# dry-run, asks for confirmation, then re-sends with dry_run=false.
# ---------------------------------------------------------------------------

ACTIONS_ENABLED = os.environ.get("DASHBOARD_ACTIONS_ENABLED", "true").lower() == "true"


class FixRequest(BaseModel):
    namespace:  Name = "default"
    pod:        Optional[Name] = None
    deployment: Optional[Name] = None   # workload name (Deployment, StatefulSet or DaemonSet. See kind)
    kind:       Literal["deployment", "statefulset", "daemonset"] = "deployment"
    container:  Optional[Name] = None
    new_limit:  Optional[str] = None    # patch_memory_limit, e.g. "512Mi"
    replicas:   Optional[int] = None    # scale_replicas
    node:       Optional[Name] = None   # cordon_node
    image:      Optional[str] = None    # set_image
    env_name:   Optional[str] = None    # set_env
    env_value:  Optional[str] = None    # set_env
    requests:   Optional[str] = None    # set_resources, e.g. "cpu=100m,memory=64Mi"
    limits:     Optional[str] = None    # set_resources
    ticket:     Optional[str] = None    # L2 ticket id. A real fix is noted on it
    dry_run:    bool = True


# L2 inputs become kubectl argv (no shell); these also stop a value being read as a flag.
_IMAGE_RE     = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/:@-]{0,254}")
_CONTAINER_RE = re.compile(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?")
_ENV_NAME_RE  = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}")
_RESOURCES_RE = re.compile(r"(cpu|memory)=[0-9]+(\.[0-9]+)?[A-Za-z]{0,2}(,(cpu|memory)=[0-9]+(\.[0-9]+)?[A-Za-z]{0,2})?")


def _l2_args(action: str, r: FixRequest) -> list[str]:
    """Validated `kubectl set` args for an L2 action; 400 on bad input."""
    def bad(msg: str):
        raise HTTPException(status_code=400, detail=msg)
    if r.container and not _CONTAINER_RE.fullmatch(r.container):
        bad("Invalid container name.")
    only = ["-c", r.container] if r.container else []
    if action == "set_image":
        if not r.image or not _IMAGE_RE.fullmatch(r.image):
            bad("set_image needs a valid image, e.g. busybox:1.36.")
        return [f"{r.container or '*'}={r.image}"]
    if action == "set_env":
        if not r.env_name or not _ENV_NAME_RE.fullmatch(r.env_name):
            bad("set_env needs a valid variable name, e.g. DATABASE_URL.")
        return [*only, f"{r.env_name}={r.env_value or ''}"]
    if not (r.requests or r.limits):
        bad("set_resources needs requests and/or limits, e.g. cpu=100m,memory=64Mi.")
    for v in (r.requests, r.limits):
        if v and not _RESOURCES_RE.fullmatch(v):
            bad(f"'{v}' isn't cpu=…,memory=… (e.g. cpu=100m,memory=64Mi).")
    return [*only, *([f"--requests={r.requests}"] if r.requests else []), *([f"--limits={r.limits}"] if r.limits else [])]


def _l2(action: str):
    what = action.removeprefix("set_")
    return ("deployment", lambda r: rem.kubectl_set(what, r.deployment, r.namespace, _l2_args(action, r),
                                                      dry_run=r.dry_run, kind=r.kind))


_FIXES = {
    # action: (needs, call)
    "restart_pod":         ("pod",        lambda r: rem.restart_pod(r.pod, r.namespace, dry_run=r.dry_run)),
    "delete_stuck_pod":    ("pod",        lambda r: rem.delete_stuck_pod(r.pod, r.namespace, dry_run=r.dry_run, force=True)),
    "rollout_restart":     ("deployment", lambda r: rem.force_image_repull(r.deployment, r.namespace, dry_run=r.dry_run, kind=r.kind)),
    "rollback_deployment": ("deployment", lambda r: rem.rollback_deployment(r.deployment, r.namespace, dry_run=r.dry_run, kind=r.kind)),
    "patch_memory_limit":  ("deployment", lambda r: rem.patch_memory_limit(r.deployment, r.namespace, container=r.container,
                                                                             new_limit=r.new_limit or None, dry_run=r.dry_run, kind=r.kind)),
    "scale_replicas":      ("deployment", lambda r: rem.scale_replicas(r.deployment, r.namespace, replicas=r.replicas,
                                                                         dry_run=r.dry_run, kind=r.kind)),
    # Approval tier. Proposed by L1, applied only when a human approves them here.
    "patch_startup_probe": ("deployment", lambda r: rem.patch_startup_probe(r.deployment, r.namespace, container=r.container,
                                                                              dry_run=r.dry_run, kind=r.kind)),
    "cordon_node":         ("node",       lambda r: rem.cordon_node(r.node, dry_run=r.dry_run)),
    # L2 tier. Never run by L1; a human changes what the workload runs with.
    "set_image":           _l2("set_image"),
    "set_env":             _l2("set_env"),
    "set_resources":       _l2("set_resources"),
}


def _require_actions() -> None:
    if not ACTIONS_ENABLED:
        raise HTTPException(status_code=403, detail="Dashboard actions are disabled (DASHBOARD_ACTIONS_ENABLED=false).")


@app.post("/fix/{action}", tags=["fix"])
async def fix(action: str, req: FixRequest, request: Request) -> dict:
    """
    Run one remediation from the dashboard. Actions: restart_pod,
    delete_stuck_pod, rollout_restart, rollback_deployment,
    patch_memory_limit, scale_replicas; L2: set_image, set_env,
    set_resources. dry_run defaults to true. Real (non-dry-run) calls are
    recorded in GET /fix/log, and on the L2 ticket when `ticket` is given.
    """
    _require_actions()
    if action not in _FIXES:
        raise HTTPException(status_code=400, detail=f"Unknown action '{action}'.")
    needs, call = _FIXES[action]
    if not getattr(req, needs):
        raise HTTPException(status_code=400, detail=f"'{action}' needs a {'workload name (deployment)' if needs == 'deployment' else needs}.")
    if action == "scale_replicas" and req.replicas is None:
        raise HTTPException(status_code=400, detail="'scale_replicas' needs replicas.")
    if action == "scale_replicas" and req.kind == "daemonset":
        raise HTTPException(status_code=400, detail="A DaemonSet runs one pod per node and can't be scaled.")
    # Same namespace scope as L1: kube-system, Pod Observer's own namespace etc. are never changed from here.
    out_of_scope = watcher.namespace_scope(req.namespace) if needs != "node" else None
    if out_of_scope:
        raise HTTPException(status_code=403, detail=f"Out of scope: {out_of_scope}.")
    workload = f"{req.namespace}/{req.deployment}" if needs == "deployment" and not req.dry_run else None
    if workload in rem.changing:
        raise HTTPException(status_code=409, detail=f"{rem.changing[workload]} is changing {workload} right now. "
                                                    "Wait until that fix is verified, then try again.")
    if workload:
        rem.changing[workload] = "An engineer"
    try:
        result = await call(req)
    finally:
        if workload:
            del rem.changing[workload]
    if not result.dry_run:
        _views.clear()                          # the next refresh shows the change, not a cached view
    # No built-in auth, so the caller's address is the best "who" there is (127.0.0.1 = port-forward).
    rem.audit(action, result, actor="dashboard",
              request=req.model_dump() | ({"env_value": "<redacted>"} if req.env_value else {})
              | {"client": request.client.host if request.client else None})
    if req.ticket and not result.dry_run and req.ticket in l2.tickets:
        l2.update(req.ticket, by="dashboard", note=f"{action} {'succeeded' if result.success else 'FAILED'}: {result.message}")
    return result.model_dump()


# ---------------------------------------------------------------------------
# Ops jobs. One-off maintenance commands from templates in the Helm values
# ---------------------------------------------------------------------------

class OpsRunRequest(BaseModel):
    template: str
    params:   dict[str, str] = {}
    reason:   str
    dry_run:  bool = True


@app.get("/ops/jobs", tags=["ops"])
async def ops_list() -> dict:
    """The ops job templates (exactly what each runs) and recent runs."""
    return {"enabled": ACTIONS_ENABLED and bool(ops_jobs.TEMPLATES),
            "templates": [ops_jobs.public(t) for t in ops_jobs.TEMPLATES.values()],
            **(await ops_jobs.runs() if ops_jobs.TEMPLATES else {"items": [], "error": None})}


@app.post("/ops/run", tags=["ops"])
async def ops_run(req: OpsRunRequest, request: Request) -> dict:
    """Run an ops job template. dry_run (default) only asks the API server to validate the Job."""
    _require_actions()
    started = time.monotonic()
    try:
        out = await ops_jobs.run(req.template, req.params, req.reason, req.dry_run)
    except ops_jobs.OpsError as e:
        raise HTTPException(status_code=400, detail=str(e))
    t = ops_jobs.TEMPLATES[req.template]
    rem.audit(f"ops_job:{req.template}",
              rem.RemediationResult(action=f"ops_job:{req.template}", target=out["job"], namespace=out["namespace"],
                                    success=out["ok"], message=out["message"], dry_run=out["dry_run"],
                                    duration_s=round(time.monotonic() - started, 2)),
              actor="dashboard", request={"template": req.template, "params": req.params, "reason": req.reason,
                                          "command": t["command"] + t.get("args", []),
                                          "client": request.client.host if request.client else None})
    if not out["dry_run"]:
        _views.clear()
    return out


@app.get("/ops/logs", tags=["ops"])
async def ops_logs(namespace: NameQ, job: NameQ) -> dict:
    try:
        return {"text": await ops_jobs.logs(namespace, job)}
    except ops_jobs.OpsError as e:
        raise HTTPException(status_code=404, detail=str(e))


# ---------------------------------------------------------------------------
# L2 queue. Escalations waiting on a human
# ---------------------------------------------------------------------------

Short = Annotated[str, StringConstraints(max_length=120)]   # caps what lands in the state ConfigMap


class TicketUpdate(BaseModel):
    id:     str                 # only looked up; <namespace>/<kind>/<name>/<class> can be long
    by:     Short = "dashboard"
    status: Optional[Literal["open", "acknowledged", "resolved"]] = None
    owner:  Optional[Short] = None
    note:   Optional[Annotated[str, StringConstraints(max_length=2000)]] = None


@app.get("/l2/queue", tags=["l2"])
async def l2_queue() -> dict:
    """Tickets L1 escalated: open and acknowledged first, then resolved."""
    items = l2.queue()
    return {"open": sum(1 for t in items if t["status"] != "resolved"), "items": items}


@app.post("/l2/queue/update", tags=["l2"])
async def l2_update(req: TicketUpdate) -> dict:
    """Acknowledge, assign, resolve, or add a note to a ticket."""
    if req.id not in l2.tickets:
        raise HTTPException(status_code=404, detail=f"No ticket '{req.id}'.")
    return l2.update(req.id, by=req.by[:64] or "dashboard", status=req.status,
                     owner=None if req.owner is None else req.owner[:64], note=(req.note or "")[:2000] or None)


class PauseRequest(BaseModel):
    minutes: float = 60
    reason:  str = ""


@app.get("/pause", tags=["fix"])
async def get_pause() -> dict:
    """Is automatic remediation paused cluster-wide (maintenance window)?"""
    return watcher.pause_status()


@app.post("/pause", tags=["fix"])
async def pause(req: PauseRequest) -> dict:
    """Pause automatic fixes cluster-wide for `minutes` (diagnosis and notifications continue)."""
    _require_actions()
    if not 1 <= req.minutes <= 24 * 60:
        raise HTTPException(status_code=400, detail="minutes must be between 1 and 1440.")
    return watcher.set_pause(req.minutes, req.reason)


@app.delete("/pause", tags=["fix"])
async def resume() -> dict:
    """End the maintenance window now."""
    _require_actions()
    return watcher.clear_pause()


@app.get("/fix/log", tags=["fix"])
async def fix_log() -> dict:
    """Every fix applied to the cluster. By L1 automatically or from the dashboard. Newest first."""
    return {"items": list(rem.action_log)}


class AgentRequest(BaseModel):
    pod:       Name
    namespace: Name = "default"
    issue:     str = ""
    api_key:   Optional[str] = None


@app.post("/agent/propose", tags=["fix"])
async def agent_propose(req: AgentRequest) -> dict:
    """
    Claude investigates the pod with read-only tools and returns its
    classification and root cause. Nothing is written. The dashboard offers
    the matching POST /fix/{action}, which dry-runs and asks before applying.
    """
    key = req.api_key or API_KEY
    if not key:
        raise HTTPException(status_code=503, detail="No Anthropic API key. Set one in the dashboard or on the deployment.")
    try:
        return (await find_issue(req.pod, req.namespace, req.issue, api_key=key)).model_dump()
    except metrics.ClaudeCapReached as e:
        raise HTTPException(status_code=429, detail=str(e))
    except anthropic.APIError as e:          # bad key, overloaded, no route to the API
        raise HTTPException(status_code=502, detail=f"Claude API: {e.message}")


# ---------------------------------------------------------------------------
# Observation endpoints
# ---------------------------------------------------------------------------

@app.post("/observe/namespace", tags=["observe"])
async def observe_namespace(req: L1SweepRequest) -> dict:
    """
    Full namespace health snapshot:
    non-running pods, high-restart pods, warning events, node pressure, unbound PVCs.
    """
    result = await obs.namespace_health_sweep(req.namespace)
    return result.model_dump()


@app.post("/observe/logs", tags=["observe"])
async def observe_logs(
    pod: NameQ,
    namespace: NameQ = "default",
    container: Optional[NameQ] = None,
    previous: bool = False,
    tail: int = 100,
) -> dict:
    """Fetch pod logs. Set previous=true for last crashed container output."""
    result = await obs.get_pod_logs(pod, namespace, container, previous, tail)
    return result.model_dump()


# ---------------------------------------------------------------------------
# L1 runbook endpoints
# ---------------------------------------------------------------------------

@app.post("/l1/diagnose", tags=["l1"])
async def l1_diagnose(req: L1DiagnoseRequest) -> dict:
    """
    Run the full L1 troubleshooting runbook for a pod.

    Decision tree: Observe -> Classify -> Remediate -> Verify -> Resolve or Escalate.

    Returns RunbookResult with:
      - resolution: "resolved" | "escalated" | "needs_human"
      - severity: P1 | P2 | P3
      - steps: every decision taken
      - remediations: what was tried and whether it worked
      - escalation_packet: structured L2 handoff (if not resolved)

    `api_key` in the request body overrides the ANTHROPIC_API_KEY env var for
    this call only. Lets the dashboard supply a key the user typed in the UI
    without it ever being baked into a cluster Secret.

    The owning workload and the remediation scope are worked out here exactly as
    the watcher does. Never taken from the caller. So this can't fix anything
    the watcher wouldn't (excluded namespaces, opt-out labels, a pause). On a
    read-only dashboard (dashboard.enableActions=false) it only diagnoses.
    """
    workload = await obs.resolve_owning_workload(req.pod, req.namespace) if watcher.ENABLE_REMEDIATION else None
    # No key is fine: the runbook is deterministic; Claude only drafts L2
    # suggestions on escalation, with a static fallback when no key is set.
    async with watcher.workload_turn(req.namespace, workload[1], workload[0]) if workload else watcher.workload_turn(req.namespace, req.pod):
        # Read after the wait, like the watcher: a pause or opt-out set meanwhile must count.
        scope = watcher.namespace_scope(req.namespace)          # a bare pod in kube-system is still off-limits
        if not ACTIONS_ENABLED:
            scope = scope or "this dashboard is read-only, dashboard.enableActions=false"
        if workload and not scope:
            try:
                scope = await watcher.scope_reason(req.namespace, *workload,
                                                   pod_meta=await obs.get_metadata("pod", req.pod, req.namespace))
            except obs.Unreadable as e:
                scope = str(e)
        result = await run_l1_runbook(
            pod=req.pod,
            namespace=req.namespace,
            deployment=workload[1] if workload else None,
            kind=workload[0] if workload else "Deployment",
            api_key=req.api_key or API_KEY,
            scope_reason=scope,
        )
    return result.model_dump()
