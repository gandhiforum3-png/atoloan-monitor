"""
watcher.py. Event-driven pod health watcher.

Holds one persistent connection to the Kubernetes watch API (list_pod_for_all_namespaces
with watch=True) instead of polling every pod on a timer. The apiserver pushes a delta
the moment a pod's status changes, so cost and detection latency scale with the actual
event rate, not with cluster size x poll interval.

On a state transition that looks unhealthy, it resolves the pod's owning workload
(Deployment, StatefulSet or DaemonSet) and runs the L1 runbook with remediation enabled,
so `l1_runbook`'s remediation branches are reached from first deploy. Beyond container
failures it also catches pods stuck unscheduled (Pending > PENDING_AFTER_S) and pods stuck
Terminating (> TERMINATING_AFTER_S past their deletion deadline), and ignores pods that
are just shutting down normally.

Pods that stay stuck generate no new events; the stream's periodic reconnect
(WATCH_TIMEOUT_S) re-lists every pod, which is what re-evaluates them. An
incident whose failure signature hasn't changed since it was escalated isn't
re-diagnosed for REDIAGNOSE_AFTER_S, so a stuck pod doesn't cost a Claude call
every few minutes.

Incidents are handled concurrently (WATCHER_MAX_CONCURRENT), one at a time per
workload, and every outcome worth a human's attention is posted to
NOTIFY_WEBHOOK_URL (Slack incoming webhook, or any endpoint taking JSON).
Set WATCHER_ENABLE_REMEDIATION=false to fall back to diagnosis-only mode (no `deployment`
passed, remediation branches unreachable) if you want to observe before enforcing.

The Kubernetes client's watch stream is a blocking generator, so it runs in a background
thread; each qualifying event is handed back to the FastAPI app's asyncio event loop via
run_coroutine_threadsafe so it can reuse run_l1_runbook and pod_observer's async kubectl
calls unchanged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
import urllib.request
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone

from kubernetes import client, config, watch

import addons
import l2
import metrics
import pod_observer as obs
import recovery
import redact
import remediators as rem
import state
from l1_runbook import REMEDIATION_MODE, run_l1_runbook, run_workload_runbook
from models import FailureClass

logger = logging.getLogger("pod-observer.watcher")

COOLDOWN_S     = float(os.environ.get("WATCHER_COOLDOWN_SECONDS", "60"))
HISTORY_MAX    = int(os.environ.get("WATCHER_HISTORY_SIZE", "200"))
_env_s = lambda name, default: float(os.environ.get(name, default))
# Force a periodic reconnect (watch streams can go silently stale); each reconnect
# re-lists every pod, which is also what re-checks pods that stay stuck.
WATCH_TIMEOUT_S     = int(_env_s("WATCHER_RELIST_SECONDS", 290))
PENDING_AFTER_S     = _env_s("WATCHER_PENDING_SECONDS", 120)             # unscheduled this long -> diagnose
TERMINATING_AFTER_S = _env_s("WATCHER_TERMINATING_SECONDS", 300)         # this far past the deletion deadline -> stuck
NOT_READY_AFTER_S   = _env_s("WATCHER_NOT_READY_SECONDS", 90)            # Running but not Ready this long -> diagnose
CREATING_AFTER_S    = _env_s("WATCHER_CONTAINER_CREATING_SECONDS", 300)  # ContainerCreating this long after scheduling
SWEEP_S             = _env_s("WATCHER_SWEEP_SECONDS", 60)                # workload / Job / node sweep interval
UNCORDON_AFTER_S    = _env_s("L1_UNCORDON_SECONDS", 600)               # node Ready this long -> undo our own cordon
BAD_NODE_AFTER_S    = _env_s("L1_BAD_NODE_SECONDS", 300)               # pods failing this long count against their node
CORDON_BAD_NODES    = os.environ.get("CORDON_BAD_NODES", "true").lower() == "true"
ADDON_SWEEP_S       = _env_s("L1_ADDON_SECONDS", 300)                  # certificates / ExternalSecrets / volumes check interval
GROW_VOLUMES        = os.environ.get("GROW_VOLUMES", "false").lower() == "true"
VOLUME_FULL_PCT     = _env_s("L1_VOLUME_FULL_PERCENT", 85)
SCALE_DOWN_AFTER_S  = _env_s("L1_SCALE_DOWN_SECONDS", 3600)            # low CPU this long -> back to the count before L1 scaled up
SCALE_DOWN_LOAD     = 0.5       # "low": the original replicas would sit at half their CPU limit or less
RETRY_ADDON_EVERY_S = {"Certificate": 86400, "ExternalSecret": 21600}  # one L1 attempt per this: issuers rate-limit
ADDON_SETTLE_S      = 900       # a certificate gets this long to be issued after L1 triggered it
CONFIG_SETTLE_S     = _env_s("L1_CONFIG_SETTLE_SECONDS", 60)           # let a batch of config edits finish
RERUN_WITHIN_S      = 3600      # only retry Jobs that failed this recently, not old ones found at startup
NODE_LOST_AFTER_S   = _env_s("L1_NODE_LOST_SECONDS", 300)              # node NotReady this long -> cordon it
REDIAGNOSE_AFTER_S  = 1800  # unchanged escalated incident: don't re-diagnose sooner than this
MAX_CONCURRENT      = int(os.environ.get("WATCHER_MAX_CONCURRENT", "4"))

# Auto-remediation scope. Out-of-scope pods are still diagnosed and reported;
# L1 just won't change anything for them.
_csv = lambda v: {x.strip() for x in v.split(",") if x.strip()}
SCOPE_INCLUDE = _csv(os.environ.get("SCOPE_INCLUDE_NAMESPACES", ""))                       # empty = every namespace
SCOPE_EXCLUDE = _csv(os.environ.get("SCOPE_EXCLUDE_NAMESPACES", "kube-system,kube-public,kube-node-lease"))

NOTIFY_WEBHOOK_URL = os.environ.get("NOTIFY_WEBHOOK_URL", "")
NOTIFY_REPEAT_S    = float(os.environ.get("NOTIFY_REPEAT_MINUTES", "60")) * 60
DASHBOARD_URL      = os.environ.get("DASHBOARD_URL", "").rstrip("/")

# On by default. When enabled, the watcher resolves each unhealthy pod's owning
# workload and passes it to the L1 runbook, so OOMKilled/CrashLoop/ImagePull
# failures get actually remediated instead of only escalated. Per-incident safety
# still comes from the L1 runbook's RCA confidence gate and the hard no-delete/
# drop/destroy boundary enforced at the skill layer.
ENABLE_REMEDIATION = os.environ.get("WATCHER_ENABLE_REMEDIATION", "true").lower() == "true"

_UNHEALTHY_WAITING_REASONS = {
    "CrashLoopBackOff",
    "ImagePullBackOff",
    "ErrImagePull",
    "CreateContainerConfigError",
    "CreateContainerError",
    "RunContainerError",
    "InvalidImageName",
    "ErrImageNeverPull",
}


@dataclass
class _PodMemory:
    signature:      str
    last_triggered: float               # wall clock (time.time). Survives a restart via state.py
    resolution:     str | None = None   # outcome of the last diagnosis, once it finishes
    held:           bool = False        # escalated only because auto-remediation was off here (opt-out / pause)
    healthy_since:  float | None = None # ready without a break since then; a crash loop is briefly ready between crashes
    previous:       str | None = None   # outcome of the diagnosis before this one, if it never recovered in between


_memory: dict[str, _PodMemory] = {}
history: deque[dict] = deque(maxlen=HISTORY_MAX)
stats = {
    "events_seen":        0,
    "diagnoses_triggered": 0,
    "started_at":          None,
    "last_event_at":       None,
    "stream_ok_at":        None,     # last event, or last clean end of a relist. Proof the watch works
}
# A quiet cluster still completes a clean relist every WATCH_TIMEOUT_S, so this long
# without one means the stream is wedged or failing (API server, RBAC, network).
STALE_AFTER_S = WATCH_TIMEOUT_S * 2 + 60

_in_flight: set[str] = set()                                   # pods with a runbook running now
_workload_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
_slots = asyncio.Semaphore(MAX_CONCURRENT)
_notified: dict[str, tuple[str, float]] = {}                   # incident -> (last resolution sent, when)

STATE_RETAIN_S = 86400   # forget incident / notification dedupe for pods not seen in a day


def _dump_memory() -> dict:
    cutoff = time.time() - STATE_RETAIN_S
    return {k: [m.signature, m.last_triggered, m.resolution, m.held] for k, m in _memory.items() if m.last_triggered > cutoff}


def _load_memory(data: dict) -> None:
    _memory.update({k: _PodMemory(*v) for k, v in data.items()})    # 3-field entries from older versions load as held=False


def _dump_notified() -> dict:
    cutoff = time.time() - STATE_RETAIN_S
    return {k: list(v) for k, v in _notified.items() if v[1] > cutoff}


# Maintenance window: a cluster-wide pause of automatic fixes (diagnosis continues).
_pause: dict = {"until": 0.0, "reason": ""}


def set_pause(minutes: float, reason: str = "") -> dict:
    _pause.update(until=time.time() + minutes * 60, reason=reason)
    return pause_status()


def clear_pause() -> dict:
    _pause.update(until=0.0, reason="")
    return pause_status()


def pause_status() -> dict:
    active = _pause["until"] > time.time()
    return {"active": active, "until": _pause["until"] if active else None, "reason": _pause["reason"] if active else ""}


state.register("pause", dump=lambda: dict(_pause), load=lambda d: _pause.update(d))


def _load_history(items: list[dict]) -> None:
    # Versions before this one saved the log lines a summary quotes as they were.
    history.extend({**h, "summary": redact.redact(h["summary"])} if h.get("summary") else h for h in items[:HISTORY_MAX])


state.register("history", dump=lambda: list(history), load=_load_history,
               trim=state.trim_oldest(history))
state.register("incidents", dump=_dump_memory, load=_load_memory)
state.register("notified", dump=_dump_notified, load=lambda d: _notified.update({k: tuple(v) for k, v in d.items()}))

_stop_event = threading.Event()
_thread: threading.Thread | None = None


def _failure_bucket(cs) -> str:
    """
    One label per KIND of failure. Kubernetes flips between equivalent states
    (ErrImagePull ↔ ImagePullBackOff, CrashLoopBackOff ↔ Error ↔ briefly running)
    and bumps restart counts on every crash; none of that is a new incident.
    """
    waiting = cs.state.waiting.reason if cs.state and cs.state.waiting else ""
    terminated = cs.state.terminated.reason if cs.state and cs.state.terminated else ""
    last = getattr(cs, "last_state", None)
    previous = last.terminated.reason if last and last.terminated and not cs.ready else ""
    if "OOMKilled" in (terminated, previous):
        return "OOM"
    reason = waiting or terminated or previous
    if reason in ("ErrImagePull", "ImagePullBackOff"):
        return "ImagePull"
    if reason in ("CrashLoopBackOff", "Error"):
        return "Crash"
    return reason


def _signature(pod) -> str:
    """Fingerprint of the failure worth re-diagnosing when it changes."""
    status = pod.status
    parts = [status.phase or "", "deleting" if pod.metadata.deletion_timestamp else ""]
    for cs in (status.init_container_statuses or []) + (status.container_statuses or []):
        parts.append(f"{cs.name}:{_failure_bucket(cs)}:{cs.ready}")
    return "|".join(parts)


def _not_ready_seconds(status, now: datetime) -> float:
    ready = next((c for c in status.conditions or [] if c.type == "Ready"), None)
    since = ready.last_transition_time if ready else None
    return (now - since).total_seconds() if since else float("inf")


def _is_unhealthy(pod, now: datetime | None = None) -> bool:
    now = now or datetime.now(timezone.utc)
    status = pod.status
    deleting = pod.metadata.deletion_timestamp
    if deleting:
        # deletionTimestamp is the deadline (request time + grace period); only
        # well past it is the pod stuck. A normal shutdown is never "unhealthy".
        return (now - deleting).total_seconds() > TERMINATING_AFTER_S
    if status.phase == "Pending" and not status.container_statuses:
        sched = next((c for c in status.conditions or [] if c.type == "PodScheduled"), None)
        since = sched.last_transition_time if sched and sched.status == "False" else None
        return bool(since) and (now - since).total_seconds() > PENDING_AFTER_S
    if status.phase == "Failed":
        # A Job leaves one Failed pod per retry; the sweep reports the Job itself, once.
        # shortcut: a Job whose ttlSecondsAfterFinished is under SWEEP_S can vanish unreported; watch Jobs if that matters.
        return not any(o.kind == "Job" for o in getattr(pod.metadata, "owner_references", None) or [])
    # A crash-looping init container leaves the main containers in PodInitializing,
    # so look at init containers too.
    for cs in (status.init_container_statuses or []):
        if cs.state and cs.state.waiting and cs.state.waiting.reason in _UNHEALTHY_WAITING_REASONS:
            return True
    for cs in (status.container_statuses or []):
        if cs.state and cs.state.waiting and cs.state.waiting.reason in _UNHEALTHY_WAITING_REASONS:
            return True
        if cs.state and cs.state.terminated and cs.state.terminated.reason == "OOMKilled":
            return True
        if cs.state and cs.state.waiting and cs.state.waiting.reason == "ContainerCreating":
            sched = next((c for c in status.conditions or [] if c.type == "PodScheduled" and c.status == "True"), None)
            if sched and sched.last_transition_time and (now - sched.last_transition_time).total_seconds() > CREATING_AFTER_S:
                return True
        if status.phase == "Running" and not cs.ready and _not_ready_seconds(status, now) > NOT_READY_AFTER_S:
            return True
    return False


def namespace_scope(namespace: str) -> str | None:
    """Why nothing (L1 or dashboard) may change this namespace, or None if it's in scope."""
    if namespace in SCOPE_EXCLUDE:
        return f"namespace {namespace} is excluded (scope.excludeNamespaces)"
    if SCOPE_INCLUDE and namespace not in SCOPE_INCLUDE:
        return f"namespace {namespace} isn't in scope.includeNamespaces"
    return None


async def scope_reason(namespace: str, kind: str, name: str, pod_meta: dict | None = None) -> str | None:
    """
    Why auto-remediation is OFF here, or None if L1 may fix it: excluded / not
    included namespace, a cluster-wide pause, or an opt-out label / pause-until
    annotation on the pod, its workload or its namespace.
    """
    if reason := namespace_scope(namespace):
        return reason
    paused = pause_status()
    if paused["active"]:
        until = datetime.fromtimestamp(paused["until"], timezone.utc).strftime("%H:%M UTC")
        why = f" ({paused['reason']})" if paused["reason"] else ""
        return f"auto-remediation is paused cluster-wide until {until}{why}"
    try:
        workload_meta, ns_meta = await asyncio.gather(obs.get_metadata(kind, name, namespace),
                                                      obs.get_metadata("namespace", namespace))
    except obs.Unreadable as e:
        return f"{e} (it may have an opt-out)"
    for what, meta in (("the pod", pod_meta or {}), (f"{kind.lower()}/{name}", workload_meta), (f"namespace {namespace}", ns_meta)):
        if obs.opted_out(meta):
            return f'{what} is labelled {obs.OPT_OUT_KEY}="false"'
        if obs.paused_until(meta):
            return f"{what} is in a maintenance window ({obs.PAUSE_KEY}={obs.paused_until(meta)})"
    return None


async def remediation_scope(pod, workload: tuple[str, str]) -> str | None:
    """scope_reason() for a pod from the watch stream."""
    return await scope_reason(pod.metadata.namespace, *workload,
                              pod_meta={"labels": pod.metadata.labels, "annotations": pod.metadata.annotations})


@asynccontextmanager
async def workload_turn(namespace: str, name: str, kind: str = ""):
    """One runbook per workload at a time. If L1 changed it, dashboard fixes are refused until the runbook ends."""
    async with _workload_locks[f"{namespace}/{kind}/{name}" if kind else f"{namespace}/{name}"]:
        try:
            yield
        finally:
            if rem.changing.get(f"{namespace}/{name}") == "L1":
                del rem.changing[f"{namespace}/{name}"]


def _should_rediagnose(mem: _PodMemory | None, sig: str, now: float) -> bool:
    """False while an identical failure is already being handled or was handled recently."""
    if not mem or mem.signature != sig:
        return True
    age = now - mem.last_triggered
    if mem.resolution in ("escalated", "needs_human", "proposed"):
        return age >= REDIAGNOSE_AFTER_S        # humans already know; don't re-page / re-bill
    return age >= COOLDOWN_S


async def _pod_scope(pod) -> str | None:
    workload = await obs.resolve_owning_workload(pod.metadata.name, pod.metadata.namespace)
    return await remediation_scope(pod, workload) if workload else None


async def _handle_pod_event(pod, deleted: bool = False) -> None:
    name      = pod.metadata.name
    namespace = pod.metadata.namespace
    key       = f"{namespace}/{name}"

    if deleted and key in _in_flight:
        return                  # L1's own restart. A StatefulSet pod comes back under this name: keep its dedupe
    if deleted:
        _memory.pop(key, None)
        return
    unhealthy, now, mem = _is_unhealthy(pod), time.time(), _memory.get(key)
    if mem and mem.healthy_since and now - mem.healthy_since >= l2.RECOVERED_AFTER_S:
        del _memory[key]        # it had recovered: a relapse is a new incident
        mem = None
    if mem:
        ready = not unhealthy and (pod.status.phase == "Succeeded" or bool(pod.status.container_statuses)
                                   and all(cs.ready for cs in pod.status.container_statuses))
        mem.healthy_since = (mem.healthy_since or now) if ready else None
    if not unhealthy:
        return

    sig = _signature(pod)
    # Held back only by an opt-out / pause? Come back as soon as it's lifted, not after REDIAGNOSE_AFTER_S.
    lifted = bool(mem and mem.held) and await _pod_scope(pod) is None
    if key in _in_flight or not (lifted or _should_rediagnose(mem, sig, now)):
        return

    _remember(key, sig, now)
    stats["diagnoses_triggered"] += 1
    _in_flight.add(key)
    try:
        workload = await obs.resolve_owning_workload(name, namespace) if ENABLE_REMEDIATION else None
        # One runbook per workload at a time: two pods of one Deployment must not
        # both trigger a rollback or a memory patch. The lock comes first: pods queuing
        # behind their own workload mustn't use up the slots other workloads need.
        async with workload_turn(namespace, workload[1], workload[0]) if workload else workload_turn(namespace, name):
            async with _slots:
                if _stop_event.is_set():
                    return                  # shutting down: don't start anything new
                # Read after the wait: a pause or opt-out set meanwhile must count.
                scope_reason = await remediation_scope(pod, workload) if workload else None
                logger.info("watcher: diagnosing %s (remediation=%s)", key, "/".join(workload) if workload else "off")
                result = await run_l1_runbook(
                    pod=name, namespace=namespace,
                    deployment=workload[1] if workload else None,
                    kind=workload[0] if workload else "Deployment",
                    scope_reason=scope_reason,
                )
    except Exception:
        logger.exception("watcher: diagnosis failed for %s", key)
        return
    finally:
        _in_flight.discard(key)

    repeat = _finish(key, result.resolution.value, held=scope_reason is not None)
    if result.failure_class == FailureClass.HEALTHY.value:
        _memory.pop(key, None)              # caught between two crashes, or recovered: its next failure is news, not a repeat
    if result.failure_class == FailureClass.POD_GONE.value:
        return                              # deleted while it queued: not an incident
    # The history needs the owner to tell a fix from a deleted pod, also when L1 may not act on it.
    owner = workload if ENABLE_REMEDIATION or result.resolution.value == "resolved" else await obs.resolve_owning_workload(name, namespace)
    await _record(name, namespace, "Pod", result.resolution.value, result.severity.value, result.failure_class,
                  result.summary, result.remediations, result.proposed_fix,
                  incident=f"{namespace}/{workload[1] if workload else name}/{result.failure_class}", repeat=repeat,
                  workload=owner)


async def _record(name: str, namespace: str, kind: str, resolution: str, severity: str, failure_class: str,
                  summary: str, remediations: list, proposed_fix: dict | None, incident: str, repeat: bool = False,
                  workload: tuple[str, str] | None = None, gone: bool = False) -> None:
    """
    Add an incident to the history, log it, and notify if it's news. repeat: a re-check of an
    incident that never recovered. It replaces its own row and keeps the time it started.
    workload: what owns the pod. gone: "resolved" only because the object no longer exists.
    """
    summary = redact.redact(summary)        # it quotes log lines, and it's saved to a ConfigMap and logged
    entry = {
        "pod":           name,
        "namespace":     namespace,
        "kind":          kind,
        "detected_at":   time.time(),
        "resolution":    resolution,
        "severity":      severity,
        "failure_class": failure_class,
        "summary":       summary,
        "proposed_fix":  proposed_fix,
        "incident":      incident,
    }
    if kind == "Pod":
        entry["workload"] = {"kind": workload[0], "name": workload[1]} if workload else None
    metrics.inc("pod_observer_incidents_total", resolution=resolution, failure_class=failure_class, kind=kind)
    same = ("pod", "namespace", "kind", "resolution", "failure_class")
    old = next((h for h in history if all(h.get(k) == entry[k] for k in same) and not h.get("recovery")), None) if repeat else None
    if old:
        entry["detected_at"] = old["detected_at"]
        history.remove(old)
    if resolution == "resolved" and kind in ("Certificate", "ExternalSecret", "PersistentVolumeClaim", "Job"):
        for h in history:           # the sweep can't judge these; this is their all-clear. The rest: recovery.update()
            if recovery.unsettled(h) and (h.get("kind"), h["namespace"], h["pod"]) == (kind, namespace, name):
                recovery.settle(h, "gone" if gone else "recovered", entry["detected_at"], summary)
    history.appendleft(entry)
    if resolution != "resolved":
        logger.warning("watcher: %s/%s -> %s [%s] %s", namespace, name, resolution, severity, summary)
    if _should_notify(incident, resolution, bool(remediations), time.time()):
        await _notify(entry, remediations)


# ---------------------------------------------------------------------------
# Sweep: what the pod watch can't see (no pod, or not a pod at all)
# ---------------------------------------------------------------------------

def _remember(key: str, sig: str, now: float) -> None:
    """Start a diagnosis. Anything still remembered here hasn't recovered, so the same outcome again is a repeat."""
    old = _memory.get(key)
    _memory[key] = _PodMemory(signature=sig, last_triggered=now, previous=old.resolution if old else None)


def _finish(key: str, resolution: str, held: bool = False) -> bool:
    """Store the outcome; True if it repeats the last one. A second successful fix is news, not a repeat."""
    mem = _memory.get(key)
    if not mem:
        return False
    mem.resolution, mem.held = resolution, held
    return resolution != "resolved" and mem.previous == resolution


def _claim(key: str, sig: str, lifted: bool = False) -> bool:
    """Dedupe a sweep finding like a pod incident; True if it should be handled now."""
    now = time.time()
    if _stop_event.is_set() or key in _in_flight or not (lifted or _should_rediagnose(_memory.get(key), sig, now)):
        return False
    _remember(key, sig, now)
    stats["diagnoses_triggered"] += 1
    return True


_workload_tasks: set[asyncio.Task] = set()     # keeps a reference, or a running task could be garbage-collected


async def _handle_workload(key: str, kind: str, name: str, ns: str, problem: str) -> None:
    try:
        async with workload_turn(ns, name, kind), _slots:
            if _stop_event.is_set():
                return                  # shutting down: don't start anything new
            reason = await scope_reason(ns, kind, name)
            result = await run_workload_runbook(kind, name, ns, problem, remediate=ENABLE_REMEDIATION,
                                                scope_reason=reason)
        repeat = _finish(key, result.resolution.value, held=reason is not None)
        await _record(name, ns, kind, result.resolution.value, result.severity.value, result.failure_class,
                      result.summary, result.remediations, result.proposed_fix, incident=key, repeat=repeat)
    except Exception:
        logger.exception("watcher: workload runbook failed for %s", key)
    finally:
        _in_flight.discard(key)


async def _sweep_action(action: str, budget_key: str, run) -> tuple[str, str, list]:
    """One automatic fix from the sweep, under the same budget, shadow mode and audit log as the runbook: (resolution, note, results)."""
    if blocked := rem.budget_check(budget_key):
        return "escalated", f" Not fixed automatically: {blocked}.", []
    rem.budget_record(budget_key)
    shadow = REMEDIATION_MODE != "enforce"
    result = await run(shadow)
    rem.audit(action, result, actor="L1 (automatic)")
    return "proposed" if shadow else "resolved" if result.success else "escalated", f" {result.message}", [result]


async def _rerun_job(j: dict) -> tuple[str, str, list]:
    """
    Retry a failed Job once if it, or its CronJob, carries pod-observer.io/allow: rerun-job.
    While the retry runs the incident is "waiting", and each sweep comes back here for the outcome.
    """
    ns, name = j["namespace"], j["name"]
    if j.get("rerun_of") or not ENABLE_REMEDIATION:
        return "escalated", "", []
    cron: dict = {}
    if j["cronjob"]:
        _, cron, _ = await obs._kubectl_json("get", "cronjob", j["cronjob"], "-n", ns)
    if not (j.get("may_rerun") or obs.allows(cron.get("metadata", {}), "rerun-job")):
        return "escalated", "", []
    retry = rem.rerun_name(name, j["uid"])
    rc, job, err = await obs._kubectl_json("get", "job", retry, "-n", ns)
    if rc == 0:
        done = {c["type"] for c in job.get("status", {}).get("conditions") or [] if c.get("status") == "True"}
        age = time.time() - _epoch(job["metadata"]["creationTimestamp"])
        return (("resolved", f" Its rerun {retry} succeeded.", []) if "Complete" in done
                else ("escalated", f" Its rerun {retry} failed too.", []) if "Failed" in done
                else ("waiting", f" Rerunning it as {retry}.", []) if age < RERUN_WITHIN_S
                else ("escalated", f" Its rerun {retry} is still running after {age / 60:.0f} min.", []))
    if "NotFound" not in err:
        return "escalated", f" Couldn't check for a rerun: {err[:200]}", []
    if time.time() - _epoch(j["failed_at"]) > RERUN_WITHIN_S:
        return "escalated", " Not rerun: it failed too long ago.", []
    status = cron.get("status", {})
    if status.get("active") or _epoch(status.get("lastSuccessfulTime")) > _epoch(j["failed_at"]):
        return "escalated", " Not rerun: a newer run has started or finished.", []
    if reason := await scope_reason(ns, "Job", name):
        return "escalated", f" Not rerun: {reason}.", []
    resolution, note, done = await _sweep_action("rerun_job", f"{ns}/job/{j['cronjob'] or name}",
                                                 lambda dry: rem.rerun_job(name, ns, dry_run=dry))
    return "waiting" if resolution == "resolved" else resolution, note, done     # created, not finished


def _epoch(iso: str | None) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() if iso else 0.0


async def _undo_cordon(n: dict) -> None:
    """A node Pod Observer cordoned while it was NotReady: schedulable again once it has stayed Ready."""
    name = n["name"]
    if not n["unschedulable"]:
        await rem.forget_cordon(name)
        return
    if not ENABLE_REMEDIATION or pause_status()["active"] or time.time() - _epoch(n["ready_since"]) < UNCORDON_AFTER_S:
        return
    try:
        meta = await obs.get_metadata("node", name)
    except obs.Unreadable:
        return
    key = f"uncordon:{name}"
    if obs.opted_out(meta) or obs.paused_until(meta) or not _claim(key, str(n["ready_since"])):
        return
    resolution, note, done = await _sweep_action("uncordon_node", f"node/{name}", lambda dry: rem.uncordon_node(name, dry_run=dry))
    await _record(name, "", "Node", resolution, "P3", "NodeNotReady",
                  f"Node {name} is back: Ready for {(time.time() - _epoch(n['ready_since'])) / 60:.0f} min.{note}", done, None,
                  incident=key, repeat=_finish(key, resolution))


async def _may_cordon(n: dict, nodes: list[dict]) -> bool:
    """L1 cordons a lost node by itself only if it's the only one: several at once is more likely a network problem."""
    lost = [x for x in nodes if not x["ready"] and (not x["unschedulable"] or x.get("cordoned_by_us"))]
    if not (ENABLE_REMEDIATION and CORDON_BAD_NODES and REMEDIATION_MODE == "enforce") or len(lost) > 1 or pause_status()["active"]:
        return False
    try:
        meta = await obs.get_metadata("node", n["name"])
    except obs.Unreadable:
        return False
    return not (obs.opted_out(meta) or obs.paused_until(meta))


async def _check_addons() -> None:
    """
    Certificates and ExternalSecrets that stay broken: one new attempt, before a pod needs them.
    Reports only what L1 tried; everything else is on the Add-ons tab (and the hub alerts on it).
    """
    if not ENABLE_REMEDIATION:
        return
    for kind, items in (await addons.failing()).items():
        action, fc, run = (("renew_certificate", FailureClass.CERTIFICATE, rem.renew_certificate) if kind == "Certificate"
                           else ("sync_external_secret", FailureClass.EXTERNAL_SECRET, rem.sync_external_secret))
        prefix = f"tried:{kind}/"

        async def report(ns: str, name: str, resolution: str, text: str, done: list, gone: bool = False) -> None:
            key = f"{prefix}{ns}/{name}"
            await _record(name, ns, kind, resolution, "P3" if resolution != "escalated" else "P2", fc.value,
                          f"{kind} {name}: {text}", done, None, incident=key,
                          repeat=_finish(key, resolution), gone=gone)

        for key in [k for k in _memory if k.startswith(prefix)]:          # what became of earlier attempts
            ns, name = key.removeprefix(prefix).split("/", 1)
            mem, state = _memory[key], items.get((ns, name))
            if state is None and mem.resolution != "resolved":
                await report(ns, name, "resolved", "healthy again." if (ns, name) in items else "it no longer exists.", [],
                             gone=(ns, name) not in items)
            elif state and mem.resolution == "waiting" and time.time() - mem.last_triggered > ADDON_SETTLE_S:
                await report(ns, name, "escalated", f"still failing after L1 triggered a new attempt. {state['why']}", [])
        for (ns, name), state in items.items():
            key = f"{prefix}{ns}/{name}"
            mem = _memory.get(key)
            if not state or not state["retry"] or mem and time.time() - mem.last_triggered < RETRY_ADDON_EVERY_S[kind]:
                continue
            resource = "certificates.cert-manager.io" if kind == "Certificate" else "externalsecrets.external-secrets.io"
            if await scope_reason(ns, resource, name):
                continue
            _remember(key, state["why"], time.time())
            resolution, note, done = await _sweep_action(action, f"{ns}/{kind.lower()}/{name}", lambda dry: run(name, ns, dry_run=dry))
            if resolution == "resolved" and kind == "Certificate":
                resolution = "waiting"              # triggered; issuing takes a while
            await report(ns, name, resolution, f"{state['why']}.{note}", done)


async def _owner_of(p: dict) -> tuple[str, str] | None:
    return await obs.resolve_owning_workload(p["metadata"]["name"], p["metadata"]["namespace"])


async def _check_bad_node(nodes: list[dict]) -> None:
    """
    One Ready node on which pods of several workloads fail while they run elsewhere: cordon it and move
    those pods. One node at a time, and never the last one that can take them.
    """
    for n in nodes:
        if n.get("suspect") and not n["unschedulable"]:
            await rem.forget_cordon(n["name"])
    if not (ENABLE_REMEDIATION and CORDON_BAD_NODES) or any(n.get("suspect") and n["unschedulable"] for n in nodes):
        return
    # Reading every pod is expensive on a big cluster: only when enough of them are known to be failing.
    sick = sum(1 for k, m in _memory.items() if ":" not in k and m.healthy_since is None)
    if len(nodes) < 2 or sick < obs.BAD_NODE_WORKLOADS:
        return
    rc, data, _ = await obs._kubectl_json("get", "pods", "-A")
    found = obs.find_bad_node(data.get("items", []), nodes, time.time(), BAD_NODE_AFTER_S) if rc == 0 else None
    if not found:
        return
    name, pods = found
    spare = [n for n in nodes if n["name"] != name and n["ready"] and not n["unschedulable"] and not n["pressures"]
             and not any(t.endswith((":NoSchedule", ":NoExecute")) for t in n["taints"])]
    if not spare or pause_status()["active"]:
        return
    try:
        meta = await obs.get_metadata("node", name)
    except obs.Unreadable:
        return
    key = f"suspect:{name}"
    if obs.opted_out(meta) or obs.paused_until(meta) or not _claim(key, name):
        return
    owners = {p["metadata"]["name"]: await _owner_of(p) for p in pods}
    what = ", ".join(sorted({f"{p['metadata']['namespace']}/{o[1]}" for p in pods if (o := owners[p["metadata"]["name"]])}))
    resolution, note, done = await _sweep_action("cordon_node", f"node/{name}", lambda dry: rem.cordon_node(name, dry_run=dry, suspect=True))
    moved = 0
    for p in pods if resolution == "resolved" else []:
        ns, pod, owner = p["metadata"]["namespace"], p["metadata"]["name"], owners[p["metadata"]["name"]]
        # A StatefulSet's volume may live on this node, and a DaemonSet's pod would come straight back to it.
        if not owner or owner[0] != "Deployment":
            continue
        async with workload_turn(ns, owner[1], owner[0]):
            if rem.changing.get(f"{ns}/{owner[1]}") or await scope_reason(ns, *owner, pod_meta=p["metadata"]):
                continue
            _, _, results = await _sweep_action("restart_pod", f"{ns}/{owner[1]}",
                                                lambda dry: rem.restart_pod(pod, ns, dry_run=dry, require_not_ready=True))
            done += results
            moved += sum(x.success for x in results)
    # Moving the pods helps the apps; the node itself still needs someone.
    resolution = "escalated" if resolution == "resolved" else resolution
    await _record(name, "", "Node", resolution, "P2", FailureClass.NODE_SUSPECT.value,
                  f"Node {name} says it's Ready, but pods of {what} keep failing there and run on other nodes.{note}"
                  + (f" Moved {moved} failing pod(s). Check the node, then uncordon it: kubectl uncordon {name}." if resolution == "escalated" else ""),
                  done, None, incident=key, repeat=_finish(key, resolution))


async def _check_volumes(workloads: list[dict]) -> None:
    """Volumes of workloads that set a max-volume-size: grown before they're full, not after the app has crashed."""
    opted = [w for w in workloads if w.get("max_volume_size")]
    found = await asyncio.gather(*(obs.mounted_claims(w["kind"], w["name"], w["namespace"]) for w in opted))
    usage = await obs.volume_usage(set().union(*(f[1] for f in found if f)))
    mounted = {(w["namespace"], claim): w for w, f in zip(opted, found) if f for claim in f[0]}

    async def report(ns: str, claim: str, resolution: str, text: str, done: list, gone: bool = False) -> None:
        key = f"volume:{ns}/{claim}"
        await _record(claim, ns, "PersistentVolumeClaim", resolution, "P2" if resolution == "escalated" else "P3",
                      FailureClass.VOLUME_FILLING.value, f"Volume {claim} {text}", done, None, incident=key,
                      repeat=_finish(key, resolution), gone=gone)

    for key in [k for k in _memory if k.startswith("volume:")]:
        ns, claim = key.removeprefix("volume:").split("/", 1)
        gone = (ns, claim) not in mounted and None not in found         # None: something couldn't be read, so it may still be there
        if _memory[key].resolution != "resolved" and (gone or usage.get((ns, claim), 100) < VOLUME_FULL_PCT):
            await report(ns, claim, "resolved", "is no longer in use." if gone else f"has room again ({usage[ns, claim]:.0f}% full).", [], gone=gone)
    for (ns, claim), w in mounted.items():
        pct = usage.get((ns, claim), 0)
        if pct < VOLUME_FULL_PCT or await scope_reason(ns, w["kind"], w["name"]) or not _claim(f"volume:{ns}/{claim}", "full"):
            continue
        resolution, note, done = await _sweep_action("grow_volume", f"{ns}/{w['name']}",
                                                     lambda dry: rem.grow_volume(claim, ns, w["max_volume_size"], dry_run=dry))
        await report(ns, claim, resolution, f"of {w['kind']}/{w['name']} is {pct:.0f}% full.{note}", done)


_cpu_low_since: dict[str, float] = {}


async def _check_scaled_up(w: dict) -> None:
    """A Deployment L1 scaled up: back to its old replica count once the load has stayed low."""
    name, ns, mark = w["name"], w["namespace"], rem.scaled_up(w["scaled_up"])
    key = f"scaled:{ns}/{name}"
    if not mark or w["desired"] != mark["to"] or mark["from"] >= mark["to"]:
        _cpu_low_since.pop(key, None)
        await rem.forget_scale_up(name, ns)         # someone has set the replicas since: theirs now
        return
    demand = await obs.cpu_demand(name, ns) if w["health"] == "ok" and not w.get("gitops") else None
    if demand is None or demand > mark["from"] * SCALE_DOWN_LOAD:
        _cpu_low_since.pop(key, None)
        return
    if time.time() - _cpu_low_since.setdefault(key, time.time()) < SCALE_DOWN_AFTER_S:
        return
    if await obs.has_hpa("Deployment", name, ns) is not False or await scope_reason(ns, "Deployment", name):
        return
    async with workload_turn(ns, name, "Deployment"):
        if rem.changing.get(f"{ns}/{name}") or not _claim(key, str(mark["at"])):
            return
        # Waiting for our turn can take minutes: someone may have scaled it meanwhile.
        if (await obs.get_deployment_conditions(name, ns)).replicas_desired != mark["to"]:
            return
        rem.changing[f"{ns}/{name}"] = "L1"
        resolution, note, done = await _sweep_action("scale_replicas", f"{ns}/{name}",
                                                     lambda dry: rem.scale_replicas(name, ns, replicas=mark["from"], dry_run=dry))
        if resolution == "resolved":
            _cpu_low_since.pop(key, None)
            await rem.forget_scale_up(name, ns)
    await _record(name, ns, "Deployment", resolution, "P3", FailureClass.LOAD_PASSED.value,
                  f"CPU has been low for {SCALE_DOWN_AFTER_S / 60:.0f} min since L1 scaled {name} from {mark['from']} to {mark['to']} replicas.{note}",
                  done, None, incident=key, repeat=_finish(key, resolution))


async def _check_config_change(w: dict) -> None:
    """An opted-in workload whose pods are older than the ConfigMap / Secret they use: restart it, once per change."""
    kind, name, ns = w["kind"], w["name"], w["namespace"]
    rc, obj, _ = await obs._kubectl_json("get", kind.lower(), name, "-n", ns)
    if rc != 0:
        return
    spec = obj["spec"]
    changed = await obs.config_changed_at(spec["template"]["spec"], ns)
    started = await obs.oldest_pod_start((spec.get("selector") or {}).get("matchLabels") or {}, ns) if changed else None
    newer = sorted(ref for ref, at in changed.items() if started and at > started)
    if not newer or time.time() - max(changed.values()) < CONFIG_SETTLE_S:
        return
    key, sig = f"config:{ns}/{kind}/{name}", str(max(changed[ref] for ref in newer))
    mem = _memory.get(key)
    if mem and mem.signature == sig:
        return                          # tried for this very change: restarting again won't do more
    what = f"{', '.join(newer)} changed after {kind}/{name}'s pods started"
    async with workload_turn(ns, name, kind):
        if rem.changing.get(f"{ns}/{name}") or await scope_reason(ns, kind, name):
            return                      # looked at again next sweep
        _remember(key, sig, time.time())
        if w.get("gitops"):
            resolution, note, done = "escalated", f" Not restarted: it's managed by {w['gitops']}, so restart it from there.", []
        else:
            rem.changing[f"{ns}/{name}"] = "L1"
            resolution, note, done = await _sweep_action("rollout_restart", f"{ns}/{name}",
                                                         lambda dry: rem.force_image_repull(name, ns, dry_run=dry, kind=kind.lower()))
            if resolution == "resolved":
                healthy, msg = await rem.verify_workload_healthy(kind, name, ns, timeout_s=300)
                resolution, note = ("resolved", f" Restarted it. {msg}") if healthy else (
                    "escalated", f" Restarted it, but it isn't healthy with the new config. {msg} Check the change.")
    await _record(name, ns, kind, resolution, "P3" if resolution != "escalated" else "P2", FailureClass.CONFIG_CHANGED.value,
                  f"{what}.{note}", done, None, incident=key, repeat=_finish(key, resolution))


_running_checks: dict[str, asyncio.Task] = {}
_addons_checked = 0.0


def _in_background(name: str, check) -> None:
    """These wait on storage, issuers or rollouts, and the sweep can't. One of each at a time."""
    if _stop_event.is_set() or name in _running_checks:
        return

    async def run() -> None:
        try:
            await check()
        except Exception:
            logger.exception("watcher: %s failed", name)
        finally:
            del _running_checks[name]
    _running_checks[name] = asyncio.create_task(run())


def _start_background_checks(workloads: list[dict], nodes: list[dict]) -> None:
    global _addons_checked
    if time.time() - _addons_checked >= ADDON_SWEEP_S:
        _addons_checked = time.time()
        _in_background("add-on check", _check_addons)
        if ENABLE_REMEDIATION and GROW_VOLUMES:
            _in_background("volume check", lambda: _check_volumes(workloads))
    _in_background("node check", lambda: _check_bad_node(nodes))
    for w in workloads if ENABLE_REMEDIATION else []:
        if w.get("scaled_up") and w["kind"] == "Deployment":
            _in_background(f"scale check of {w['namespace']}/{w['name']}", lambda w=w: _check_scaled_up(w))
        # Only a healthy workload: mid-rollout, or already failing, a restart would only add to it.
        if w.get("restart_on_config_change") and w["health"] == "ok":
            _in_background(f"config check of {w['kind']} {w['namespace']}/{w['name']}", lambda w=w: _check_config_change(w))


async def _sweep_once() -> None:
    workloads, jobs, nodes = await asyncio.gather(obs.get_cluster_workloads(), obs.get_failed_jobs(), obs.get_cluster_nodes())

    # 1. Workloads whose pods can't even be created, or whose rollout is stuck.
    for w in workloads.get("items", []):
        problem = w.get("replica_failure") or (w.get("message") if w.get("stuck") else None)
        if not problem:
            continue
        kind, name, ns = w["kind"], w["name"], w["namespace"]
        key = f"workload:{ns}/{kind}/{name}"
        mem = _memory.get(key)
        lifted = bool(mem and mem.held) and await scope_reason(ns, kind, name) is None
        if not _claim(key, problem, lifted):
            continue
        _in_flight.add(key)
        # Its own task: a rollback takes minutes, and the rest of the sweep (Jobs, nodes, self-check) can't wait for it.
        task = asyncio.create_task(_handle_workload(key, kind, name, ns, problem))
        _workload_tasks.add(task)
        task.add_done_callback(_workload_tasks.discard)

    # Recovered workloads and nodes are forgotten, so a relapse is diagnosed right away (like pods).
    if not workloads.get("error"):
        failing = {f"workload:{w['namespace']}/{w['kind']}/{w['name']}" for w in workloads.get("items", [])
                   if w.get("replica_failure") or w.get("stuck")}
        for k in [k for k in _memory if k.startswith("workload:") and k not in failing and k not in _in_flight]:
            del _memory[k]
    for n in nodes.get("items", []):
        if n["ready"]:
            _memory.pop(f"node:{n['name']}", None)

    # 1b. Tickets whose workload has stayed healthy close themselves, however it got fixed.
    health = {(w["namespace"], w["kind"], w["name"]): w.get("health") for w in workloads.get("items", [])}
    healthy = {}
    for t in [] if workloads.get("error") else list(l2.tickets.values()):   # a copy: runbooks add tickets while we await. kubectl failed: no data, so nothing looks fixed
        if t["status"] == "resolved":
            continue
        if t["kind"] == "Pod":   # bare pod: gone, or running and ready
            s = await obs.get_pod_status(t["workload"], t["namespace"])
            if s.phase.value != "Unknown" or obs.pod_gone(s):      # else kubectl failed: no data either way
                healthy[t["id"]] = obs.pod_gone(s) or (s.phase.value == "Running" and s.ready)
        else:                    # a workload that's gone has nothing left to fix
            healthy[t["id"]] = health.get((t["namespace"], t["kind"], t["workload"]), "ok") == "ok"
    for tid in l2.close_recovered(healthy):
        logger.info("watcher: L2 ticket %s closed. Healthy for %ss", tid, l2.RECOVERED_AFTER_S)

    # 1c. Past incidents that are over: say so beside their outcome.
    try:
        for rows in await recovery.update(list(history), workloads, nodes):
            await _announce_recovery(rows)
    except Exception:               # only bookkeeping: the rest of the sweep fixes things
        logger.exception("watcher: could not update the incident history")

    _start_background_checks(workloads.get("items", []), nodes.get("items", []))

    # 2. Failed Jobs. Diagnose only, unless its owner said a rerun is safe.
    present = {(j["namespace"], j["name"]) for j in jobs}
    for j in jobs:
        if (j["namespace"], j.get("rerun_of")) in present:
            continue                # our retry failed too: reported on the original
        key = f"job:{j['namespace']}/{j['name']}"
        mem = _memory.get(key)
        if mem and mem.signature == str(j["failed_at"]) and mem.resolution == "resolved":
            continue                # its rerun succeeded; the failed one stays listed until it's deleted
        if _claim(key, str(j["failed_at"])):
            owner = f" (CronJob {j['cronjob']})" if j["cronjob"] else ""
            resolution, note, done = await _rerun_job(j)
            await _record(j["name"], j["namespace"], "Job", resolution, "P3", "JobFailed",
                          f"Job {j['name']}{owner} failed: {j['reason']}. {j['message']}{note}", done, None, incident=key,
                          repeat=_finish(key, resolution))

    # 3. Nodes lost for a while and still schedulable -> cordon, or propose it when L1 may not decide alone.
    for n in nodes.get("items", []):
        if n["ready"] and n.get("cordoned_by_us"):
            await _undo_cordon(n)
        if n["ready"] or n["unschedulable"]:
            continue
        node = await obs.get_node_state(n["name"])
        if node["ready"] is not False or node["not_ready_s"] < NODE_LOST_AFTER_S:
            continue
        key = f"node:{n['name']}"
        if _claim(key, "notready"):
            lost = f"Node {n['name']} has been NotReady for {node['not_ready_s'] / 60:.0f} min ({node['reason']})."
            note, done = "", []
            if await _may_cordon(n, nodes["items"]):
                resolution, note, done = await _sweep_action("cordon_node", f"node/{n['name']}", lambda dry: rem.cordon_node(n["name"], dry_run=dry))
                if resolution == "resolved":
                    await _record(n["name"], "", "Node", "escalated", "P1", "NodeNotReady",
                                  f"{lost} L1 cordoned it, so nothing new is scheduled there, and uncordons it once it has been "
                                  f"Ready for {UNCORDON_AFTER_S / 60:.0f} min. If it doesn't come back, repair or replace it.",
                                  done, None, incident=key, repeat=_finish(key, "escalated"))
                    continue
            repeat = _finish(key, "needs_human")
            fix = {"action": "cordon_node", "label": f"Cordon {n['name']}",
                   "why": "Stops new pods landing on a node that isn't running them.", "params": {"node": n["name"]}}
            await _record(n["name"], "", "Node", "needs_human", "P1", "NodeNotReady",
                          f"{lost}{note} Its pods are being evicted; approve cordoning it so nothing new "
                          "is scheduled there. Draining and repair stay with a human.", done, fix, incident=key, repeat=repeat)


def problem(now: float | None = None) -> str | None:
    """Why the watcher isn't doing its job, or None. Drives /health, so Kubernetes restarts a wedged watcher."""
    if _thread is None:
        return None                                  # never started (WATCHER_ENABLED=false)
    if not _thread.is_alive():
        return "the watch thread has exited"
    now = now or time.time()
    last = stats["stream_ok_at"] or stats["started_at"] or now
    if now - last > STALE_AFTER_S:
        return f"no successful pod watch for {(now - last) / 60:.0f} min"
    return None


_down = False


async def _check_self() -> None:
    """Tell the channel when the watcher itself stops working. Otherwise a dead watcher is silent."""
    global _down
    p = problem()
    if bool(p) == _down:
        return
    _down = bool(p)
    if p:
        logger.error("watcher: unhealthy. %s", p)
    else:
        logger.info("watcher: recovered")
    if NOTIFY_WEBHOOK_URL:
        text = (f"🔴 *Pod Observer is not watching the cluster*. {p}. New failures are not being detected or fixed. "
                "Kubernetes will restart it; check its logs if this repeats.") if p else "🟢 Pod Observer is watching the cluster again."
        try:
            await asyncio.to_thread(_post, {"text": text})
        except Exception:
            metrics.inc("pod_observer_notify_errors_total")
            logger.exception("watcher: self-health notification failed")


async def _sweep_loop() -> None:
    while True:
        try:
            await _check_self()
            await _sweep_once()
        except Exception:
            logger.exception("watcher: sweep failed")
        await asyncio.sleep(SWEEP_S)


# ---------------------------------------------------------------------------
# Notifications
# ---------------------------------------------------------------------------

def _should_notify(incident: str, resolution: str, acted: bool, now: float) -> bool:
    """
    Notify when L1 acted, escalated, proposed (shadow), or an incident recovered;
    repeat an unchanged incident at most every NOTIFY_REPEAT_S. A pod that was
    simply healthy by the time L1 looked is not news.
    """
    if resolution == "waiting":
        return False                # expected to clear by itself
    prev = _notified.get(incident)
    if resolution == "resolved" and not acted and not (prev and prev[0] != "resolved"):
        return False
    if prev and prev[0] == resolution and now - prev[1] < NOTIFY_REPEAT_S:
        return False
    _notified[incident] = (resolution, now)
    return True


async def _announce_recovery(rows: list[dict]) -> None:
    """Whoever heard that this failed hears that it's over, once, however it got fixed. rows: one subject's, newest first."""
    now = time.time()
    told = [r for r in rows if _notified.get(r.get("incident"), ("resolved",))[0] != "resolved"]
    if not told:
        return                          # nobody was told, or they already know
    for r in told:
        _notified[r["incident"]] = ("resolved", now)
    await _notify({**told[0], "resolution": "recovered", "summary": told[0]["recovery"]["detail"]}, [])


def _notification(entry: dict, remediations: list) -> dict:
    icon = {"resolved": "✅", "escalated": "🚨", "needs_human": "🙋", "proposed": "👀", "recovered": "✅"}.get(entry["resolution"], "ℹ️")
    lines = [f"{icon} *{entry['resolution'].replace('_', ' ').upper()}* [{entry['severity']}] "
             f"{entry['namespace']}/{entry['pod']} - {entry['failure_class']}", entry["summary"]]
    actions = [f"{r.action} -> {'ok' if r.success else 'failed'}{' (dry-run)' if r.dry_run else ''}" for r in remediations]
    if actions:
        lines.append("Actions: " + ", ".join(actions))
    if entry.get("proposed_fix") and entry["resolution"] != "recovered":
        lines.append(f"Needs approval: {entry['proposed_fix']['label']}. {entry['proposed_fix']['why']}")
    link = f"{DASHBOARD_URL}/#pod={entry['namespace']}/{entry['pod']}" if DASHBOARD_URL else None
    if link:
        lines.append(f"Open: {link}")
    text = redact.redact("\n".join(lines))      # summaries quote log lines, and this leaves the cluster
    if "hooks.slack.com" in NOTIFY_WEBHOOK_URL:
        return {"text": text}          # Slack rejects payload fields it doesn't know
    return {"text": text, "event": {**entry, "summary": redact.redact(entry["summary"]), "actions": actions, "dashboard": link, "mode": REMEDIATION_MODE}}


def _post(payload: dict) -> None:
    req = urllib.request.Request(NOTIFY_WEBHOOK_URL, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5):
        pass


async def _notify(entry: dict, remediations: list) -> None:
    if not NOTIFY_WEBHOOK_URL:
        return
    try:
        await asyncio.to_thread(_post, _notification(entry, remediations))
    except Exception:
        metrics.inc("pod_observer_notify_errors_total")
        logger.exception("watcher: notification to webhook failed")


def _log_if_crashed(fut) -> None:
    if not fut.cancelled() and fut.exception():
        logger.error("watcher: event handler crashed", exc_info=fut.exception())


def _run_watch_thread(loop: asyncio.AbstractEventLoop) -> None:
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()  # local dev fallback (e.g. running outside the cluster)

    v1 = client.CoreV1Api()
    stats["started_at"] = time.time()
    backoff = 1.0

    while not _stop_event.is_set():
        w = watch.Watch()
        try:
            for event in w.stream(v1.list_pod_for_all_namespaces, timeout_seconds=WATCH_TIMEOUT_S):
                if _stop_event.is_set():
                    w.stop()
                    break

                stats["events_seen"] += 1
                stats["last_event_at"] = stats["stream_ok_at"] = time.time()

                # Fire and forget: concurrency and per-workload ordering are handled
                # inside _handle_pod_event, so a slow runbook never stalls the stream.
                fut = asyncio.run_coroutine_threadsafe(_handle_pod_event(event["object"], event["type"] == "DELETED"), loop)
                fut.add_done_callback(_log_if_crashed)

            stats["stream_ok_at"] = time.time()
            backoff = 1.0  # stream ended cleanly (timeout). Reconnect immediately
        except Exception:
            if _stop_event.is_set():
                break
            metrics.inc("pod_observer_watch_errors_total")
            logger.exception("watcher: stream error, reconnecting in %.0fs", backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)


_sweeper: asyncio.Task | None = None


def start() -> None:
    """Start the watch loop in a background thread (and the sweep task), bound to the caller's event loop."""
    global _thread, _sweeper
    if _thread is not None:
        return
    loop = asyncio.get_running_loop()
    _stop_event.clear()
    _thread = threading.Thread(target=_run_watch_thread, args=(loop,), daemon=True, name="pod-observer-watcher")
    _thread.start()
    _sweeper = loop.create_task(_sweep_loop())
    logger.info("watcher: started (cooldown=%ss, sweep every %ss)", COOLDOWN_S, SWEEP_S)


def stop() -> None:
    """Stop taking new incidents. The ones in progress keep going. See shutdown()."""
    global _thread
    _stop_event.set()
    _thread = None


async def shutdown(timeout: float) -> None:
    """
    Stop, then let in-progress incidents finish (up to `timeout`) before the
    process exits: a rollback cut off before it's verified is worse than a slow
    shutdown. The chart's terminationGracePeriodSeconds leaves room for this.
    """
    global _sweeper
    stop()
    deadline = time.monotonic() + timeout
    # Background checks too: cut off between a cordon and its record, a node would stay cordoned with no word why.
    busy = lambda: sorted(_in_flight | _running_checks.keys())
    if busy():
        logger.info("watcher: waiting up to %.0fs for %d incident(s) in progress", timeout, len(busy()))
    while busy() and time.monotonic() < deadline:
        await asyncio.sleep(0.5)
    if busy():
        logger.warning("watcher: shutting down with incident(s) still in progress: %s", ", ".join(busy()))
    if _sweeper:
        _sweeper.cancel()
        _sweeper = None


def status() -> dict:
    return {
        "running":            _thread is not None and _thread.is_alive(),
        "problem":            problem(),
        "remediation_enabled": ENABLE_REMEDIATION,
        "remediation_mode":   REMEDIATION_MODE,
        "scope":              {"include": sorted(SCOPE_INCLUDE), "exclude": sorted(SCOPE_EXCLUDE)},
        "pause":              pause_status(),
        "notifications":      bool(NOTIFY_WEBHOOK_URL),
        "in_flight":          len(_in_flight),
        "tracked_pods":       len(_memory),
        "state":              state.status(),
        **stats,
    }
