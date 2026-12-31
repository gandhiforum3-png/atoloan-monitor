"""
explain.py. Why is this pod broken, what changed, and which fix does the evidence support?

Read-only and deterministic (no Claude). The dashboard shows it on an expanded issue and at
the top of the pod drawer, so the first screen already holds what you'd otherwise collect with
`kubectl logs --previous`, `rollout history` and `describe`.
"""

from __future__ import annotations

import asyncio
import re
import time
from typing import Optional

import pod_observer as obs
import redact
from l1_runbook import _ts, own_change, rollback_decision
from models import ContainerStatus, PodStatus

LOG_TAIL = 200          # searched for the error line
LOG_SHOWN = 12          # lines returned around it

EXIT_MEANING = {
    0: "exited normally, but it's meant to keep running",
    1: "the app hit an error and quit",
    2: "wrong command-line usage, or the app hit an error and quit",
    126: "the command was found but isn't executable",
    127: "the command wasn't found in the image",
    134: "the app aborted itself (SIGABRT)",
    137: "it was killed (SIGKILL): out of memory, or it ignored a shutdown request",
    139: "the app crashed on a memory fault (SIGSEGV)",
    143: "it was asked to stop (SIGTERM), often by a failing liveness probe",
}
_IMAGE_REASONS = {"ImagePullBackOff", "ErrImagePull", "InvalidImageName"}
_MISSING_REF_REASONS = {"CreateContainerConfigError", "ContainerCreating"}

_STRONG = re.compile(r"\b(?:fatal|panic|critical|segfault)\b|\w*(?:Error|Exception)\b(?=\s*[:(]|\s*$)|\bCaused by:", re.I)
_WEAK = re.compile(r"\berror\b|\brefused\b|\bdenied\b|\bcannot\b|\bcan't\b|\bnot found\b|\bno such\b|\btimed? ?out\b|\bunable to\b|\bfailed\b", re.I)
_FRAME = re.compile(r"^\s+(?:at |File \")|^goroutine \d+")


def error_line(lines: list[str]) -> Optional[int]:
    """Index of the line most likely to name the cause: the last strong match (a traceback's last line, the last
    'Caused by:'), else the last weak one. Stack frames never count."""
    for pattern in (_STRONG, _WEAK):
        for i in range(len(lines) - 1, -1, -1):
            if pattern.search(lines[i]) and not _FRAME.search(lines[i]):
                return i
    return None


def culprit(status: PodStatus) -> Optional[ContainerStatus]:
    """The container to look at: a failing init container first (nothing runs until it passes), then a crashed one."""
    init = next((c for c in status.init_container_statuses
                 if not c.ready and (c.last_state or c.terminated or (c.waiting and c.waiting.reason != "PodInitializing"))), None)
    return init or obs._failing_container([c for c in status.container_statuses if not c.ready]) \
        or next((c for c in status.container_statuses if not c.ready), None)


def verdict(status: PodStatus, c: Optional[ContainerStatus], has_workload: bool, rollback: tuple[bool, str],
            missing: list[str], config_changes: list[str]) -> dict:
    """{"cause", "next", "fix"}: pure, so the rules are testable. `fix` is a /fix action name, or None when no
    button fixes this. Restarting is only suggested where a restart can help, never for an app that exits by itself."""
    def out(cause: str, nxt: str, fix: Optional[str] = None) -> dict:
        return {"cause": cause, "next": nxt, "fix": fix}

    waiting = (c.waiting.reason if c and c.waiting else None) or ""
    died = (c.terminated or c.last_state) if c else None
    if status.deletion_timestamp:
        return out("The pod was told to stop and hasn't.",
                   "Check its node is healthy first. If the node is gone, force-delete is safe.", "delete_stuck_pod")
    if status.ready:
        return out("It's healthy right now.", "Nothing to fix.")
    if missing:
        return out(f"It needs {', '.join(missing)}, which doesn't exist.",
                   f"Create {', '.join(missing)}. The pod starts by itself once it exists; restarting won't help.")
    if waiting in _IMAGE_REASONS:
        cause = f"The image {c.image} can't be pulled."
    elif died and died.reason == "OOMKilled":
        cause = "It used more memory than its limit, so the kernel killed it."
    elif died and died.exit_code:
        cause = f"Exit {died.exit_code}: {EXIT_MEANING.get(died.exit_code, 'the app quit with its own error code')}."
    elif died:
        cause = f"Exit 0: {EXIT_MEANING[0]}." if waiting == "CrashLoopBackOff" else "It exited."
    elif status.phase.value == "Pending" and not status.node:
        return out("No node can take it. The scheduler's message says what is short.",
                   "Lower its CPU / memory request, or free up or add a node.")
    elif c and c.state == "running":
        cause = "It's running but failing its readiness check, so it gets no traffic."
    else:
        cause = (c.waiting.message if c and c.waiting else None) or "The pod isn't ready."

    if rollback[0]:
        return out(cause, "It broke with the latest deploy, and the revision before it worked. Roll back, then debug.", "rollback_deployment")
    if config_changes:
        return out(cause, f"Check {', '.join(config_changes)}. That's the most recent change to what it runs with.")
    if waiting in _IMAGE_REASONS:
        return out(cause, "Check the tag exists and the pull secret works, then correct it with Set image.")
    if waiting == "CreateContainerConfigError":
        return out(cause, "Everything it refers to exists now. A restart picks it up.", "restart_pod" if has_workload else None)
    if died and died.reason == "OOMKilled":
        return out(cause, "Raise the limit. If it fills up again, the app is leaking.", "patch_memory_limit" if has_workload else None)
    if died:
        return out(cause, "Restarting won't fix an app that quits by itself. Start from the error line in its last output.")
    if c and c.state == "running":
        return out(cause, "Check what the readiness probe calls. If the app is hung, a restart clears it.",
                   "restart_pod" if has_workload else None)
    return out(cause, "Check the Events tab for what it's waiting on.")


def _report(pod: str, ns: str, w: dict) -> str:
    """Paste-ready summary for a ticket or chat. Redacted: unlike the page, this leaves the dashboard."""
    owner = f"{w['workload']['kind'].lower()}/{w['workload']['name']}" if w["workload"] else None
    d, log = w["deploy"], w["log"]
    c = f" -c {log['container']}" if log else ""
    parts = [f"{ns}/{pod}" + (f" ({owner})" if owner else ""), f"Cause: {w['cause']}", f"Next: {w['next']}"]
    if d:
        parts.append(f"Last deploy: revision {d['revision']} at {d['created']}"
                     + "".join(f"\n  {a or '(none)'} -> {b or '(none)'}" for a, b in d["images"]))
    parts += [f"Changed: {x}" for x in w["config_changes"]]
    if log and log["lines"]:
        parts.append("Last output:\n" + "\n".join(f"  {x}" for x in log["lines"]))
    parts.append("Commands:\n" + "\n".join(f"  {x}" for x in [
        f"kubectl logs {pod} -n {ns}{c}{' --previous' if log and log['previous'] else ''}",
        f"kubectl describe pod {pod} -n {ns}",
        *([f"kubectl rollout history {owner} -n {ns}"] if owner else [])]))
    return redact.redact("\n".join(parts))


async def _last_output(pod: str, ns: str, c: ContainerStatus) -> dict:
    """The end of the crashed instance's log, centred on the error line."""
    crashed = bool(c.last_state) and not c.terminated and (
        c.state != "running" or time.time() - _ts(c.last_state.finished_at) < 600)      # an old crash isn't today's problem
    logs = await obs.get_pod_logs(pod, ns, container=c.name, previous=crashed, tail=LOG_TAIL)
    if crashed and logs.lines[:1] and logs.lines[0].startswith("[error]"):               # runtime already cleaned it up
        crashed = False
        logs = await obs.get_pod_logs(pod, ns, container=c.name, tail=LOG_TAIL)
    if logs.lines[:1] and logs.lines[0].startswith("[error]"):
        return {"container": c.name, "previous": crashed, "lines": [], "hit": None, "error": logs.lines[0][8:]}
    hit = error_line(logs.lines)
    end = len(logs.lines) if hit is None else min(len(logs.lines), hit + 5)
    start = max(0, end - LOG_SHOWN)
    return {"container": c.name, "previous": crashed, "lines": logs.lines[start:end],
            "hit": None if hit is None else hit - start, "error": None}


async def explain(pod: str, namespace: str) -> dict:
    status, workload = await asyncio.gather(obs.get_pod_status(pod, namespace), obs.resolve_owning_workload(pod, namespace))
    c = culprit(status)
    waiting = c.waiting.reason if c and c.waiting else None

    async def nothing(value):
        return value
    log, state, changes, refs, gitops = await asyncio.gather(
        _last_output(pod, namespace, c) if c and (c.last_state or c.terminated or c.state == "running") else nothing(None),
        obs.get_rollout_state(workload[1], namespace, workload[0]) if workload else nothing({}),
        obs.recent_config_changes(pod, namespace) if c else nothing([]),
        obs.diagnose_container_config_error(pod, namespace) if waiting in _MISSING_REF_REASONS else nothing(None),
        obs.get_gitops_manager(*workload, namespace) if workload else nothing(None),
    )
    revs = state.get("replicasets") or []
    rollback = rollback_decision(state, pod, status, time.time(), own_change(state, namespace, workload[1]) if workload else None) if not status.ready else (False, "")
    deploy = None
    if revs:
        new, old = revs[0]["images"], revs[1]["images"] if len(revs) > 1 else []
        deploy = {"revision": revs[0]["revision"], "created": revs[0]["created"], "previous": revs[1]["revision"] if len(revs) > 1 else None,
                  "images": [[a, b] for a, b in zip(old, new) if a != b] if len(old) == len(new) else [],
                  "suspect": rollback[0], "why": rollback[1]}
    out = {**verdict(status, c, bool(workload), rollback, refs.missing_refs if refs else [], changes),
           "workload": {"kind": workload[0], "name": workload[1]} if workload else None, "container": c.name if c else None,
           "gitops": gitops, "deploy": deploy, "config_changes": changes, "log": log}
    return {**out, "report": _report(pod, namespace, out)}
