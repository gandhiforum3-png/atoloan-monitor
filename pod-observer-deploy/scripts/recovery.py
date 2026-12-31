"""
recovery.py. What became of a past incident.

A history row keeps the outcome it was recorded with ("escalated" stays "escalated").
Once its subject has been healthy for l2.RECOVERED_AFTER_S without a break, the row also gets

    "recovery": {"state": "recovered", "at": <healthy since>, "detail": "..."}

A subject that no longer exists gets state "gone" instead: a deleted or replaced pod isn't
proof of a fix. A pod's workload is, once every replica it wants is up to date and ready.
When the cluster can't be read, nothing is concluded.
"""

from __future__ import annotations

import asyncio
import time
from typing import Iterable, Optional

import l2
import pod_observer as obs

UNSETTLED   = ("escalated", "needs_human", "proposed", "waiting")
MAX_LOOKUPS = 10        # kubectl calls per sweep for rows the cluster-wide lists can't answer; the rest take turns

Verdict = Optional[tuple[str, str]]             # (state, detail), or None: not over, or not known

_since: dict[tuple, tuple[str, float]] = {}     # subject -> (state, first seen in it)
_asked: dict[tuple, float] = {}                 # subject -> when it was last looked up


def forget() -> None:
    _since.clear()
    _asked.clear()


def unsettled(row: dict) -> bool:
    return row.get("resolution") in UNSETTLED and not row.get("recovery")


def settle(row: dict, state: str, at: float, detail: str) -> None:
    row["recovery"] = {"state": state, "at": at, "detail": detail}


def _subject(row: dict) -> tuple:
    """What has to be healthy: the pod's workload when it's known, else the object itself."""
    kind, owner = row.get("kind") or "Pod", row.get("workload")
    if kind == "Pod" and owner:
        return owner["kind"], row["namespace"], owner["name"]
    if kind == "Node" and row.get("failure_class") == "NodeSuspect":
        return "NodeSuspect", "", row["pod"]
    return kind, row["namespace"], row["pod"]


def _workload(subject: tuple, workloads: dict) -> Verdict:
    kind, ns, name = subject
    if workloads.get("error"):
        return None
    w = next((w for w in workloads.get("items", []) if (w["kind"], w["namespace"], w["name"]) == subject), None)
    what = f"{kind.lower()}/{name}"
    if w is None:
        return "gone", f"{what} no longer exists"
    healthy = w["health"] == "ok" and w["desired"] > 0 and not w.get("replica_failure")
    return ("recovered", f"{what} is healthy: every replica is up to date and ready") if healthy else None


def _node(kind: str, name: str, nodes: dict) -> Verdict:
    if nodes.get("error"):
        return None
    n = next((n for n in nodes.get("items", []) if n["name"] == name), None)
    if n is None:
        return "gone", f"node/{name} is no longer in the cluster"
    if not n["ready"] or (kind == "NodeSuspect" and n.get("unschedulable")):     # a suspect was Ready all along
        return None
    return "recovered", f"node/{name} is Ready" + (" and uncordoned" if kind == "NodeSuspect" else "")


async def _lookup(subject: tuple) -> Verdict:
    kind, ns, name = subject
    if kind == "Job":               # a failed Job never turns healthy
        rc, _, err = await obs._kubectl_json("get", "job", name, "-n", ns)
        return ("gone", f"job/{name} no longer exists") if rc != 0 and "NotFound" in err else None
    s = await obs.get_pod_status(name, ns)
    if obs.pod_gone(s):
        return "gone", "This pod no longer exists"
    if s.phase.value == "Succeeded":
        return "recovered", "The pod finished successfully"
    return ("recovered", "The pod is running and ready") if s.phase.value == "Running" and s.ready else None


async def update(history: Iterable[dict], workloads: dict, nodes: dict, now: Optional[float] = None) -> list[list[dict]]:
    """
    Settle the rows whose subject has stayed healthy, or gone, for l2.RECOVERED_AFTER_S. Called every sweep.
    Returns the rows that recovered just now, one list per subject. Gone isn't a recovery.
    """
    now = time.time() if now is None else now
    rows: dict[tuple, list[dict]] = {}
    for r in history:
        if unsettled(r):
            rows.setdefault(_subject(r), []).append(r)

    verdicts: dict[tuple, Verdict] = {}
    ask = []
    for s in rows:
        if s[0] in ("Deployment", "StatefulSet", "DaemonSet"):
            verdicts[s] = _workload(s, workloads)
        elif s[0] in ("Node", "NodeSuspect"):
            verdicts[s] = _node(s[0], s[2], nodes)
        elif s[0] in ("Pod", "Job"):
            ask.append(s)
        # Certificates, ExternalSecrets, volumes: the watcher records their all-clear itself (see _record).
    ask = sorted(ask, key=lambda s: _asked.get(s, float("-inf")))[:MAX_LOOKUPS]      # longest-waiting first
    _asked.update(dict.fromkeys(ask, now))
    verdicts.update(zip(ask, await asyncio.gather(*map(_lookup, ask))))

    for seen in (_since, _asked):
        for s in [s for s in seen if s not in rows]:
            del seen[s]
    recovered = []
    for s, verdict in verdicts.items():
        if verdict is None:
            _since.pop(s, None)
            continue
        state, detail = verdict
        if _since.get(s, ("",))[0] != state:
            _since[s] = (state, now)
        since = _since[s][1]
        if now - since >= l2.RECOVERED_AFTER_S:
            for r in rows[s]:
                settle(r, state, since, detail)
            if state == "recovered":
                recovered.append(rows[s])
            del _since[s]
    return recovered
