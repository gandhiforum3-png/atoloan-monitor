"""
l2.py. The L2 queue: incidents L1 escalated, tracked until a human closes them.

A ticket opens when the L1 runbook escalates (or says needs_human), from any
caller. The watcher, the dashboard's "Run L1 runbook", or a namespace sweep.
It is keyed by namespace/kind/workload/failure class, so it survives the pod being
replaced. A human moves it open -> acknowledged -> resolved and can leave notes;
L2 fixes applied from the dashboard with a ticket id are noted on it. If L1
later finds the workload healthy or fixes it, its open tickets close themselves.

Persisted through state.py like the rest of Pod Observer's in-process state.
"""

from __future__ import annotations

import os
import time
from typing import Optional

import redact
import state

STATUSES = ("open", "acknowledged", "resolved")
MAX_TICKETS = 200   # ponytail: oldest resolved tickets are dropped past this; a real ticket system if history matters

# Fixed means healthy for this long without a break: a crash-looping app is briefly
# "ready" between crashes, and that mustn't close its ticket.
RECOVERED_AFTER_S = float(os.environ.get("RECOVERED_AFTER_SECONDS", "120"))

tickets: dict[str, dict] = {}
_healthy_since: dict[str, float] = {}
MAX_TEXT = 1000      # a summary quotes log lines, and those can be huge; the pod drawer has the full text
MAX_NOTES = 50


def _trim() -> bool:
    """State is too big to save: drop the oldest quarter of the resolved tickets. Open ones are never dropped."""
    closed = _closed()
    for t in closed[: max(1, len(closed) // 4)]:
        del tickets[t["id"]]
    return bool(closed)


def _id(namespace: str, kind: str, workload: str, failure_class: str) -> str:
    return f"{namespace}/{kind}/{workload}/{failure_class}"


def _load(saved: dict) -> None:
    for t in saved.values():        # ids saved by older versions had no kind
        t["id"] = _id(t["namespace"], t["kind"], t["workload"], t["failure_class"])
        t["summary"] = _cut(t.get("summary") or "")         # older versions saved these unredacted
        t["l1_tried"] = [_cut(a) for a in t.get("l1_tried") or []]
        tickets[t["id"]] = t


state.register("l2", dump=lambda: tickets, load=_load, trim=_trim)


def _closed() -> list[dict]:
    return sorted((t for t in tickets.values() if t["status"] == "resolved"), key=lambda t: t["updated_at"])


def _cut(text: str) -> str:
    text = redact.redact(text)      # it quotes log lines, and it's saved to a ConfigMap. Before cutting: half a secret isn't recognised
    return text if len(text) <= MAX_TEXT else text[:MAX_TEXT] + "…"


def _prune() -> None:
    for t in _closed()[: max(0, len(tickets) - MAX_TICKETS)]:
        del tickets[t["id"]]


def _note(t: dict, by: str, text: str) -> None:
    t["notes"].append({"at": time.time(), "by": by, "text": text})
    del t["notes"][:-MAX_NOTES]
    t["updated_at"] = time.time()


def settled(key: str, healthy: bool, now: Optional[float] = None) -> bool:
    """True once `key` has been healthy for RECOVERED_AFTER_S straight; any unhealthy check restarts the clock."""
    now = time.time() if now is None else now
    if not healthy:
        _healthy_since.pop(key, None)
        return False
    return now - _healthy_since.setdefault(key, now) >= RECOVERED_AFTER_S


def close_recovered(healthy: dict[str, bool], now: Optional[float] = None) -> list[str]:
    """Close open tickets whose workload has stayed healthy (or gone): fixed by hand, from the dashboard, or on its own."""
    closed = []
    for tid, ok in healthy.items():
        t = tickets.get(tid)
        if t and t["status"] != "resolved" and settled(tid, ok, now):
            t["status"] = "resolved"
            _note(t, "Pod Observer", f"Closed automatically. {t['kind'].lower()}/{t['workload']} has been healthy "
                                     f"for {RECOVERED_AFTER_S / 60:g} min.")
            _healthy_since.pop(tid, None)
            closed.append(tid)
    return closed


def has_open(namespace: str) -> bool:
    return any(t["namespace"] == namespace and t["status"] != "resolved" for t in tickets.values())


def record(result, workload: Optional[tuple[str, str]]) -> Optional[dict]:
    """Open/refresh a ticket for an escalated RunbookResult, or close the workload's tickets once L1 resolves it."""
    kind, name = workload or ("Pod", result.pod)
    resolution = result.resolution.value
    if resolution == "resolved":
        for t in tickets.values():
            if (t["namespace"], t["kind"], t["workload"]) == (result.namespace, kind, name) and t["status"] != "resolved":
                t["status"] = "resolved"
                _note(t, "L1", f"Resolved: {_cut(result.summary)}")
        return None
    if resolution not in ("escalated", "needs_human"):
        return None
    tid = _id(result.namespace, kind, name, result.failure_class)
    t = tickets.get(tid)
    packet = result.escalation_packet
    fields = {
        "pod": result.pod, "severity": result.severity.value, "summary": _cut(result.summary),
        "resolution": resolution,
        "l2_actions": [_cut(a) for a in packet.recommended_l2_actions] if packet else [],
        "l1_tried": [_cut(f"{r.action}: {'ok' if r.success else 'failed'}. {r.message}") for r in result.remediations],
    }
    if t is None:
        t = tickets[tid] = {"id": tid, "namespace": result.namespace, "kind": kind, "workload": name,
                            "failure_class": result.failure_class, "status": "open", "owner": "",
                            "opened_at": time.time(), "notes": [], **fields}
        _note(t, "L1", "Escalated to L2.")
        _prune()
    else:
        t.update(fields)
        if t["status"] == "resolved":
            t["status"] = "open"
            _note(t, "L1", "Happened again. Reopened.")
        t["updated_at"] = time.time()
    return t


def update(tid: str, by: str, status: Optional[str] = None, owner: Optional[str] = None,
           note: Optional[str] = None) -> dict:
    """Human change to a ticket. Raises KeyError / ValueError on a bad id / status."""
    t = tickets[tid]
    if status is not None and status not in STATUSES:
        raise ValueError(f"status must be one of {', '.join(STATUSES)}")
    if status is not None and status != t["status"]:
        _note(t, by, f"{t['status']} -> {status}")
        t["status"] = status
    if owner is not None and owner != t["owner"]:
        t["owner"] = owner
        _note(t, by, f"assigned to {owner}" if owner else "unassigned")
    if note:
        _note(t, by, note)
    return t


def queue() -> list[dict]:
    """Unresolved first (open, then acknowledged), each newest first; then resolved."""
    order = {s: i for i, s in enumerate(STATUSES)}
    return sorted(tickets.values(), key=lambda t: (order[t["status"]], -t["updated_at"]))


if __name__ == "__main__":
    from enum import Enum
    from types import SimpleNamespace as NS

    class R(Enum):
        ESC = "escalated"
        OK = "resolved"

    def res(resolution, fc="ImagePullBackOff"):
        return NS(pod="web-abc", namespace="demo", failure_class=fc, resolution=resolution,
                  severity=NS(value="P2"), summary="bad tag", remediations=[],
                  escalation_packet=NS(recommended_l2_actions=["fix the tag"]))

    t = record(res(R.ESC), ("Deployment", "web"))
    assert t["id"] == "demo/Deployment/web/ImagePullBackOff" and t["status"] == "open" and t["l2_actions"] == ["fix the tag"]
    assert has_open("demo") and not has_open("other")
    update(t["id"], by="raj", status="acknowledged", owner="raj", note="looking")
    assert t["status"] == "acknowledged" and t["owner"] == "raj" and len(t["notes"]) == 4
    record(res(R.OK, fc="Healthy"), ("Deployment", "web"))          # healthy result closes it despite a different class
    assert t["status"] == "resolved" and not has_open("demo")
    record(res(R.ESC), ("Deployment", "web"))
    assert t["status"] == "open" and len(tickets) == 1
    other = record(res(R.ESC), ("StatefulSet", "web"))                # same name, another workload: its own ticket
    assert other is not t and len(tickets) == 2
    record(res(R.OK), ("StatefulSet", "web"))
    assert other["status"] == "resolved" and t["status"] == "open"
    del tickets[other["id"]]
    _load({"demo/old/X": {**t, "id": "demo/old/X", "workload": "old", "failure_class": "X"}})      # saved by an older version
    assert tickets.pop("demo/Deployment/old/X")["id"] == "demo/Deployment/old/X"
    try:
        update(t["id"], by="x", status="bogus")
        raise AssertionError("bad status accepted")
    except ValueError:
        pass

    # Fixed by hand: closes only after RECOVERED_AFTER_S of unbroken health.
    W = RECOVERED_AFTER_S
    assert close_recovered({t["id"]: True}, now=0) == [] and t["status"] == "open"
    assert close_recovered({t["id"]: False}, now=W - 1) == []          # crashed in between: clock restarts
    assert close_recovered({t["id"]: True}, now=W) == []
    assert close_recovered({t["id"]: True}, now=2 * W - 1) == []
    assert close_recovered({t["id"]: True}, now=2 * W) == [t["id"]] and t["status"] == "resolved"
    assert "Closed automatically" in t["notes"][-1]["text"]
    record(res(R.ESC), ("Deployment", "web"))                          # breaks again: reopens as before
    assert t["status"] == "open"
    print("l2 ok")
