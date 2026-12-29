"""
metrics.py. Prometheus metrics for GET /metrics, in the plain text exposition format.

Counters live in this process and reset on restart, which Prometheus' rate() /
increase() already handle. Gauges are computed by the caller at scrape time.
ponytail: hand-rolled because it's ~40 lines; switch to prometheus_client if
histograms are ever needed.
"""

from __future__ import annotations

import os
import time
from collections import defaultdict, deque

# Every Claude call goes through claude() below, so the model and the spend cap live here too.
MODEL = os.environ.get("CLAUDE_MODEL", "claude-sonnet-5")
MAX_CALLS_PER_HOUR = int(os.environ.get("CLAUDE_MAX_CALLS_PER_HOUR", "300"))   # 0 = no cap
_recent_calls: deque[float] = deque()


class ClaudeCapReached(RuntimeError):
    """Raised instead of calling Claude once CLAUDE_MAX_CALLS_PER_HOUR is spent."""


HELP = {
    "pod_observer_incidents_total":        "Diagnoses the watcher recorded, by outcome and failure class.",
    "pod_observer_fixes_total":            "Fixes applied to the cluster (not dry-runs), by action, actor and result.",
    "pod_observer_budget_exhausted_total": "Automatic fixes skipped because a remediation budget was spent.",
    "pod_observer_claude_requests_total":  "Claude API requests.",
    "pod_observer_claude_errors_total":    "Claude API requests that failed.",
    "pod_observer_claude_seconds_total":   "Time spent waiting on the Claude API.",
    "pod_observer_claude_capped_total":    "Claude calls refused because the hourly cap was reached.",
    "pod_observer_watch_errors_total":     "Pod watch stream errors (each is followed by a reconnect).",
    "pod_observer_notify_errors_total":    "Notifications the webhook did not accept.",
}

_counters: dict[tuple[str, tuple], float] = defaultdict(float)


def inc(name: str, value: float = 1, **labels: str) -> None:
    _counters[(name, tuple(sorted(labels.items())))] += value


async def claude(caller: str, request):
    """
    Await a Claude API call, counting it, its errors and its duration. Past the
    hourly cap the call isn't made: ClaudeCapReached is raised instead, and the
    callers fall back (L1 uses canned next steps; "Ask Claude" returns 429), so a
    large outage can't turn into a large bill.
    """
    now = time.time()
    while _recent_calls and now - _recent_calls[0] > 3600:
        _recent_calls.popleft()
    if MAX_CALLS_PER_HOUR and len(_recent_calls) >= MAX_CALLS_PER_HOUR:
        request.close()                              # never awaited: don't leave a dangling coroutine
        inc("pod_observer_claude_capped_total", caller=caller)
        raise ClaudeCapReached(f"Claude call cap reached ({MAX_CALLS_PER_HOUR}/hour, CLAUDE_MAX_CALLS_PER_HOUR)")
    _recent_calls.append(now)
    t0 = time.monotonic()
    try:
        return await request
    except Exception:
        inc("pod_observer_claude_errors_total", caller=caller)
        raise
    finally:
        inc("pod_observer_claude_requests_total", caller=caller)
        inc("pod_observer_claude_seconds_total", time.monotonic() - t0, caller=caller)


def _labels(labels: tuple) -> str:
    if not labels:
        return ""
    esc = lambda v: str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    return "{" + ",".join(f'{k}="{esc(v)}"' for k, v in labels) + "}"


def render(gauges: dict[str, tuple[str, float]]) -> str:
    """Every counter seen so far plus the given gauges ({name: (help, value)})."""
    out = []
    for name in sorted({n for n, _ in _counters} | set(HELP)):
        out += [f"# HELP {name} {HELP.get(name, '')}", f"# TYPE {name} counter"]
        series = sorted((labels, v) for (n, labels), v in _counters.items() if n == name)
        out += [f"{name}{_labels(labels)} {v:g}" for labels, v in series] or [f"{name} 0"]
    for name, (help_, value) in sorted(gauges.items()):
        out += [f"# HELP {name} {help_}", f"# TYPE {name} gauge", f"{name} {value:g}"]
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    import asyncio
    inc("pod_observer_fixes_total", action="restart_pod", actor="L1", result="ok")
    inc("pod_observer_fixes_total", action="restart_pod", actor="L1", result="ok")

    async def boom():
        raise RuntimeError("x")
    try:
        asyncio.run(claude("l1", boom()))
    except RuntimeError:
        pass
    text = render({"pod_observer_up": ("Watcher healthy.", 1)})
    assert 'pod_observer_fixes_total{action="restart_pod",actor="L1",result="ok"} 2' in text, text
    assert 'pod_observer_claude_errors_total{caller="l1"} 1' in text
    assert "pod_observer_watch_errors_total 0" in text              # declared counters always have a series
    assert "# TYPE pod_observer_up gauge\npod_observer_up 1" in text

    async def ok():
        return "reply"
    MAX_CALLS_PER_HOUR = 2
    _recent_calls.clear()
    assert asyncio.run(claude("x", ok())) == "reply" and asyncio.run(claude("x", ok())) == "reply"
    try:
        asyncio.run(claude("x", ok()))
        raise AssertionError("cap not enforced")
    except ClaudeCapReached:
        pass
    assert 'pod_observer_claude_capped_total{caller="x"} 1' in render({})
    print("metrics ok")
