"""
Self-checks: a read-only dashboard can't make L1 act, and what's saved to the ConfigMap holds no
credentials quoted from logs. No cluster needed.

    python test_safer_defaults.py
"""

import asyncio
import json
import os
import time
from types import SimpleNamespace as NS

os.environ["KUBECONFIG"] = os.devnull
from fastapi.testclient import TestClient

import api
import l2
import pod_observer as obs
import redact
import watcher
from models import L1Resolution, Severity

LEAK = "Last log lines: could not connect to postgres://app:hunter2secret@db:5432, password=hunter2secret"
MASKED = "hunter2secret"


def test_read_only_dashboard_only_diagnoses():
    """dashboard.enableActions=false: /l1/diagnose still explains, but may not fix, even in enforce mode."""
    given = []
    async def runbook(**kw):
        given.append(kw["scope_reason"])
        return NS(model_dump=lambda: {})
    async def owner(*_a): return "Deployment", "web"
    async def meta(*_a, **_kw): return {}
    async def in_scope(*_a, **_kw): return None
    saved = api.run_l1_runbook, api.ACTIONS_ENABLED, obs.resolve_owning_workload, obs.get_metadata, watcher.scope_reason
    api.run_l1_runbook, obs.resolve_owning_workload, obs.get_metadata, watcher.scope_reason = runbook, owner, meta, in_scope
    try:
        client = TestClient(api.app, base_url="http://localhost")
        for enabled in (True, False):
            api.ACTIONS_ENABLED = enabled
            assert client.post("/l1/diagnose", json={"pod": "web-1", "namespace": "prod"}).status_code == 200
    finally:
        api.run_l1_runbook, api.ACTIONS_ENABLED, obs.resolve_owning_workload, obs.get_metadata, watcher.scope_reason = saved
    assert given[0] is None, given
    assert given[1] and "read-only" in given[1], given


async def test_history_is_saved_redacted():
    watcher.history.clear()
    await watcher._record("web-1", "prod", "Pod", "escalated", "P2", "CrashLoopBackOff", LEAK, [], None, incident="i")
    saved = json.dumps(list(watcher.history))
    assert MASKED not in saved, saved
    assert "Last log lines" in saved and "db:5432" in saved, "the useful part has to stay"

    # History saved by an older version is cleaned when it's loaded.
    watcher.history.clear()
    watcher._load_history([{"pod": "p", "namespace": "n", "summary": LEAK}])
    assert MASKED not in json.dumps(list(watcher.history))
    watcher.history.clear()


def test_tickets_are_saved_redacted():
    l2.tickets.clear()
    result = NS(pod="web-1", namespace="prod", resolution=L1Resolution.ESCALATED, severity=Severity.P2, failure_class="CrashLoopBackOff",
                # The secret sits where the text is cut off: masking has to come first.
                summary="x" * (l2.MAX_TEXT - 20) + " password=" + MASKED,
                remediations=[NS(action="restart_pod", success=False, message=LEAK)],
                escalation_packet=NS(recommended_l2_actions=[LEAK]))
    l2.record(result, ("Deployment", "web"))
    result.resolution, result.summary = L1Resolution.RESOLVED, LEAK
    l2.record(result, ("Deployment", "web"))
    saved = json.dumps(l2.tickets)
    assert "hunter2" not in saved, saved

    old = json.loads(saved)
    next(iter(old.values())).update(summary=LEAK, l1_tried=[LEAK])
    l2.tickets.clear()
    l2._load(old)
    assert MASKED not in json.dumps(l2.tickets)
    l2.tickets.clear()


def test_redacting_a_huge_line_is_quick():
    """Log lines can be 20 KB without a space; masking one used to take 15 s, with the watcher waiting."""
    for text in ("x" * 20_000, "a." * 10_000, "ab-" * 7_000, "eyJabcdefgh-" * 1_600, "a@" + "b." * 10_000, "password" + " " * 20_000):
        start = time.perf_counter()
        out = redact.redact(text + " password=" + MASKED)
        assert MASKED not in out
        assert time.perf_counter() - start < 2, f"{text[:12]}… took {time.perf_counter() - start:.1f}s"
    assert redact.redact("password          : " + MASKED) == "password          : [REDACTED]"      # aligned columns


if __name__ == "__main__":
    test_read_only_dashboard_only_diagnoses()
    asyncio.run(test_history_is_saved_redacted())
    test_tickets_are_saved_redacted()
    test_redacting_a_huge_line_is_quick()
    print("safer defaults ok")
