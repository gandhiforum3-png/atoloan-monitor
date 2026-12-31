"""
Self-checks for recovery.py: what a past incident became. The original outcome stays; recovery is
recorded beside it only on evidence. No cluster needed.

    python test_recovery.py
"""

import asyncio
import json
import os
import time

os.environ["KUBECONFIG"] = os.devnull
import l2
import pod_observer as obs
import recovery
import state
import watcher
from models import PodPhase, PodStatus

W = l2.RECOVERED_AFTER_S


def row(pod="web-1", kind="Pod", ns="prod", resolution="escalated", workload=("Deployment", "web"), **kw):
    r = {"pod": pod, "namespace": ns, "kind": kind, "detected_at": 1.0, "resolution": resolution, "severity": "P2",
         "failure_class": kw.pop("failure_class", "ImagePullBackOff"), "summary": "bad tag", "proposed_fix": None, **kw}
    if kind == "Pod" and workload != "legacy":
        r["workload"] = {"kind": workload[0], "name": workload[1]} if workload else None
    return r


def wl(name="web", kind="Deployment", ns="prod", health="ok", desired=2, **kw):
    return {"items": [{"kind": kind, "namespace": ns, "name": name, "health": health, "desired": desired, "replica_failure": None, **kw}]}


NODES = {"items": []}


async def run(rows, workloads, nodes=NODES, at=(0, W)):
    recovery.forget()
    for t in at:
        await recovery.update(rows, workloads, nodes, now=t)
    return [(r.get("recovery") or {}).get("state") for r in rows]


def pods(**status):
    """Fake pod lookup: name -> (phase, ready), or "gone" / "error". Records which were looked up."""
    asked = []
    async def get(name, ns="default"):
        asked.append(name)
        s = status.get(name.replace("-", "_"), "gone")
        if s in ("gone", "error"):
            return PodStatus(pod=name, namespace=ns, phase=PodPhase.UNKNOWN,
                             failure_hint="kubectl error: Error from server (NotFound): pods" if s == "gone" else "kubectl error: timeout")
        return PodStatus(pod=name, namespace=ns, phase=PodPhase(s[0]), ready=s[1])
    obs.get_pod_status = get
    return asked


async def test_workload_pod():
    asked = pods()
    r = row()
    assert await run([r], wl()) == ["recovered"]
    assert r["resolution"] == "escalated" and r["summary"] == "bad tag", "the original outcome must stay"
    assert r["recovery"]["at"] == 0 and "deployment/web" in r["recovery"]["detail"], r["recovery"]
    assert not asked, "the workload list already answers it"
    assert await run([row()], wl(), at=(0, W - 1)) == [None], "not healthy for long enough"
    assert await run([row()], wl(health="warn")) == [None]
    assert await run([row()], wl(desired=0)) == [None], "scaled to zero proves nothing"
    assert await run([row()], wl(replica_failure="exceeded quota")) == [None]
    assert await run([row()], {"items": [], "error": "timeout"}) == [None], "an unreadable cluster proves nothing"
    assert await run([row()], wl(name="other")) == ["gone"], "a deleted workload is gone, not recovered"

    # Any break in health, or a sweep that couldn't read the cluster, restarts the clock.
    for broken in (wl(health="bad"), {"items": [], "error": "timeout"}):
        rows = [row()]
        recovery.forget()
        for t, w in ((0, wl()), (W - 1, broken), (W, wl()), (2 * W - 1, wl())):
            await recovery.update(rows, w, NODES, now=t)
        assert "recovery" not in rows[0], rows[0]
        await recovery.update(rows, wl(), NODES, now=2 * W)
        assert rows[0]["recovery"]["at"] == W, rows[0]


async def test_bare_and_legacy_pods():
    for workload in (None, "legacy"):               # legacy: saved before rows had a workload
        pods(web_1=("Running", True)); assert await run([row(workload=workload)], wl()) == ["recovered"]
        pods(web_1=("Succeeded", False)); assert await run([row(workload=workload)], wl()) == ["recovered"]
        pods(web_1=("Running", False)); assert await run([row(workload=workload)], wl()) == [None]
        pods(web_1="gone"); assert await run([row(workload=workload)], wl()) == ["gone"], "a replaced pod isn't proof of a fix"
        pods(web_1="error"); assert await run([row(workload=workload)], wl()) == [None]
    # The lookups per sweep are bounded, and every pod still gets its turn.
    asked = pods()
    rows = [row(pod=f"p-{i}", workload=None) for i in range(recovery.MAX_LOOKUPS + 5)]
    recovery.forget()
    await recovery.update(rows, wl(), NODES, now=0)
    assert len(asked) == recovery.MAX_LOOKUPS, len(asked)
    for t in range(1, 7):
        await recovery.update(rows, wl(), NODES, now=t * W)
    assert all(r.get("recovery") for r in rows)
    # Permanently broken newer pods don't starve an older one that recovered.
    pods(old=("Running", True), **{f"p_{i}": ("Running", False) for i in range(40)})
    rows = [row(pod=f"p-{i}", workload=None) for i in range(40)] + [row(pod="old", workload=None)]
    recovery.forget()
    for t in range(12):
        await recovery.update(rows, wl(), NODES, now=t * W)
    assert rows[-1].get("recovery"), "starved"


async def test_other_kinds():
    pods()
    node = lambda **kw: {"items": [{"name": "n1", "ready": True, "unschedulable": False, **kw}]}
    lost, sick = (lambda: row("n1", "Node", "", failure_class="NodeNotReady")), (lambda: row("n1", "Node", "", failure_class="NodeSuspect"))
    assert await run([lost()], wl(), node()) == ["recovered"]
    assert await run([lost()], wl(), node(ready=False)) == [None]
    assert await run([lost()], wl(), {"items": [], "error": "x"}) == [None]
    assert await run([lost()], wl(), {"items": [{"name": "n2", "ready": True}]}) == ["gone"]
    assert await run([sick()], wl(), node(unschedulable=True)) == [None], "Ready all along: only over once uncordoned"
    assert await run([sick()], wl(), node()) == ["recovered"]
    assert await run([row("web", "Deployment", failure_class="FailedCreate")], wl()) == ["recovered"]

    async def job(*a):
        return found
    real, obs._kubectl_json = obs._kubectl_json, job
    try:
        found = (0, {}, "");                                              assert await run([row("b-1", "Job")], wl()) == [None]
        found = (1, {}, "Error from server (NotFound): jobs");            assert await run([row("b-1", "Job")], wl()) == ["gone"]
        found = (1, {}, "timeout");                                       assert await run([row("b-1", "Job")], wl()) == [None]
    finally:
        obs._kubectl_json = real
    # Settled by the watcher itself, and rows that never needed anyone, are left alone.
    assert await run([row("c", "Certificate"), row(resolution="resolved")], wl()) == [None, None]


async def test_watcher_rows():
    pods()
    watcher.history.clear()
    async def record(resolution, kind="Pod", repeat=False, name="web-1", **kw):
        await watcher._record(name, "prod", kind, resolution, "P2", "ImagePullBackOff", "s", [], None, incident="i", repeat=repeat, **kw)
    await record("escalated", workload=("Deployment", "web"))
    first = watcher.history[0]
    assert first["workload"] == {"kind": "Deployment", "name": "web"}
    first["recovery"] = {"state": "recovered", "at": 5.0, "detail": "d"}
    await record("escalated", workload=("Deployment", "web"), repeat=True)
    assert len(watcher.history) == 2 and "recovery" not in watcher.history[0], "a relapse is its own row; the recovered one stays"
    await record("escalated", workload=("Deployment", "web"), repeat=True)
    assert len(watcher.history) == 2, "still broken: the same row"

    # Kinds the sweep can't judge: the watcher's own all-clear settles the earlier rows.
    for ended, want in ({}, "recovered"), ({"gone": True}, "gone"):
        watcher.history.clear()
        await record("escalated", "Certificate", name="tls"); await record("escalated", "Certificate", name="other")
        await record("resolved", "Certificate", name="tls", **ended)
        assert [(h["pod"], (h.get("recovery") or {}).get("state")) for h in watcher.history] == [("tls", None), ("other", None), ("tls", want)]
    # For pods, one good moment isn't recovery (a crash loop is briefly healthy): only the sweep decides.
    watcher.history.clear()
    await record("escalated"); await record("resolved")
    assert "recovery" not in watcher.history[1]

    # Saved and restored with the rest of the history; rows from an older version load too.
    watcher.history.clear()
    old = row(workload="legacy")
    dump, load, _ = state._sections["history"]
    load(json.loads(json.dumps([first, old])))
    assert watcher.history[0]["recovery"]["at"] == 5.0 and "workload" not in watcher.history[1]
    json.dumps(dump())
    watcher.history.clear()


async def test_diagnosis_only_rows_know_their_workload():
    from models import L1Resolution, Severity
    from types import SimpleNamespace as NS
    async def runbook(**kw):
        assert kw["deployment"] is None, "diagnosis only: L1 must not get a workload to act on"
        return NS(resolution=L1Resolution.ESCALATED, severity=Severity.P2, failure_class="ImagePullBackOff", summary="s", remediations=[], proposed_fix=None)
    async def owner(*_a): return "Deployment", "web"
    saved = watcher.ENABLE_REMEDIATION, watcher.run_l1_runbook, obs.resolve_owning_workload, watcher._is_unhealthy, watcher._signature
    watcher.ENABLE_REMEDIATION, watcher.run_l1_runbook, obs.resolve_owning_workload = False, runbook, owner
    watcher._is_unhealthy, watcher._signature = lambda *_a: True, lambda *_a: "x"
    try:
        watcher.history.clear()
        await watcher._handle_pod_event(NS(metadata=NS(name="web-1", namespace="prod")))
        assert watcher.history[0]["workload"] == {"kind": "Deployment", "name": "web"}
    finally:
        watcher.ENABLE_REMEDIATION, watcher.run_l1_runbook, obs.resolve_owning_workload, watcher._is_unhealthy, watcher._signature = saved
        watcher.history.clear(); watcher._memory.clear()


async def test_single_replica_rollout_is_not_healthy():
    """1 replica: the old pod keeps serving while the new one can't start, so ready == desired says nothing."""
    def dep(**status):
        async def get(*_a):
            return 0, {"items": [{"kind": "Deployment", "metadata": {"name": "web", "namespace": "prod"}, "spec": {"replicas": 1},
                                  "status": {"readyReplicas": 1, "updatedReplicas": 1, "availableReplicas": 1, **status}}]}, ""
        return get
    real = obs._kubectl_json
    try:
        obs._kubectl_json = dep(replicas=2, unavailableReplicas=1)
        assert (await obs.get_cluster_workloads())["items"][0]["health"] == "warn"
        obs._kubectl_json = dep(replicas=1)
        assert (await obs.get_cluster_workloads())["items"][0]["health"] == "ok"
    finally:
        obs._kubectl_json = real


async def test_sweep_marks_recovery():
    """The watcher's own sweep does the marking, and a failure in it doesn't stop the sweep."""
    async def workloads(): return wl()
    async def nodes(): return NODES
    async def jobs(*_a, **_kw): return []
    saved = obs.get_cluster_workloads, obs.get_cluster_nodes, obs.get_failed_jobs, watcher._start_background_checks, recovery.update
    obs.get_cluster_workloads, obs.get_cluster_nodes, obs.get_failed_jobs, watcher._start_background_checks = workloads, nodes, jobs, lambda *_a: None
    try:
        recovery.forget(); watcher.history.clear(); watcher.history.append(row())
        await watcher._sweep_once()
        recovery._since = {k: (s, t - W) for k, (s, t) in recovery._since.items()}
        await watcher._sweep_once()
        assert watcher.history[0]["recovery"]["state"] == "recovered"
        assert abs(watcher.history[0]["recovery"]["at"] - (time.time() - W)) < 5
        async def boom(*_a, **_kw): raise RuntimeError("x")
        recovery.update = boom
        await watcher._sweep_once()
    finally:
        obs.get_cluster_workloads, obs.get_cluster_nodes, obs.get_failed_jobs, watcher._start_background_checks, recovery.update = saved
        watcher.history.clear()


async def test_recovery_is_announced_once():
    """The channel that heard "escalated" also hears that it's over, whoever fixed it."""
    sent = []
    async def post(entry, remediations): sent.append((entry["resolution"], entry["pod"], entry["summary"]))
    async def workloads(): return wl()
    async def nodes(): return NODES
    async def jobs(*_a, **_kw): return []
    saved = watcher._notify, obs.get_cluster_workloads, obs.get_cluster_nodes, obs.get_failed_jobs, watcher._start_background_checks
    watcher._notify = post
    obs.get_cluster_workloads, obs.get_cluster_nodes, obs.get_failed_jobs, watcher._start_background_checks = workloads, nodes, jobs, lambda *_a: None

    async def recover():
        await watcher._sweep_once()
        recovery._since = {k: (s, t - W) for k, (s, t) in recovery._since.items()}
        await watcher._sweep_once()
        await watcher._sweep_once()
        out = sent[:]
        sent.clear()
        return out

    async def fail(pod="web-1", resolution="escalated", owner=("Deployment", "web"), incident="prod/web/CrashLoopBackOff"):
        await watcher._record(pod, "prod", "Pod", resolution, "P2", "CrashLoopBackOff", "bad tag", [], None, incident=incident, workload=owner)

    try:
        recovery.forget(); watcher.history.clear(); watcher._notified.clear()
        # Two pods of one Deployment are one recovery.
        await fail("web-1"); await fail("web-2")
        assert [s[0] for s in sent] == ["escalated"]
        sent.clear()
        out = await recover()
        assert len(out) == 1 and out[0][0] == "recovered" and "deployment/web is healthy" in out[0][2], out
        # A relapse is news right away, and so is its recovery.
        await fail()
        assert [s[0] for s in sent] == ["escalated"], sent
        sent.clear()
        assert [s[0] for s in await recover()] == ["recovered"]
        # Nobody was told about it, or already heard it's resolved: nothing to take back.
        await fail(resolution="waiting", incident="prod/web/ImagePullBackOff")
        await fail(incident="prod/web/OOMKilled"); watcher._notified["prod/web/OOMKilled"] = ("resolved", time.time())
        sent.clear()
        assert await recover() == []
        # Rows from before this version don't say which incident they were.
        watcher.history.clear(); watcher.history.append(row())
        assert await recover() == []
        # A deleted pod isn't a recovery.
        pods()
        await fail("solo", owner=None, incident="prod/solo/CrashLoopBackOff")
        sent.clear()
        assert await recover() == []
        assert watcher.history[0]["recovery"]["state"] == "gone"
    finally:
        watcher._notify, obs.get_cluster_workloads, obs.get_cluster_nodes, obs.get_failed_jobs, watcher._start_background_checks = saved
        watcher.history.clear(); watcher._notified.clear(); recovery.forget()

    text = watcher._notification({**row(), "resolution": "recovered", "summary": "deployment/web is healthy"}, [])["text"]
    assert text.startswith("✅ *RECOVERED*") and "prod/web-1" in text, text


if __name__ == "__main__":
    for t in (test_workload_pod, test_bare_and_legacy_pods, test_other_kinds, test_watcher_rows,
              test_diagnosis_only_rows_know_their_workload,
              test_single_replica_rollout_is_not_healthy, test_sweep_marks_recovery, test_recovery_is_announced_once):
        asyncio.run(t())
    print("recovery ok")
