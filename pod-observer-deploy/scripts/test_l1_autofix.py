"""
Self-checks for L1 auto-fix logic: remediation budgets, the absolute memory
ceiling, bad-deploy rollback decisions, stuck-Terminating / Pending detection in
the watcher, StatefulSet/DaemonSet remediation, Evicted cleanup, config-error
and init-container handling, failure classification, GitOps awareness, shadow
mode, notifications, parallel incident handling, remediation scope, state
persistence across restarts, and redaction of everything sent to Claude.
No cluster needed. Kubectl-facing functions are stubbed.

    python test_l1_autofix.py
"""

import asyncio
import json
import os
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS

os.environ.setdefault("REMEDIATION_MODE", "enforce")     # these checks exercise real fixes (shadow is tested explicitly)
os.environ["KUBECONFIG"] = os.devnull                      # a check that forgets a stub must never reach a real cluster
import l1_runbook as l1
import pod_observer as obs
import remediators as rem
import watcher
from models import ContainerStatus, ContainerTerminatedState, ContainerWaitingState, PodStatus, RemediationResult

NOW = time.time()
_real_generate_l2_actions = l1._generate_l2_actions     # later tests stub it; the redaction test needs the real one
_real_diagnose_crash, _real_get_pod_logs, _real_kubectl = obs.diagnose_crash, obs.get_pod_logs, obs._kubectl


_real_get_pod_status, _real_restart_pod = obs.get_pod_status, rem.restart_pod
_real_config_check, _real_pods_blocked = obs.diagnose_container_config_error, l1._pods_blocked
_real_get_metadata, _real_get_gitops_manager = obs.get_metadata, obs.get_gitops_manager


async def _no_gitops(*_a, **_kw):
    return None
obs.get_gitops_manager = _no_gitops      # individual tests opt in to GitOps-managed workloads


async def _no_metadata(*_a, **_kw):
    return {}
obs.get_metadata = _no_metadata          # no opt-out labels unless a test sets them


async def _ready_node(*_a):
    return {"exists": True, "ready": True, "not_ready_s": 0.0, "reason": "KubeletReady"}
obs.get_node_state = _ready_node          # nodes are healthy unless a test says otherwise


async def _no_config_changes(*_a, **_kw):
    return []
obs.recent_config_changes = _no_config_changes


async def _none_found(*_a, **_kw):
    return []
watcher._start_background_checks = lambda *_a: None        # tested on their own in test_background_checks
_real_siblings, _real_claims, _real_external_secrets = obs.ready_siblings, obs.pod_claims, obs.external_secrets_for
obs.ready_siblings = obs.pod_claims = obs.external_secrets_for = _none_found      # tests that need them set them


def iso(minutes_ago: float) -> str:
    return (datetime.fromtimestamp(NOW, timezone.utc) - timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


def pod_status(name="api-new-abc12", waiting=None, oom_restarts=0, deleting=None, ready=False, phase="Running", reason=None,
               message=None, init=None, terminated=None, started=None, ready_since=None, finalizers=None, labels=None,
               pull_secrets=None):
    cs = ContainerStatus(
        name="api", ready=ready, restart_count=oom_restarts, image="reg/api:2", state="waiting" if waiting else "running",
        waiting=ContainerWaitingState(reason=waiting, message=message) if waiting else None,
        last_state=ContainerTerminatedState(exit_code=137, reason="OOMKilled") if oom_restarts else None,
        terminated=ContainerTerminatedState(exit_code=137 if terminated == "OOMKilled" else 1, reason=terminated) if terminated else None,
        started_at=started,
    )
    return PodStatus(pod=name, namespace="prod", phase=phase, ready=ready, container_statuses=[cs],
                     init_container_statuses=init or [], deletion_timestamp=deleting, reason=reason, node="node-b",
                     ready_since=ready_since, finalizers=finalizers or [], labels=labels or {},
                     image_pull_secrets=pull_secrets or [])


def rollout(new_age=5, prev_age=600, prev_ready=0, stuck=False):
    return {
        "progress_reason": "ProgressDeadlineExceeded" if stuck else "ReplicaSetUpdated",
        "progress_message": "ReplicaSet api-new has timed out progressing." if stuck else None,
        "replicasets": [
            {"name": "api-new", "revision": 8, "created": iso(new_age), "replicas": 3, "ready": 0, "images": ["reg/api:2"]},
            {"name": "api-old", "revision": 7, "created": iso(prev_age), "replicas": 0, "ready": prev_ready, "images": ["reg/api:1"]},
        ],
    }


def test_budgets():
    rem._auto_actions.clear()
    for _ in range(rem.BUDGET_PER_WORKLOAD):
        assert rem.budget_check("prod/api", NOW) is None
        rem.budget_record("prod/api", NOW)
    assert "prod/api" in rem.budget_check("prod/api", NOW)
    assert rem.budget_check("prod/web", NOW) is None                      # other workloads unaffected
    assert rem.budget_check("prod/api", NOW + 3601) is None              # hour window expires
    rem._auto_actions.clear()
    for i in range(rem.BUDGET_CLUSTER):
        rem.budget_record(f"prod/w{i}", NOW)
    assert "cluster-wide" in rem.budget_check("prod/fresh", NOW)
    rem._auto_actions.clear()


def test_rollback_decision():
    crash = pod_status(waiting="CrashLoopBackOff")
    ok, why = l1.rollback_decision(rollout(), "api-new-abc12", crash, NOW)
    assert ok and "revision 7" in why, why
    assert l1.rollback_decision(rollout(), "api-new-abc12", pod_status(waiting="ImagePullBackOff"), NOW)[0]
    assert l1.rollback_decision(rollout(), "api-new-abc12", pod_status(oom_restarts=3), NOW)[0]
    # outside the window / ping-pong guard (a rollback reuses an old ReplicaSet)
    assert not l1.rollback_decision(rollout(new_age=120), "api-new-abc12", crash, NOW)[0]
    # pod from the old revision
    assert not l1.rollback_decision(rollout(), "api-old-zz999", crash, NOW)[0]
    # only not-ready (normal during any rollout). Leave it alone
    assert not l1.rollback_decision(rollout(), "api-new-abc12", pod_status(), NOW)[0]
    # stuck rollout rolls back even without a hard failure on this pod
    assert l1.rollback_decision(rollout(stuck=True), "api-old-zz999", pod_status(), NOW)[0]
    # previous revision not a known-good target (no ready pods, only briefly live)
    assert not l1.rollback_decision(rollout(prev_age=8), "api-new-abc12", crash, NOW)[0]
    assert l1.rollback_decision(rollout(prev_age=8, prev_ready=2), "api-new-abc12", crash, NOW)[0]
    # nothing to roll back to
    one = rollout(); one["replicasets"] = one["replicasets"][:1]
    assert not l1.rollback_decision(one, "api-new-abc12", crash, NOW)[0]
    # same mutable tag in both revisions (re-pushed :prod + rollout restart): rollback can't restore the old build
    same = rollout()
    for rs in same["replicasets"]:
        rs["images"] = ["reg/api:prod"]
    ok, why = l1.rollback_decision(same, "api-new-abc12", crash, NOW)
    assert not ok and "mutable" in why and "reg/api:prod" in why, why
    for rs in same["replicasets"]:
        rs["images"] = ["reg/api:1.4.2"]       # same pinned version: a config-only change, still revertible
    assert l1.rollback_decision(same, "api-new-abc12", crash, NOW)[0]
    same["replicasets"][1]["images"] = ["reg/api:latest"]          # :prod -> :latest are different images: allowed
    same["replicasets"][0]["images"] = ["reg/api:prod"]
    assert l1.rollback_decision(same, "api-new-abc12", crash, NOW)[0]


async def test_memory_ceiling():
    patches = []

    def deployment(limit, originals=None):
        ann = {rem.ORIGINAL_LIMITS_ANNOTATION: json.dumps(originals)} if originals else {}
        return {"metadata": {"annotations": ann},
                "spec": {"template": {"spec": {"containers": [{"name": "api", "resources": {"limits": {"memory": limit}}}]}}}}

    async def fake_kubectl(*args):
        patches.append(json.loads(next(a for a in args if a.startswith("--patch="))[len("--patch="):]))
        return 0, "", ""

    rem._kubectl = fake_kubectl
    for limit, originals, want in [
        ("256Mi", None, "384Mi"),                 # first raise records the original
        ("800Mi", {"api": "256Mi"}, "1024Mi"),    # capped at 4× ORIGINAL, not 4× current
    ]:
        async def fake_json(*_a, d=deployment(limit, originals)):
            return 0, d, ""
        rem._kubectl_json = fake_json
        r = await rem.patch_memory_limit("api", "prod")
        assert r.success and want in r.message, r.message
        spec_limit = patches[-1]["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"]
        assert spec_limit == want
        assert json.loads(patches[-1]["metadata"]["annotations"][rem.ORIGINAL_LIMITS_ANNOTATION]) == {"api": "256Mi"}

    async def at_ceiling(*_a):
        return 0, deployment("1024Mi", {"api": "256Mi"}), ""
    rem._kubectl_json = at_ceiling
    r = await rem.patch_memory_limit("api", "prod")
    assert not r.success and "ceiling" in r.message, r.message
    r = await rem.patch_memory_limit("api", "prod", new_limit="2Gi")    # explicit human value isn't capped
    assert r.success


async def test_runbook_paths():
    calls = []

    async def fake_rollback(deployment, namespace, dry_run=False, **_kw):
        calls.append(("rollback", deployment))
        return RemediationResult(action="rollback_deployment", target=deployment, namespace=namespace, success=True, message="rolled back")

    async def healthy(*_a, **_kw):
        return True, "api-old-xyz is Running"

    async def no_events(*_a, **_kw):
        return []

    rem.rollback_deployment, rem.verify_workload_healthy = fake_rollback, healthy
    obs.get_namespace_events = no_events
    async def l2_actions(**_kw):
        return ["check it"]
    l1._generate_l2_actions = l2_actions

    # 1. Stuck Terminating is now detected (was unreachable dead code)
    async def terminating(*_a):
        return pod_status(deleting=iso(12), ready=True)
    obs.get_pod_status = terminating
    r = await l1.run_l1_runbook("api-new-abc12", "prod")
    assert r.resolution.value == "needs_human" and any("12 min" in st.finding for st in r.steps), [st.finding for st in r.steps]

    # 2. Bad deploy -> rolled back and resolved, before any pod restart
    async def crashing(*_a):
        return pod_status(waiting="CrashLoopBackOff")

    async def state(*_a):
        return rollout()
    obs.get_pod_status, obs.get_rollout_state = crashing, state
    rem._auto_actions.clear()
    r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
    assert r.resolution.value == "resolved" and calls == [("rollback", "api")], (r.summary, calls)
    assert [x.action for x in r.remediations] == ["rollback_deployment"]

    # 3. Budget spent -> escalates without touching the cluster
    for _ in range(rem.BUDGET_PER_WORKLOAD):
        rem.budget_record("prod/api")
    calls.clear()
    r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
    assert r.resolution.value == "escalated" and not calls and "budget" in r.summary, r.summary
    rem._auto_actions.clear()


def test_watcher_detection():
    now = datetime.fromtimestamp(NOW, timezone.utc)
    ago = lambda minutes: now - timedelta(minutes=minutes)

    def kpod(phase="Running", deleting=None, statuses=None, sched=None, init=None):
        conds = [NS(type="PodScheduled", status="False", last_transition_time=sched)] if sched else []
        return NS(metadata=NS(deletion_timestamp=deleting),
                  status=NS(phase=phase, container_statuses=statuses, init_container_statuses=init, conditions=conds))

    running_ok = [NS(state=NS(waiting=None, terminated=None), ready=True)]
    not_ready = [NS(state=NS(waiting=None, terminated=None), ready=False)]
    assert not watcher._is_unhealthy(kpod(statuses=running_ok), now)
    # normal shutdown (not-ready while terminating) is NOT an incident any more
    assert not watcher._is_unhealthy(kpod(deleting=ago(1), statuses=not_ready), now)
    assert watcher._is_unhealthy(kpod(deleting=ago(10), statuses=running_ok), now)          # stuck Terminating
    assert not watcher._is_unhealthy(kpod("Pending", sched=ago(0.5)), now)                  # brief Pending is normal
    assert watcher._is_unhealthy(kpod("Pending", sched=ago(5)), now)                        # stuck unscheduled
    assert watcher._is_unhealthy(kpod("Failed"), now)                                       # Evicted / Failed
    init_loop = [NS(state=NS(waiting=NS(reason="CrashLoopBackOff"), terminated=None), ready=False)]
    initializing = [NS(state=NS(waiting=NS(reason="PodInitializing"), terminated=None), ready=False)]
    assert watcher._is_unhealthy(kpod("Pending", statuses=initializing, init=init_loop), now)  # init crash loop


async def test_statefulset_and_evicted():
    calls = []

    async def fake_patch(deployment, namespace, increase_pct=50.0, dry_run=False, kind="deployment", **_kw):
        calls.append(("patch", kind, deployment))
        return RemediationResult(action="patch_memory_limit", target=deployment, namespace=namespace, success=True, message="256Mi -> 384Mi")

    async def verify(kind, name, namespace, timeout_s=120):
        calls.append(("verify", kind, name))
        return True, "db-0 is Running"

    async def no_rollout(deployment, namespace, kind="Deployment"):
        assert kind == "StatefulSet", kind           # StatefulSets get the bad-deploy check too (ControllerRevisions)
        return {"replicasets": []}                     # …but this one has no previous revision

    async def oom_crash(*_a):
        return pod_status(name="db-0", waiting="CrashLoopBackOff", oom_restarts=1)

    async def crash_diag(pod, namespace):
        from models import CrashDiagnosis, FailureClass
        return CrashDiagnosis(pod=pod, namespace=namespace, failure_class=FailureClass.OOM_KILLED, exit_code=137,
                              kill_reason="OOMKilled", restart_count=1, memory_limit="256Mi", memory_usage="250Mi")

    async def restart(pod, namespace, dry_run=False, **_kw):
        calls.append(("restart", pod))
        return RemediationResult(action="restart_pod", target=pod, namespace=namespace, success=True, message="deleted")

    rem.patch_memory_limit, rem.verify_workload_healthy, obs.get_rollout_state = fake_patch, verify, no_rollout
    rem.restart_pod = restart
    obs.get_pod_status, obs.diagnose_crash = oom_crash, crash_diag
    real_sleep = asyncio.sleep
    asyncio.sleep = lambda *_a, **_kw: real_sleep(0)   # skip the runbook's settle waits
    try:
        rem._auto_actions.clear()
        r = await l1.run_l1_runbook("db-0", "prod", deployment="db", kind="StatefulSet")
    finally:
        asyncio.sleep = real_sleep
    assert r.resolution.value == "resolved", r.summary
    # A StatefulSet never replaces a crash-looping pod itself, so the pod is deleted to pick up the new limit.
    assert calls == [("patch", "statefulset", "db"), ("restart", "db-0"), ("verify", "StatefulSet", "db")], calls

    # Evicted: resolved when a controller replaced it, escalated for a bare pod
    async def evicted(*_a):
        return pod_status(name="api-new-abc12", phase="Failed", reason="Evicted")

    async def pressure(*_a):
        from models import NodePressureCheck
        return NodePressureCheck(pod="p", namespace="prod", node="node-b", pressured=True, summary="node-b has MemoryPressure")

    obs.get_pod_status, obs.check_pod_node_pressure = evicted, pressure
    for owner, want in [(("Deployment", "api"), "resolved"), (None, "escalated")]:
        async def resolve(*_a, o=owner):
            return o
        obs.resolve_owning_workload = resolve
        r = await l1.run_l1_runbook("api-new-abc12", "prod")
        assert r.failure_class == "Evicted" and r.resolution.value == want, (r.failure_class, r.resolution, r.summary)
    rem._auto_actions.clear()


async def test_step4_handlers():
    """Classification fix, config errors, init containers, Evicted cleanup."""
    calls = []

    async def restart(pod, namespace, dry_run=False, **_kw):
        calls.append(("restart", pod))
        return RemediationResult(action="restart_pod", target=pod, namespace=namespace, success=True, message="deleted")

    async def verify(kind, name, namespace, timeout_s=120):
        return True, "healthy"

    async def delete_failed(pod, namespace, dry_run=False):
        calls.append(("delete_failed", pod))
        return RemediationResult(action="delete_failed_pod", target=pod, namespace=namespace, success=True, message="deleted")

    async def not_recent(*_a):                      # no bad-deploy rollback in these cases
        return {"replicasets": []}

    async def owner(*_a):
        return ("Deployment", "api")

    rem.restart_pod, rem.verify_workload_healthy, rem.delete_failed_pod = restart, verify, delete_failed
    obs.get_rollout_state, obs.resolve_owning_workload = not_recent, owner

    def with_status(st):
        async def f(*_a):
            return st
        obs.get_pod_status = f

    # 1. ImagePullBackOff pods are phase Pending. Must NOT be classified as a scheduling problem.
    async def no_events(*_a, **_kw):
        return []
    obs.get_pod_events = no_events
    with_status(pod_status(waiting="ImagePullBackOff", phase="Pending"))
    r = await l1.run_l1_runbook("api-new-abc12", "prod")
    assert r.failure_class == "ImagePullError", r.failure_class

    # 2. Config error: race (everything exists) -> restart; missing object or key -> escalate, no restart.
    from models import ConfigRefCheck
    def refs(missing):
        async def f(pod, namespace):
            return ConfigRefCheck(pod=pod, namespace=namespace, missing_refs=missing, present_refs=["configmap/app"],
                                  all_present=not missing, summary="checked")
        return f
    for missing, msg, want, restarted in [
        ([], None, "resolved", True),
        (["secret/db-creds"], 'secret "db-creds" not found', "escalated", False),
        ([], "couldn't find key DB_URL in ConfigMap prod/app", "escalated", False),
    ]:
        calls.clear(); rem._auto_actions.clear()
        obs.diagnose_container_config_error = refs(missing)
        with_status(pod_status(waiting="CreateContainerConfigError", phase="Pending", message=msg))
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert r.failure_class == "CreateContainerConfigError" and r.resolution.value == want, (r.failure_class, r.summary)
        assert bool(calls) == restarted, calls
        if missing:
            assert "secret/db-creds" in r.summary, r.summary

    # 3. Init container: dependency down -> escalate without restart; broken image -> P1; otherwise restart once.
    from models import CrashDiagnosis, FailureClass
    init_loop = [ContainerStatus(name="wait-db", ready=False, restart_count=4, image="busybox", state="waiting",
                                 waiting=ContainerWaitingState(reason="CrashLoopBackOff"))]
    for logs, exit_code, want, restarted in [
        (["nc: connect to db:5432 (tcp) failed: Connection refused"], 1, "escalated", False),
        (["exec /migrate: no such file"], 127, "escalated", False),
        (["migration lock busy, exiting"], 1, "resolved", True),
    ]:
        calls.clear(); rem._auto_actions.clear()
        async def diag(pod, namespace, l=logs, e=exit_code):
            return CrashDiagnosis(pod=pod, namespace=namespace, failure_class=FailureClass.INIT_FAILURE,
                                  exit_code=e, restart_count=4, previous_logs=l, summary="init failing")
        obs.diagnose_init_container_crash = diag
        with_status(pod_status(waiting="PodInitializing", phase="Pending", init=init_loop))
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert r.failure_class == "InitContainerFailure" and r.resolution.value == want, (r.failure_class, r.summary)
        assert bool(calls) == restarted, (logs, calls)
        if exit_code == 127:
            assert r.severity.value == "P1"

    # 4. Evicted: stale object deleted only when remediation is on (owning workload passed).
    async def pressure(*_a):
        from models import NodePressureCheck
        return NodePressureCheck(pod="p", namespace="prod", pressured=True, summary="MemoryPressure")
    obs.check_pod_node_pressure = pressure
    with_status(pod_status(phase="Failed", reason="Evicted"))
    for dep, deleted in [(None, False), ("api", True)]:
        calls.clear()
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment=dep)
        assert r.resolution.value == "resolved" and bool(calls) == deleted, (dep, calls, r.summary)
    rem._auto_actions.clear()


async def test_delete_failed_pod_refuses_running():
    import importlib
    real = importlib.reload(rem)          # earlier tests replaced module functions
    async def running(*_a):
        return 0, {"status": {"phase": "Running"}}, ""
    real._kubectl_json = running
    r = await real.delete_failed_pod("api-1", "prod")
    assert not r.success and "Refused" in r.message, r.message


def test_gitops_detection():
    assert obs.gitops_manager({"labels": {"argocd.argoproj.io/instance": "payments"}}) == "Argo CD app 'payments'"
    assert obs.gitops_manager({"annotations": {"argocd.argoproj.io/tracking-id": "payments:apps/Deployment:prod/api"}}) \
        == "Argo CD app 'payments'"
    assert obs.gitops_manager({"labels": {"kustomize.toolkit.fluxcd.io/name": "apps"}}) == "Flux Kustomization 'apps'"
    assert obs.gitops_manager({"labels": {"app": "api"}}) is None


async def test_gitops_shadow_and_isolation():
    calls = []

    async def rollback(deployment, namespace, dry_run=False, **_kw):
        calls.append(("rollback", dry_run))
        return RemediationResult(action="rollback_deployment", target=deployment, namespace=namespace, success=True, message="undo")

    async def restart(pod, namespace, dry_run=False, **_kw):
        calls.append(("restart", dry_run))
        return RemediationResult(action="restart_pod", target=pod, namespace=namespace, success=True, dry_run=dry_run,
                                 message="would delete pod" if dry_run else "deleted")

    async def healthy(*_a, **_kw):
        return True, "ok"

    async def crashing(*_a):
        return pod_status(waiting="CrashLoopBackOff")

    async def argo(*_a, **_kw):
        return "Argo CD app 'payments'"

    async def recent_bad_deploy(*_a):
        return rollout()

    async def old_deploy(*_a):
        return rollout(new_age=600)

    async def diag(pod, namespace):
        from models import CrashDiagnosis, FailureClass
        return CrashDiagnosis(pod=pod, namespace=namespace, failure_class=FailureClass.CRASH_LOOP, exit_code=1, restart_count=4)

    rem.rollback_deployment, rem.restart_pod, rem.verify_workload_healthy = rollback, restart, healthy
    obs.get_pod_status, obs.diagnose_crash = crashing, diag
    real_sleep = asyncio.sleep
    asyncio.sleep = lambda *_a, **_kw: real_sleep(0)
    try:
        # 1. GitOps: a bad deploy is NOT rolled back with kubectl. Escalated with the Git-side fix.
        obs.get_gitops_manager, obs.get_rollout_state = argo, recent_bad_deploy
        rem._auto_actions.clear()
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert not calls and r.resolution.value == "escalated", (calls, r.summary)
        assert "Argo CD app 'payments'" in r.summary and "argocd app rollback" in r.summary, r.summary

        # 2. GitOps still allows pod-level fixes (restart isn't a spec change).
        obs.get_rollout_state = old_deploy
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert calls == [("restart", False)] and r.resolution.value == "resolved", (calls, r.summary)

        # 3. Shadow mode: dry-run the first action, record it as proposed, change nothing.
        calls.clear(); rem._auto_actions.clear()
        obs.get_gitops_manager = _no_gitops
        l1.REMEDIATION_MODE = "shadow"
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert calls == [("restart", True)], calls
        assert r.resolution.value == "proposed" and "would have run restart_pod" in r.summary, r.summary
        assert r.escalation_packet is None
        obs.get_rollout_state = recent_bad_deploy
        calls.clear()
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert calls == [("rollback", True)] and r.resolution.value == "proposed", (calls, r.summary)

        # 4. Concurrent runs keep their own step numbering (ContextVar, not a global).
        results = await asyncio.gather(*(l1.run_l1_runbook("api-new-abc12", "prod", deployment="api") for _ in range(3)))
        for res in results:
            assert [st.step_num for st in res.steps] == list(range(1, len(res.steps) + 1)), [st.step_num for st in res.steps]
    finally:
        asyncio.sleep = real_sleep
        l1.REMEDIATION_MODE = "enforce"
        rem._auto_actions.clear()


def test_watcher_dedupe_and_notify():
    m = watcher._PodMemory(signature="s1", last_triggered=0.0)
    assert not watcher._should_rediagnose(m, "s1", 10)                         # within cooldown
    assert watcher._should_rediagnose(m, "s1", watcher.COOLDOWN_S + 1)        # cooldown over, still broken
    assert watcher._should_rediagnose(m, "s2", 10)                             # failure changed
    m.resolution = "escalated"
    assert not watcher._should_rediagnose(m, "s1", watcher.COOLDOWN_S + 1)    # escalated & unchanged: stay quiet
    assert watcher._should_rediagnose(m, "s1", watcher.REDIAGNOSE_AFTER_S + 1)

    watcher._notified.clear()
    assert not watcher._should_notify("i", "resolved", False, 0)               # was already healthy: not news
    assert watcher._should_notify("i", "escalated", False, 0)
    assert not watcher._should_notify("i", "escalated", False, 60)             # repeat suppressed
    assert watcher._should_notify("i", "escalated", False, watcher.NOTIFY_REPEAT_S + 1)
    assert watcher._should_notify("i", "resolved", False, watcher.NOTIFY_REPEAT_S + 2)   # recovery is news
    assert watcher._should_notify("j", "resolved", True, 0)                    # L1 fixed something

    entry = {"pod": "api-1", "namespace": "prod", "resolution": "escalated", "severity": "P1",
             "failure_class": "CrashLoopBackOff", "summary": "bad deploy", "detected_at": 0}
    res = NS(remediations=[RemediationResult(action="rollback_deployment", target="api", namespace="prod", success=True, message="")])
    watcher.NOTIFY_WEBHOOK_URL, watcher.DASHBOARD_URL = "https://hooks.slack.com/services/x", "https://po.example.com"
    slack = watcher._notification(entry, res.remediations)
    assert set(slack) == {"text"} and "rollback_deployment -> ok" in slack["text"] and "#pod=prod/api-1" in slack["text"], slack
    watcher.NOTIFY_WEBHOOK_URL = "https://ops.example.com/hook"
    generic = watcher._notification(entry, res.remediations)
    assert generic["event"]["pod"] == "api-1" and generic["event"]["actions"] == ["rollback_deployment -> ok"]
    watcher.NOTIFY_WEBHOOK_URL = watcher.DASHBOARD_URL = ""
    watcher._notified.clear()


async def test_watcher_parallel_and_per_workload():
    running, peak, per_wl_peak, runs = {}, [0], {}, []

    async def fake_runbook(pod, namespace, deployment=None, kind="Deployment", **_kw):
        runs.append(pod)
        running[pod] = deployment
        peak[0] = max(peak[0], len(running))
        same = sum(1 for d in running.values() if d == deployment)
        per_wl_peak[deployment] = max(per_wl_peak.get(deployment, 0), same)
        await asyncio.sleep(0.05)
        del running[pod]
        return NS(resolution=NS(value="escalated"), severity=NS(value="P2"), failure_class="CrashLoopBackOff",
                  summary="x", remediations=[], proposed_fix=None)

    async def owner(pod, namespace):
        return ("Deployment", pod.split("-")[0])     # api-1, api-2 -> api ; web-1 -> web ; db-1 -> db

    def kpod(name):
        crash = [NS(name="c", state=NS(waiting=NS(reason="CrashLoopBackOff"), terminated=None), ready=False, restart_count=3)]
        return NS(metadata=NS(name=name, namespace="prod", deletion_timestamp=None, labels=None, annotations=None),
                  status=NS(phase="Running", container_statuses=crash, init_container_statuses=None, conditions=[]))

    watcher.run_l1_runbook, watcher.obs.resolve_owning_workload = fake_runbook, owner
    watcher.ENABLE_REMEDIATION = True
    watcher._memory.clear(); watcher.history.clear()
    await asyncio.gather(*(watcher._handle_pod_event(kpod(n)) for n in ["api-1", "api-2", "web-1", "db-1", "api-1"]))
    assert sorted(runs) == ["api-1", "api-2", "db-1", "web-1"], runs      # duplicate api-1 event dropped
    assert peak[0] >= 2, peak                                                # different workloads run in parallel
    assert per_wl_peak["api"] == 1, per_wl_peak                              # same workload never concurrent
    assert watcher._memory["prod/api-1"].resolution == "escalated"
    watcher._memory.clear(); watcher.history.clear()

    # Escalated only because of an opt-out: quiet while it stands, back as soon as it's lifted.
    scope = ["namespace prod is labelled pod-observer.io/auto-remediate=\"false\""]
    async def fake_scope(pod, workload):
        return scope[0]
    real_scope, watcher.remediation_scope = watcher.remediation_scope, fake_scope
    runs.clear()
    await watcher._handle_pod_event(kpod("api-1"))
    assert runs == ["api-1"] and watcher._memory["prod/api-1"].held
    await watcher._handle_pod_event(kpod("api-1"))
    assert runs == ["api-1"], runs                                           # still opted out: no re-run
    scope[0] = None
    await watcher._handle_pod_event(kpod("api-1"))
    assert runs == ["api-1", "api-1"], runs                                  # lifted: re-diagnosed right away
    assert not watcher._memory["prod/api-1"].held
    await watcher._handle_pod_event(kpod("api-1"))
    assert runs == ["api-1", "api-1"], runs                                  # and normal dedupe resumes
    watcher._load_memory({"old": ["s", 0.0, "escalated"]})                   # pre-`held` state still loads
    assert not watcher._memory["old"].held
    watcher.remediation_scope = real_scope
    watcher._memory.clear(); watcher.history.clear()


async def test_remediation_scope():
    def kpod(ns="prod", labels=None):
        return NS(metadata=NS(namespace=ns, labels=labels or {}, annotations={}))

    metas = {}
    async def meta(kind, name, namespace=None):
        return metas.get((kind, name), {})
    obs.get_metadata = meta
    watcher.SCOPE_INCLUDE, watcher.SCOPE_EXCLUDE = set(), {"kube-system"}
    wl = ("Deployment", "api")

    assert await watcher.remediation_scope(kpod(), wl) is None
    assert "excluded" in await watcher.remediation_scope(kpod("kube-system"), wl)
    watcher.SCOPE_INCLUDE = {"staging"}
    assert "includeNamespaces" in await watcher.remediation_scope(kpod(), wl)
    watcher.SCOPE_INCLUDE = set()
    assert "the pod" in await watcher.remediation_scope(kpod(labels={obs.OPT_OUT_KEY: "false"}), wl)
    metas[("Deployment", "api")] = {"annotations": {obs.OPT_OUT_KEY: "False"}}
    assert "deployment/api" in await watcher.remediation_scope(kpod(), wl)
    metas.clear(); metas[("namespace", "prod")] = {"labels": {obs.OPT_OUT_KEY: "false"}}
    assert "namespace prod" in await watcher.remediation_scope(kpod(), wl)
    metas.clear()

    # Labels that can't be read are not "no opt-out": L1 keeps its hands off until they can be.
    replies = {}
    async def kubectl(*args, **_kw):
        return replies.get(args[1], (0, '{"metadata": {}}', ""))
    real_kubectl = obs._kubectl
    obs._kubectl, obs.get_metadata, obs.get_gitops_manager = kubectl, _real_get_metadata, _real_get_gitops_manager
    try:
        assert await watcher.remediation_scope(kpod(), wl) is None
        for kind in ("deployment", "namespace"):
            replies = {kind: (124, "", "timed out after 60s")}
            assert "couldn't read" in (await watcher.remediation_scope(kpod(), wl) or ""), kind
        replies = {"deployment": (1, "", 'Error from server (NotFound): deployments.apps "api" not found')}
        assert await watcher.remediation_scope(kpod(), wl) is None              # gone is an answer
        replies = {"deployment": (124, "", "timed out")}
        assert await obs.get_gitops_manager("Deployment", "api", "prod") is None      # the dashboard just shows nothing
        obs._kubectl = real_kubectl
        async def unread(*_a, strict=False):
            raise obs.Unreadable("couldn't read deployment/api: timed out")
        async def bad_deploy(*_a):
            return rollout(new_age=600, prev_ready=1)
        acted = []
        async def rollback(**kw):
            acted.append(kw)
            return RemediationResult(action="rollback_deployment", target="api", namespace="prod", success=True, message="")
        real = obs.get_pod_status, obs.get_rollout_state, rem.rollback_deployment
        obs.get_gitops_manager, obs.get_rollout_state, rem.rollback_deployment = unread, bad_deploy, rollback
        async def crashing(*_a):
            return pod_status(waiting="CrashLoopBackOff")
        obs.get_pod_status = crashing
        try:
            r1 = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
            r2 = await l1.run_workload_runbook("Deployment", "api", "prod", "stuck", remediate=True)
        finally:
            obs.get_pod_status, obs.get_rollout_state, rem.rollback_deployment = real

        # Nor is an unreadable pod "not Ready", or its config "all there".
        deleted = []
        async def flaky(*args, **_kw):
            deleted.append(args) if args[0] == "delete" else None
            return (124, "", "timed out") if args[0] == "get" else (0, "", "")
        real = obs._kubectl, rem._kubectl, obs.get_pod_status, rem.get_pod_status, obs.resolve_owning_workload, obs.check_pod_node_pressure
        obs._kubectl = rem._kubectl = flaky
        obs.get_pod_status = rem.get_pod_status = _real_get_pod_status
        try:
            r = await _real_restart_pod("api-1", "prod", require_not_ready=True)
            assert not r.success and "can't tell" in r.message and not deleted, (r, deleted)
            assert not (await _real_config_check("api-1", "prod")).all_present, "unreadable pod, so its refs are unknown"
            # An evicted pod whose workload an engineer is changing: left for later, not a crash.
            async def owner(*_a):
                return ("Deployment", "api")
            async def pressure(*_a):
                return NS(summary="ok", model_dump=dict)
            obs.resolve_owning_workload, obs.check_pod_node_pressure = owner, pressure
            rem.changing["prod/api"] = "An engineer"
            assert "engineer" in (await l1._handle_evicted("api-1", "prod", "api", "Deployment", [], [], NS(node="n", reason="Evicted")))[2]
            # api-gateway's stuck pod doesn't mean api's new pods are blocked (L1 would revert a good memory limit).
            async def pending(*_a, **_kw):
                return [NS(name="api-gateway-5c6d7-abcde", phase="Pending")]
            async def unscheduled(*_a):
                return NS(conditions={"PodScheduled": "False"})
            async def gateway(*_a):
                return ("StatefulSet", "api-gateway")
            real_pods, obs.get_namespace_pods, obs.get_pod_status = obs.get_namespace_pods, pending, unscheduled
            try:
                obs.resolve_owning_workload = gateway
                assert await _real_pods_blocked("api", "prod", "StatefulSet") is None
                async def own(*_a):
                    return ("StatefulSet", "api")
                obs.resolve_owning_workload = own
                assert "can't be scheduled" in await _real_pods_blocked("api", "prod", "StatefulSet")
            finally:
                obs.get_namespace_pods = real_pods
        finally:
            rem.changing.clear()
            obs._kubectl, rem._kubectl, obs.get_pod_status, rem.get_pod_status, obs.resolve_owning_workload, obs.check_pod_node_pressure = real
        for r in (r1, r2):
            assert not acted and not r.remediations and "couldn't read deployment/api" in r.summary, (acted, r.summary)
    finally:
        obs._kubectl, obs.get_metadata, obs.get_gitops_manager = real_kubectl, meta, _no_gitops
    metas[("namespace", "prod")] = {"labels": {obs.OPT_OUT_KEY: "false"}}
    metas.clear()
    assert await watcher.remediation_scope(kpod(labels={obs.OPT_OUT_KEY: "true"}), wl) is None   # only "false" opts out

    # Out of scope -> diagnosed, never fixed.
    calls = []
    async def restart(pod, namespace, dry_run=False, **_kw):
        calls.append(pod)
        return RemediationResult(action="restart_pod", target=pod, namespace=namespace, success=True, message="x")
    async def crashing(*_a):
        return pod_status(waiting="CrashLoopBackOff")
    async def old(*_a):
        return rollout(new_age=600)
    rem.restart_pod, obs.get_pod_status, obs.get_rollout_state = restart, crashing, old
    real_sleep = asyncio.sleep
    asyncio.sleep = lambda *_a, **_kw: real_sleep(0)
    try:
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api", scope_reason="namespace prod is excluded")
    finally:
        asyncio.sleep = real_sleep
    assert not calls and r.resolution.value == "escalated", (calls, r.summary)
    assert any(st.action == "check_scope" for st in r.steps)
    watcher.SCOPE_EXCLUDE = {"kube-system", "kube-public", "kube-node-lease"}


async def test_state_survives_restart():
    import api  # noqa: F401  # registers the action-log section
    import state
    store, writes = {}, []

    async def fake_get(*args):
        return (0, {"data": dict(store)}, "") if store else (1, {}, 'configmaps "pod-observer-state" not found (NotFound)')

    async def fake_apply(data):
        writes.append(data)
        store.clear(); store.update(data)
        return 0, ""

    state._kubectl_json, state._apply = fake_get, fake_apply
    state.NAMESPACE, state._last_saved = "pod-observer", ""
    rem._auto_actions.clear(); watcher.history.clear(); watcher._memory.clear(); watcher._notified.clear(); rem.action_log.clear()

    now = time.time()
    rem.budget_record("prod/api", now - 7200)                 # older than the budget window
    rem.budget_record("prod/api", now - 60)
    watcher.history.appendleft({"pod": "api-1", "namespace": "prod", "resolution": "escalated"})
    watcher._memory["prod/api-1"] = watcher._PodMemory("sig", now - 30, "escalated")
    watcher._notified["prod/api/CrashLoopBackOff"] = ("escalated", now - 30)
    rem.action_log.appendleft({"at": now, "action": "restart_pod", "request": {}, "result": {"success": True}})

    await state.load_all()                                    # first start: nothing to restore
    await state.flush()
    assert len(writes) == 1 and set(store) == {"actions", "budget", "history", "incidents", "l2", "notified", "pause"}, sorted(store)
    await state.flush()
    assert len(writes) == 1                                   # unchanged -> no write

    # "Restart": wipe memory, reload from the ConfigMap.
    rem._auto_actions.clear(); watcher.history.clear(); watcher._memory.clear(); watcher._notified.clear(); rem.action_log.clear()
    await state.load_all()
    assert [w for _, w in rem._auto_actions] == ["prod/api"] and len(rem._auto_actions) == 1   # stale entry dropped
    assert watcher.history[0]["pod"] == "api-1"
    assert watcher._memory["prod/api-1"].resolution == "escalated"
    assert not watcher._should_rediagnose(watcher._memory["prod/api-1"], "sig", now)          # still suppressed after restart
    assert watcher._notified["prod/api/CrashLoopBackOff"][0] == "escalated"
    assert rem.action_log[0]["action"] == "restart_pod"
    assert watcher.status()["state"]["persisted"] is True

    # Oversized state is refused rather than breaking the ConfigMap.
    rem.budget_record("prod/web", now)
    real_max, state.MAX_BYTES = state.MAX_BYTES, 10
    await state.flush()
    assert len(writes) == 1 and "over the" in state.status()["last_error"]
    state.MAX_BYTES = real_max

    # No namespace (local dev) -> in-memory only, never touches kubectl.
    state.NAMESPACE = ""
    await state.flush()
    assert len(writes) == 1
    rem._auto_actions.clear(); watcher.history.clear(); watcher._memory.clear(); watcher._notified.clear(); rem.action_log.clear()


SECRETS = ["hunter2", "s3cr3t", "abc123def456", "alice@example.com", "4111 1111 1111 1111",
           "ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789ab", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N"]
LEAKY_LOGS = [
    "boot: DB_PASSWORD=hunter2 dsn=postgres://app:s3cr3t@db:5432/app",
    'config loaded {"api_key": "abc123def456"}',
    "payment failed for alice@example.com card 4111 1111 1111 1111",
    "git clone with token ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789ab",
    "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N",
]


def test_redact_patterns():
    import redact
    out = redact.redact("\n".join(LEAKY_LOGS))
    assert not [x for x in SECRETS if x in out], out
    # JSON inside a JSON log line, an escaped quote in the value, and a line cut off before the closing quote
    nested = json.dumps({"msg": json.dumps({"password": "hunter2 x", "user": "bob"})})
    for leak in [nested, json.dumps(nested), json.dumps({"password": 'a"hunter2'}), '{"password": "hunter2 x']:
        assert "hunter2" not in redact.redact(leak), redact.redact(leak)
    assert "bob" in redact.redact(nested), "only the secret goes"
    # ordinary Kubernetes text must survive untouched
    for keep in ["reg/api@sha256:abcdef0123", "exit 137", "2026-09-28T10:00:00Z", "restarts=7",
                 "order 1234567890123", "10.0.0.5:8080", "OOMKilled"]:
        assert redact.redact(keep) == keep, (keep, redact.redact(keep))


async def test_nothing_sensitive_reaches_claude():
    import k8s_tools
    import redact
    sent, timeouts = [], []

    class FakeClaude:
        def __init__(self, api_key=None, timeout=600, **_kw):
            timeouts.append(timeout)
            self.api_key = "test"
            self.messages = self
        async def create(self, **kw):
            sent.append(kw["messages"][0]["content"])
            return NS(content=[NS(text="1. check the pod")], stop_reason="end_turn")

    l1.anthropic.AsyncAnthropic = FakeClaude
    evidence = {"previous_logs": LEAKY_LOGS, "events": [{"message": "pulled by alice@example.com"}]}
    summary = f"CrashLoopBackOff. Last log lines: {' | '.join(LEAKY_LOGS[-3:])}"
    tool_result = {"pod": "api-1", "lines": LEAKY_LOGS, "summary": f"Last log lines: {LEAKY_LOGS[0]}"}

    async def outbound():
        sent.clear()
        await _real_generate_l2_actions(pod="api-1", namespace="prod", failure_class="CrashLoopBackOff", summary=summary,
                                        evidence=evidence, steps=[], remediations=[], api_key="k")
        sent.append(k8s_tools.tool_result_block("t1", tool_result)["content"])
        return sent[:]

    for payload in await outbound():                              # logs on: sent, but scrubbed
        assert not [x for x in SECRETS if x in payload], payload
    assert max(timeouts) <= 30, "a slow Claude call would hold one of the watcher's slots"
    import orchestrator                                            # "Ask Claude": the SDK's default is 10 minutes, twice over
    timeouts.clear()
    await orchestrator.find_issue("api-1", "prod", api_key="k")
    assert timeouts and max(timeouts) <= 120, timeouts
    assert "boot:" in (await outbound())[0]                        # ...and non-secret log text still goes through

    redact.SEND_LOGS = False                                       # logs off: no log line leaves, not even in summaries
    try:
        for payload in await outbound():
            assert not [x for x in SECRETS if x in payload], payload
            assert "boot:" not in payload and "git clone" not in payload and "payment failed" not in payload, payload
        assert "log content withheld" in sent[-1], sent[-1]            # tool payload is JSON (\u2014-escaped)
    finally:
        redact.SEND_LOGS = True


async def test_e2e_findings():
    """Regressions for what the first real-cluster run exposed."""
    # 1. A container that was JUST OOMKilled (current state terminated, no last_state yet) is OOM, not a probe failure.
    async def just_oomed(*_a):
        return pod_status(terminated="OOMKilled")
    async def diag(pod, namespace):
        from models import CrashDiagnosis, FailureClass
        return CrashDiagnosis(pod=pod, namespace=namespace, failure_class=FailureClass.OOM_KILLED, exit_code=137,
                              kill_reason="OOMKilled", restart_count=0)
    async def old(*_a):
        return rollout(new_age=600)
    obs.get_pod_status, obs.diagnose_crash, obs.get_rollout_state = just_oomed, diag, old
    r = await l1.run_l1_runbook("api-new-abc12", "prod")
    assert r.failure_class == "OOMKilled", r.failure_class

    # 2. Automatic actions are audited the moment they happen (and dry-runs aren't).
    rem.action_log.clear(); rem._auto_actions.clear()
    async def act(dry):
        return RemediationResult(action="restart_pod", target="api-1", namespace="prod", success=True, dry_run=dry, message="ok")
    await l1._auto("restart_pod", "prod/api", [], [], act)
    assert rem.action_log[0]["actor"] == "L1 (automatic)" and rem.action_log[0]["action"] == "restart_pod"
    rem.audit("restart_pod", RemediationResult(action="restart_pod", target="x", namespace="prod", success=True, dry_run=True, message=""), "dashboard")
    assert len(rem.action_log) == 1
    rem.action_log.clear(); rem._auto_actions.clear()

    # 3. Signatures ignore equivalent-state flips and restart counts.
    def cs(waiting=None, terminated=None, last=None, ready=False, restarts=0):
        term = lambda r: NS(reason=r) if r else None
        return NS(name="app", ready=ready, restart_count=restarts,
                  state=NS(waiting=NS(reason=waiting) if waiting else None, terminated=term(terminated)),
                  last_state=NS(terminated=term(last)))
    def kpod(c):
        return NS(metadata=NS(deletion_timestamp=None), status=NS(phase="Running", container_statuses=[c], init_container_statuses=None))
    sig = lambda c: watcher._signature(kpod(c))
    assert sig(cs(waiting="ErrImagePull")) == sig(cs(waiting="ImagePullBackOff"))
    assert sig(cs(waiting="CrashLoopBackOff", last="Error", restarts=3)) == sig(cs(terminated="Error", restarts=4)) \
        == sig(cs(last="Error", restarts=5))                    # running-but-not-ready between crashes
    assert sig(cs(terminated="OOMKilled")) == sig(cs(waiting="CrashLoopBackOff", last="OOMKilled"))
    assert sig(cs(waiting="CrashLoopBackOff")) != sig(cs(waiting="ImagePullBackOff"))    # a different failure IS new

    # 4. Starting pods are briefly not-ready. Only diagnose once that lasts.
    from datetime import datetime, timedelta, timezone as tz
    now = datetime.now(tz.utc)
    def starting(for_s):
        return NS(metadata=NS(deletion_timestamp=None),
                  status=NS(phase="Running", init_container_statuses=None,
                            container_statuses=[NS(state=NS(waiting=None, terminated=None), ready=False)],
                            conditions=[NS(type="Ready", status="False", last_transition_time=now - timedelta(seconds=for_s))]))
    assert not watcher._is_unhealthy(starting(30), now)
    assert watcher._is_unhealthy(starting(watcher.NOT_READY_AFTER_S + 30), now)

    # 5. Out-of-scope summaries say so up front.
    async def pulling(*_a):
        return pod_status(waiting="ImagePullBackOff", phase="Pending")
    async def no_events(*_a, **_kw):
        return []
    obs.get_pod_status, obs.get_pod_events = pulling, no_events
    r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api", scope_reason='deployment/api is labelled x="false"')
    assert r.summary.startswith("Diagnose only. Auto-remediation is off"), r.summary


async def test_round2_autofix():
    """Guardrails, dead-node fixes, hung pods, ContainerCreating, smarter crash / pull handling, approvals."""
    import importlib
    from models import (CrashDiagnosis, FailureClass, K8sEvent, EventType, ContainerCreatingStatus, ResourceUsage,
                        ContainerResources, ResourceRequest, DeploymentConditionStatus, QuotaStatus)
    importlib.reload(rem)                                   # earlier tests replaced its functions
    real_sleep = asyncio.sleep
    asyncio.sleep = lambda *_a, **_kw: real_sleep(0)
    calls = []

    def rr(action, target="x", ok=True, dry=False, msg="ok"):
        return RemediationResult(action=action, target=target, namespace="prod", success=ok, dry_run=dry, message=msg)

    def ev(msg, reason="Unhealthy", typ="Warning"):
        return K8sEvent(type=EventType(typ), reason=reason, message=msg)

    try:
        # ---------- 1a. memory-patch pre-flight: quota and node size ----------
        def deploy_json(limit="256Mi", replicas=3):
            return {"metadata": {"annotations": {}}, "spec": {"replicas": replicas, "template": {"spec": {"containers": [
                {"name": "api", "resources": {"limits": {"memory": limit}}}]}}}}
        def kjson(quota_hard="1Gi", quota_used="900Mi", node_mem="16Gi"):
            async def f(*a):
                if a[:2] == ("get", "resourcequota"):
                    return 0, {"items": [{"metadata": {"name": "compute"},
                                          "status": {"hard": {"limits.memory": quota_hard}, "used": {"limits.memory": quota_used}}}]}, ""
                if a[:2] == ("get", "nodes"):
                    return 0, {"items": [{"status": {"allocatable": {"memory": node_mem}}}]}, ""
                return 0, deploy_json(), ""
            return f
        async def kubectl_ok(*a):
            calls.append(a[:2])
            return 0, "", ""
        rem._kubectl = kubectl_ok
        rem._kubectl_json = kjson()
        r = await rem.patch_memory_limit("api", "prod")
        assert not r.success and "ResourceQuota compute" in r.message, r.message       # 384Mi×3 − 256Mi×3 over quota
        rem._kubectl_json = kjson(quota_hard="4Gi")
        assert (await rem.patch_memory_limit("api", "prod")).success
        rem._kubectl_json = kjson(quota_hard="4Gi", node_mem="300Mi")
        r = await rem.patch_memory_limit("api", "prod")
        assert not r.success and "any node" in r.message, r.message

        # ---------- 1b. restart pre-flight: never restart a Ready pod automatically ----------
        async def ready_pod(*_a):
            return pod_status(ready=True)
        rem.get_pod_status = ready_pod
        r = await rem.restart_pod("api-1", "prod", require_not_ready=True)
        assert not r.success and "Ready" in r.message, r.message
        assert (await rem.restart_pod("api-1", "prod")).success          # a human may still choose to

        # ---------- 1c. OOM: a patch that leaves pods blocked is reverted ----------
        async def oom_diag(pod, namespace):
            return CrashDiagnosis(pod=pod, namespace=namespace, failure_class=FailureClass.OOM_KILLED, exit_code=137,
                                  kill_reason="OOMKilled", restart_count=3, memory_limit="256Mi")
        async def patch(deployment, namespace, increase_pct=50.0, new_limit=None, dry_run=False, kind="deployment", **_kw):
            calls.append(("patch", new_limit))
            return rr("patch_memory_limit", deployment, msg=f"-> {new_limit or '384Mi'}")
        async def unhealthy(*_a, **_kw):
            return False, "not ready"
        async def blocked(*_a):
            return "exceeded quota: compute"
        async def oomed(*_a):
            return pod_status(terminated="OOMKilled")
        async def old(*_a, **_kw):
            return rollout(new_age=600)
        obs.diagnose_crash, obs.get_pod_status, obs.get_rollout_state = oom_diag, oomed, old
        rem.patch_memory_limit, rem.verify_workload_healthy, l1._pods_blocked = patch, unhealthy, blocked
        calls.clear(); rem._auto_actions.clear(); rem.action_log.clear()
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert calls == [("patch", None), ("patch", "256Mi")], calls
        assert r.resolution.value == "escalated" and "reverted" in r.summary, r.summary
        assert [a["actor"] for a in rem.action_log] == ["L1 (automatic revert)", "L1 (automatic)"]

        # ---------- 2. stuck Terminating: force-delete only when the node is LOST ----------
        async def force_delete(pod, namespace, dry_run=False, force=False):
            calls.append(("force_delete", pod))
            return rr("delete_stuck_pod", pod)
        async def healthy(*_a, **_kw):
            return True, "replacement Running"
        rem.delete_stuck_pod, rem.verify_workload_healthy = force_delete, healthy
        for node, finalizers, want, deleted in [
            ({"exists": True, "ready": False, "not_ready_s": 900, "reason": "NodeStatusUnknown"}, None, "resolved", True),
            ({"exists": False, "ready": False, "not_ready_s": float("inf"), "reason": "gone"}, None, "resolved", True),
            ({"exists": True, "ready": True, "not_ready_s": 0, "reason": ""}, None, "needs_human", False),
            ({"exists": True, "ready": None, "not_ready_s": 0, "reason": "unknown: timeout"}, None, "needs_human", False),
            ({"exists": True, "ready": False, "not_ready_s": 60, "reason": ""}, None, "needs_human", False),     # not lost yet
            ({"exists": True, "ready": False, "not_ready_s": 900, "reason": ""}, ["example.com/x"], "needs_human", False),
        ]:
            calls.clear(); rem._auto_actions.clear()
            async def node_state(*_a, n=node):
                return n
            async def terminating(*_a, f=finalizers):
                return pod_status(deleting=iso(12), finalizers=f)
            obs.get_node_state, obs.get_pod_status = node_state, terminating
            r = await l1.run_l1_runbook("db-0", "prod", deployment="db", kind="StatefulSet")
            assert r.resolution.value == want and bool(calls) == deleted, (node, finalizers, r.summary, calls)
        obs.get_node_state = _ready_node

        # ---------- 3. hung (was Ready) -> restart; never-Ready / 5xx / CPU-pegged -> no restart ----------
        async def restart(pod, namespace, dry_run=False, **_kw):
            calls.append(("restart", pod))
            return rr("restart_pod", pod)
        rem.restart_pod = restart
        pegged = ResourceUsage(pod="p", namespace="prod", containers=[ContainerResources(
            container="app", limits=ResourceRequest(cpu="500m"), cpu_usage="498m")])
        calm = ResourceUsage(pod="p", namespace="prod", containers=[ContainerResources(
            container="app", limits=ResourceRequest(cpu="500m"), cpu_usage="20m")])
        for events, ready_since, usage, want, restarted in [
            ([ev("Readiness probe failed: context deadline exceeded")], iso(3), calm, "resolved", True),      # hung
            ([ev("Readiness probe failed: connection refused")], iso(11), calm, "escalated", False),          # never Ready
            ([ev("Readiness probe failed: HTTP probe failed with statuscode: 503")], iso(3), calm, "escalated", False),
            ([ev("Readiness probe failed: context deadline exceeded")], iso(3), pegged, "needs_human", False),
        ]:
            calls.clear(); rem._auto_actions.clear()
            async def st(*_a, rs=ready_since):
                return pod_status(started=iso(10), ready_since=rs)
            async def evs(*_a, e=events):
                return e
            async def use(*_a, u=usage):
                return u
            async def no_hpa(kind, name, namespace):
                return False
            async def conds(*_a):
                return DeploymentConditionStatus(deployment="api", namespace="prod", replicas_desired=2)
            obs.get_pod_status, obs.get_pod_events, obs.get_pod_resource_usage = st, evs, use
            obs.has_hpa, obs.get_deployment_conditions = no_hpa, conds
            r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
            assert r.resolution.value == want and bool(calls) == restarted, (events, r.summary, calls)
            if usage is pegged:
                assert r.proposed_fix["action"] == "scale_replicas" and r.proposed_fix["params"]["replicas"] == 3, r.proposed_fix

        # ---------- 4. ContainerCreating: Multi-Attach held by a pod on a lost node ----------
        async def creating(*_a):
            return pod_status(waiting="ContainerCreating", phase="Pending")
        async def cc_diag(pod, namespace):
            return ContainerCreatingStatus(pod=pod, namespace=namespace, stuck_seconds=400, likely_cause="volume_attach",
                                           adverse_events=[ev('Multi-Attach error for volume "pv-1" Volume is already '
                                                              'exclusively attached to one node', reason="FailedAttachVolume")])
        async def holders(pv):
            return [{"namespace": "prod", "name": "db-0-old", "node": "node-dead", "deleting": True}]
        async def dead(name):
            return {"exists": True, "ready": False, "not_ready_s": 900, "reason": "NodeStatusUnknown"}
        obs.get_pod_status, obs.diagnose_stuck_container_creating = creating, cc_diag
        obs.pods_using_pv, obs.get_node_state = holders, dead
        calls.clear(); rem._auto_actions.clear()
        r = await l1.run_l1_runbook("db-0", "prod", deployment="db", kind="StatefulSet")
        assert r.failure_class == "ContainerCreatingStuck" and calls == [("force_delete", "db-0-old")], (r.summary, calls)
        assert r.resolution.value == "resolved", r.summary
        obs.get_node_state = _ready_node

        # ---------- 5a. crash from a dependency -> no restart; liveness kills -> propose startup probe ----------
        for logs, events, want, fix in [
            (["dial tcp 10.0.0.9:5432: connect: connection refused"], [], "escalated", None),
            (["starting up..."], [ev("Liveness probe failed: timeout"), ev("Container app failed liveness probe, will be restarted",
                                                                          reason="Killing", typ="Normal")], "needs_human", "patch_startup_probe"),
        ]:
            calls.clear(); rem._auto_actions.clear()
            async def diag(pod, namespace, l=logs, e=events):
                # a liveness kill is SIGKILL (exit 137); an app crash here exits 1
                return CrashDiagnosis(pod=pod, namespace=namespace, failure_class=FailureClass.CRASH_LOOP,
                                      exit_code=137 if e else 1, restart_count=4, previous_logs=l, recent_events=e)
            async def looping(*_a):
                return pod_status(waiting="CrashLoopBackOff", oom_restarts=0)
            obs.diagnose_crash, obs.get_pod_status = diag, looping
            r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
            assert r.resolution.value == want and not calls, (r.summary, calls)
            assert (r.proposed_fix or {}).get("action") == fix, r.proposed_fix

        # ---------- 5b. registry auth -> precise escalation, no restart ----------
        async def pulling(*_a):
            return pod_status(waiting="ImagePullBackOff", phase="Pending", pull_secrets=["regcred"])
        async def auth_events(*_a):
            return [ev("Failed to pull image: pull access denied, unauthorized: authentication required", reason="Failed")]
        async def secrets(names, namespace):
            return {n: "missing" for n in names}
        obs.get_pod_status, obs.get_pod_events, obs.secrets_exist = pulling, auth_events, secrets
        calls.clear()
        r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
        assert r.severity.value == "P1" and "regcred (missing)" in r.summary and not calls, r.summary

        # ---------- 5c. StatefulSet revisions match by controller-revision-hash ----------
        sts_state = {"replicasets": [
            {"name": "db-7c9f", "revision": 4, "created": iso(5), "replicas": 0, "ready": 0, "images": ["pg:16.3"]},
            {"name": "db-5b1a", "revision": 3, "created": iso(600), "replicas": 0, "ready": 0, "images": ["pg:16.2"]}]}
        crash = pod_status(name="db-0", waiting="CrashLoopBackOff", labels={"controller-revision-hash": "db-7c9f"})
        assert l1.rollback_decision(sts_state, "db-0", crash, NOW)[0]
        other = pod_status(name="db-0", waiting="CrashLoopBackOff", labels={"controller-revision-hash": "db-5b1a"})
        assert not l1.rollback_decision(sts_state, "db-0", other, NOW)[0]
        ds_hash = pod_status(name="agent-x1", waiting="CrashLoopBackOff", labels={"controller-revision-hash": "7c9f"})
        ds_state = {"replicasets": [dict(sts_state["replicasets"][0], name="agent-7c9f"), dict(sts_state["replicasets"][1], name="agent-5b1a")]}
        assert l1.rollback_decision(ds_state, "agent-x1", ds_hash, NOW)[0]            # DaemonSet: hash without the name

        # ---------- 5d. workload-level: pods can't be created ----------
        assert not l1.rollback_decision(rollout(), None, None, NOW)[0]                # no pod, not stuck -> nothing to do
        failing = dict(rollout(), replica_failure='pods "api-x" is forbidden: exceeded quota: compute')
        assert l1.rollback_decision(failing, None, None, NOW)[0]
        async def failing_state(*_a, **_kw):
            return failing
        async def rollback(deployment, namespace, dry_run=False, **_kw):
            calls.append(("rollback", deployment))
            return rr("rollback_deployment", deployment)
        async def quota(namespace):
            return QuotaStatus(namespace=namespace, exceeded=["compute/limits.memory: 8Gi/8Gi"])
        obs.get_rollout_state, rem.rollback_deployment, obs.get_resourcequota_status = failing_state, rollback, quota
        calls.clear(); rem._auto_actions.clear()
        r = await l1.run_workload_runbook("Deployment", "api", "prod", "exceeded quota")
        assert calls == [("rollback", "api")] and r.resolution.value == "resolved", (r.summary, calls)
        obs.get_rollout_state = old
        r = await l1.run_workload_runbook("Deployment", "api", "prod", "exceeded quota")
        assert r.resolution.value == "escalated" and "compute/limits.memory" in r.summary, r.summary
    finally:
        asyncio.sleep = real_sleep
        rem._auto_actions.clear(); rem.action_log.clear()


async def test_round2_watcher_and_api():
    from datetime import datetime, timedelta, timezone as tz
    now = datetime.now(tz.utc)

    # Maintenance windows: cluster-wide pause, and pause-until annotations.
    watcher.clear_pause()
    assert await watcher.scope_reason("prod", "Deployment", "api") is None
    watcher.set_pause(30, "db migration")
    assert "paused cluster-wide" in await watcher.scope_reason("prod", "Deployment", "api")
    watcher.clear_pause()
    later = (now + timedelta(hours=1)).isoformat()
    async def meta(kind, name, namespace=None):
        return {"annotations": {obs.PAUSE_KEY: later}} if kind == "namespace" else {}
    obs.get_metadata = meta
    assert "maintenance window" in await watcher.scope_reason("prod", "Deployment", "api")
    async def expired(kind, name, namespace=None):
        return {"annotations": {obs.PAUSE_KEY: (now - timedelta(hours=1)).isoformat()}}
    obs.get_metadata = expired
    assert await watcher.scope_reason("prod", "Deployment", "api") is None
    obs.get_metadata = _no_metadata

    # Stuck ContainerCreating triggers only after CREATING_AFTER_S from scheduling.
    def creating(for_s):
        return NS(metadata=NS(deletion_timestamp=None), status=NS(
            phase="Pending", init_container_statuses=None,
            container_statuses=[NS(state=NS(waiting=NS(reason="ContainerCreating"), terminated=None), ready=False)],
            conditions=[NS(type="PodScheduled", status="True", last_transition_time=now - timedelta(seconds=for_s))]))
    assert not watcher._is_unhealthy(creating(60), now)
    assert watcher._is_unhealthy(creating(watcher.CREATING_AFTER_S + 60), now)

    # The sweep: a workload that can't create pods, a failed Job, a lost node. Each recorded once.
    async def workloads():
        return {"items": [{"kind": "Deployment", "name": "api", "namespace": "prod", "replica_failure": "exceeded quota",
                           "stuck": False, "message": None}]}
    async def jobs(**_kw):
        return [{"namespace": "prod", "name": "backup-1", "reason": "BackoffLimitExceeded", "message": "Job has reached the "
                 "specified backoff limit", "cronjob": "backup", "failed_at": "2026-09-28T10:00:00Z"}]
    async def nodes():
        return {"items": [{"name": "node-3", "ready": False, "unschedulable": False}]}
    async def lost(name):
        return {"exists": True, "ready": False, "not_ready_s": 900, "reason": "NodeStatusUnknown"}
    ran = []
    async def wl_runbook(kind, name, namespace, problem, **_kw):
        ran.append((kind, name, problem))
        return NS(resolution=NS(value="escalated"), severity=NS(value="P2"), failure_class="WorkloadFailure",
                  summary=f"{kind}/{name}: {problem}", remediations=[], proposed_fix=None)
    obs.get_cluster_workloads, obs.get_failed_jobs, obs.get_cluster_nodes, obs.get_node_state = workloads, jobs, nodes, lost
    watcher.run_workload_runbook = wl_runbook
    watcher._memory.clear(); watcher.history.clear()
    watcher.CORDON_BAD_NODES = False                                      # off: a lost node needs approval
    await watcher._sweep_once()
    await asyncio.gather(*watcher._workload_tasks)
    await watcher._sweep_once()                                           # unchanged -> deduped
    assert ran == [("Deployment", "api", "exceeded quota")], ran
    kinds = sorted(h["kind"] for h in watcher.history)
    assert kinds == ["Deployment", "Job", "Node"], kinds
    node_entry = next(h for h in watcher.history if h["kind"] == "Node")
    assert node_entry["proposed_fix"]["action"] == "cordon_node" and node_entry["resolution"] == "needs_human"
    watcher.CORDON_BAD_NODES = True
    obs.get_node_state = _ready_node

    # API: pause endpoints, cordon needs a node, needs-attention keeps non-pod incidents.
    import api
    from fastapi.testclient import TestClient
    client = TestClient(api.app, base_url="http://localhost")
    assert client.post("/pause", json={"minutes": 45, "reason": "upgrade"}).json()["active"] is True
    assert client.get("/pause").json()["reason"] == "upgrade"
    assert client.delete("/pause").json()["active"] is False
    assert client.post("/pause", json={"minutes": 0}).status_code == 400
    assert client.post("/fix/cordon_node", json={"namespace": ""}).status_code == 400
    items = client.get("/watch/needs-attention").json()["items"]
    assert {"Job", "Node", "Deployment"} <= {i.get("kind") for i in items}, items
    watcher._memory.clear(); watcher.history.clear()


async def test_unretrievable_previous_logs():
    """Found on a real cluster: the Docker runtime answers `logs --previous` with exit 0 and
    'unable to retrieve container logs …'. That must not be read as the app's output."""
    from models import ResourceUsage
    async def kubectl(*args):
        if args[0] == "logs" and "--previous" in args:
            return 0, "unable to retrieve container logs for docker://55ce24c17bb9", ""
        if args[0] == "logs":
            return 0, "dial tcp 10.96.0.99:5432: connect: connection refused", ""
        return 1, "", "unexpected"
    async def crashing(*_a):
        return pod_status(waiting="CrashLoopBackOff", terminated=None)
    async def no_events(*_a, **_kw):
        return []
    async def usage(*_a):
        return ResourceUsage(pod="p", namespace="prod")
    obs._kubectl, obs.get_pod_logs, obs.get_pod_status = kubectl, _real_get_pod_logs, crashing
    obs.get_pod_events, obs.get_pod_resource_usage = no_events, usage
    try:
        prev = await obs.get_pod_logs("dep-crash-1", "prod", previous=True)
        assert prev.lines[0].startswith("[error]"), prev.lines
        d = await _real_diagnose_crash("dep-crash-1", "prod")
        assert d.previous_logs == ["dial tcp 10.96.0.99:5432: connect: connection refused"], d.previous_logs
    finally:
        obs._kubectl = _real_kubectl


async def test_infra_gaps():
    """kubectl deadline, state trimming, watcher self-health (/health + notification)."""
    import os, stat, tempfile
    from pathlib import Path
    import api
    import state

    # 1. A hung kubectl is killed at its deadline; rollout status gets its own --timeout + 30 s.
    assert obs._deadline(("rollout", "status", "deploy/x", "--timeout=90s")) == 120
    assert obs._deadline(("get", "pods")) == obs.KUBECTL_TIMEOUT_S

    # An app may log bytes that aren't UTF-8 (Latin-1, binary): the rest of the line still reads.
    with tempfile.TemporaryDirectory() as d:
        fake, path = Path(d) / "kubectl", os.environ["PATH"]
        fake.write_text("#!/bin/sh\nprintf 'caf\\351 failed\\n'\n")
        fake.chmod(0o755)
        os.environ["PATH"] = f"{d}:{path}"
        try:
            rc, out, _ = await _real_kubectl("logs", "p")
        finally:
            os.environ["PATH"] = path
        assert rc == 0 and out.startswith("caf") and out.endswith(" failed"), out

    # historySize was lowered: the newest incidents are the ones to keep (they are saved newest first).
    watcher.history.clear()
    state._sections["history"][1]([{"n": i} for i in range(watcher.HISTORY_MAX + 50)])
    assert watcher.history[0] == {"n": 0} and len(watcher.history) == watcher.HISTORY_MAX
    watcher.history.clear()
    api.TicketUpdate(id="n" * 63 + "/Deployment/" + "w" * 63 + "/CreateContainerConfigError")      # long names are valid
    d = tempfile.mkdtemp()
    fake = os.path.join(d, "kubectl")
    with open(fake, "w") as f:
        f.write("#!/bin/sh\nexec sleep 5\n")
    os.chmod(fake, os.stat(fake).st_mode | stat.S_IEXEC)
    path, limit = os.environ["PATH"], obs.KUBECTL_TIMEOUT_S
    os.environ["PATH"], obs.KUBECTL_TIMEOUT_S = f"{d}:{path}", 0.3
    try:
        t0 = time.monotonic()
        rc, _, err = await _real_kubectl("get", "pods")
        assert rc == 124 and "timed out" in err and time.monotonic() - t0 < 2, (rc, err)
    finally:
        os.environ["PATH"], obs.KUBECTL_TIMEOUT_S = path, limit

    # 2. Oversized state trims the oldest history instead of not saving; budgets are never trimmed.
    store = {}
    async def fake_apply(data):
        store.clear(); store.update(data)
        return 0, ""
    state._apply, state.NAMESPACE, state._last_saved = fake_apply, "pod-observer", ""
    rem._auto_actions.clear(); rem.action_log.clear(); watcher.history.clear()
    rem.budget_record("prod/api", time.time())
    for i in range(200):
        watcher.history.append({"pod": f"p{i}", "summary": "x" * 6000})     # ~1.2 MB: over the budget
    await state.flush()
    assert store and len(json.dumps(store, sort_keys=True)) <= state.MAX_BYTES, "not saved"
    assert 0 < len(watcher.history) < 200 and watcher.history[0]["pod"] == "p0", "oldest (right end) should go first"
    assert json.loads(store["budget"]) and state.status()["last_error"] is None
    watcher.history.clear()

    # 2b. Tickets with huge log lines still fit; if not, resolved ones go first, and open ones never do.
    import l2
    def ticket(i, line):
        return l2.record(NS(pod=f"a{i}-x", namespace="prod", failure_class="CrashLoopBackOff", resolution=NS(value="escalated"),
                            severity=NS(value="P1"), summary="Last log lines: " + "x" * line, remediations=[],
                            escalation_packet=NS(recommended_l2_actions=["y" * 200] * 6)), ("Deployment", f"a{i}"))
    l2.tickets.clear()
    for i in range(200):
        ticket(i, 5000)
    await state.flush()
    assert state.status()["last_error"] is None and len(json.loads(store["l2"])) == 200, state.status()
    limit_b, state.MAX_BYTES = state.MAX_BYTES, 200_000
    for i in range(150):
        l2.update(f"prod/Deployment/a{i}/CrashLoopBackOff", by="x", status="resolved")
    watcher.history.append({"pod": "p"})
    await state.flush()
    kept = json.loads(store["l2"])
    assert state.status()["last_error"] is None and 50 <= len(kept) < 200 and json.loads(store["history"]), (len(kept), state.status())
    assert sum(t["status"] == "open" for t in kept.values()) == 50
    state.MAX_BYTES = 1000                       # can't fit: reports it, doesn't spin, keeps the open tickets
    await asyncio.wait_for(state.flush(), 5)
    assert "Not saved" in state.status()["last_error"] and len(l2.tickets) == 50
    state.MAX_BYTES, state._status["last_error"] = limit_b, None
    for _ in range(80):
        l2.update("prod/Deployment/a199/CrashLoopBackOff", by="x", note="n")
    assert len(l2.tickets["prod/Deployment/a199/CrashLoopBackOff"]["notes"]) == l2.MAX_NOTES
    l2.tickets.clear(); watcher.history.clear()

    # 3. Watcher self-health: dead thread / stale stream -> /health 503 + one notification per transition.
    class T:
        def __init__(self, alive): self.alive = alive
        def is_alive(self): return self.alive
    real_thread, real_post, real_url = watcher._thread, watcher._post, watcher.NOTIFY_WEBHOOK_URL
    sent = []
    watcher._post, watcher.NOTIFY_WEBHOOK_URL, watcher._down = sent.append, "https://hooks.example/x", False
    enabled = api.WATCHER_ENABLED
    api.WATCHER_ENABLED = True
    try:
        now = time.time()
        watcher._thread = None
        assert watcher.problem() is None                                   # never started: not a failure
        watcher._thread = T(True)
        watcher.stats["stream_ok_at"] = now - 10
        assert watcher.problem(now) is None and (await api.health())["status"] == "ok"
        watcher.stats["stream_ok_at"] = now - watcher.STALE_AFTER_S - 5
        assert "no successful pod watch" in watcher.problem(now)
        assert (await api.health()).status_code == 503
        text = await api.prometheus_metrics()
        assert "pod_observer_watcher_up 0" in text and "# TYPE pod_observer_fixes_total counter" in text, text
        await watcher._check_self(); await watcher._check_self()
        assert len(sent) == 1 and "not watching" in sent[0]["text"], sent  # once, not every sweep
        watcher._thread = T(False)
        assert watcher.problem() == "the watch thread has exited"
        watcher._thread = T(True); watcher.stats["stream_ok_at"] = time.time()
        await watcher._check_self()
        assert len(sent) == 2 and "again" in sent[1]["text"]
        assert watcher.status()["problem"] is None
    finally:
        watcher._thread, watcher._post, watcher.NOTIFY_WEBHOOK_URL = real_thread, real_post, real_url
        api.WATCHER_ENABLED = enabled

    # 4. Every real fix is one JSON audit line on stdout; dry-runs aren't.
    import logging
    lines = []
    h = logging.Handler(); h.emit = lambda r: lines.append(r.getMessage())
    logging.getLogger("pod-observer.audit").addHandler(h)
    try:
        ok = RemediationResult(action="restart_pod", target="api-1", namespace="prod", success=True, message="ok")
        rem.audit("restart_pod", ok, actor="dashboard", request={"client": "127.0.0.1"})
        rem.audit("restart_pod", ok.model_copy(update={"dry_run": True}), actor="dashboard")
        assert len(lines) == 1, lines
        rec = json.loads(lines[0])
        assert rec["audit"] == "pod-observer" and rec["actor"] == "dashboard" and rec["request"]["client"] == "127.0.0.1"
    finally:
        logging.getLogger("pod-observer.audit").removeHandler(h)

    # 5. kubectl ↔ API server version skew is detected (supported = within one minor).
    real_json = obs._kubectl_json
    async def versions(client_minor, server_minor):
        async def fake(*_a):
            return 0, {"clientVersion": {"gitVersion": f"v1.{client_minor}.0", "minor": str(client_minor)},
                       "serverVersion": {"gitVersion": f"v1.{server_minor}.2", "minor": f"{server_minor}+"}}, ""
        obs._kubectl_json = fake
        obs.KUBECTL_VERSIONS.clear()
        return await obs.check_kubectl_version()
    try:
        assert (await versions(36, 35))["supported"] is True
        v = await versions(36, 30)
        assert v["supported"] is False and v["server"] == "v1.30.2", v
    finally:
        obs._kubectl_json = real_json
        obs.KUBECTL_VERSIONS.clear()


async def test_round3_safety():
    """Fail-closed mode, shared cluster views, kubectl concurrency cap, draining on shutdown."""
    import os, stat, tempfile
    import api

    # 1. Only an exact "enforce" applies fixes; unset or a typo means shadow.
    assert l1._remediation_mode("enforce") == "enforce" and l1._remediation_mode(" Enforce ") == "enforce"
    for raw in (None, "", "shadow", "enforced", "shadw", "true"):
        assert l1._remediation_mode(raw) == "shadow", raw

    # 2. Concurrent dashboard requests share one fetch; failures aren't cached; a real fix clears the views.
    api._views.clear()
    calls = []
    async def fetch():
        calls.append(1)
        await asyncio.sleep(0.05)
        return {"n": len(calls)}
    got = await asyncio.gather(*(api._shared("k", fetch) for _ in range(10)))
    assert len(calls) == 1 and all(g == {"n": 1} for g in got), (calls, got)
    assert await api._shared("k", fetch) == {"n": 1} and len(calls) == 1       # within the TTL
    async def broken():
        raise RuntimeError("apiserver down")
    try:
        await api._shared("b", broken)
        raise AssertionError("error swallowed")
    except RuntimeError:
        pass
    assert "b" not in api._views
    api._views.clear()

    # 3. No more than KUBECTL_MAX_CONCURRENT kubectl processes at once.
    d = tempfile.mkdtemp()
    fake = os.path.join(d, "kubectl")
    with open(fake, "w") as f:
        f.write("#!/bin/sh\nexec sleep 0.3\n")
    os.chmod(fake, os.stat(fake).st_mode | stat.S_IEXEC)
    path, slots = os.environ["PATH"], obs._KUBECTL_SLOTS
    os.environ["PATH"], obs._KUBECTL_SLOTS = f"{d}:{path}", asyncio.Semaphore(2)
    try:
        t0 = time.monotonic()
        await asyncio.gather(*(_real_kubectl("get", "pods") for _ in range(4)))
        assert time.monotonic() - t0 >= 0.55, "4 calls with 2 slots should take two rounds"
    finally:
        os.environ["PATH"], obs._KUBECTL_SLOTS = path, slots

    # 4. Shutdown stops new work but waits for what's in progress, up to the timeout.
    try:
        watcher._in_flight.add("prod/api-1")
        async def finish():
            await asyncio.sleep(0.3)
            watcher._in_flight.discard("prod/api-1")
        asyncio.ensure_future(finish())
        t0 = time.monotonic()
        await watcher.shutdown(5)
        assert 0.25 < time.monotonic() - t0 < 2 and not watcher._in_flight
        assert not watcher._claim("workload:prod/Deployment/api", "sig")          # nothing new once stopping
        watcher._in_flight.add("stuck")
        t0 = time.monotonic()
        await watcher.shutdown(0.3)                                             # gives up at the timeout
        assert time.monotonic() - t0 < 1
    finally:
        watcher._in_flight.clear()
        watcher._stop_event.clear()


async def test_api_hardening():
    """Security review fixes: flag-shaped names, /fix scope, server-side L1 scope, Host/Origin checks."""
    import api
    import k8s_tools
    from fastapi.testclient import TestClient
    calls = []
    async def kubectl(*args):
        calls.append(args)
        return 0, "", ""
    obs._kubectl = kubectl
    exclude, watcher.SCOPE_EXCLUDE = watcher.SCOPE_EXCLUDE, {"kube-system", "pod-observer"}
    client = TestClient(api.app, base_url="http://localhost")
    try:
        # 1. A name can never reach kubectl as a flag. From the API or from a Claude tool call.
        for body in ({"pod": "--all", "namespace": "prod"}, {"pod": "x", "namespace": "-A"}):
            r = client.post("/fix/restart_pod", json={**body, "dry_run": False})
            assert r.status_code == 422, r.text
        assert client.get("/cluster/describe", params={"kind": "pod", "name": "--server=https://evil"}).status_code == 422
        assert client.post("/observe/logs", params={"pod": "p", "container": "--all-containers"}).status_code == 422
        assert "error" in await k8s_tools.execute_tool("get_pod_logs", {"pod": "--all", "namespace": "prod"})
        assert calls == [], calls
        # A call Claude gets wrong is an error it can correct, not the end of the investigation.
        for name, args in (("get_pod_logs", {"namespace": "prod"}), ("get_pod_logs", {"pod": "a", "bogus": 1}), ("nope", {})):
            assert "error" in await k8s_tools.execute_tool(name, args), (name, args)

        # 2. /fix refuses excluded namespaces (kube-system, Pod Observer's own) even for a human.
        r = client.post("/fix/set_image", json={"namespace": "kube-system", "deployment": "kube-proxy",
                                                  "kind": "daemonset", "image": "evil/img", "dry_run": False})
        assert r.status_code == 403 and "excluded" in r.json()["detail"], r.text
        assert client.post("/fix/restart_pod", json={"namespace": "prod", "pod": "api-1"}).status_code == 200

        # 3. /l1/diagnose works out workload and scope itself; a caller-supplied deployment is ignored.
        seen = {}
        async def runbook(**kw):
            seen.update(kw)
            return l1.RunbookResult(pod=kw["pod"], namespace=kw["namespace"], resolution="needs_human",
                                    severity="P3", failure_class="Unknown", summary="")
        async def owner(pod, ns):
            return ("Deployment", "real")
        async def meta(*_a):
            return {}
        real = api.run_l1_runbook, obs.resolve_owning_workload, obs.get_metadata
        api.run_l1_runbook, obs.resolve_owning_workload, obs.get_metadata = runbook, owner, meta
        try:
            client.post("/l1/diagnose", json={"pod": "coredns-1", "namespace": "kube-system", "deployment": "other"})
            assert seen["deployment"] == "real" and "excluded" in seen["scope_reason"], seen
            client.post("/l1/diagnose", json={"pod": "api-1", "namespace": "prod"})
            assert seen["scope_reason"] is None and seen["kind"] == "Deployment", seen
            async def unread(*_a):
                raise obs.Unreadable("couldn't read pod/api-1: timed out")
            obs.get_metadata = unread
            client.post("/l1/diagnose", json={"pod": "api-1", "namespace": "prod"})
            assert "couldn't read" in seen["scope_reason"], seen
        finally:
            api.run_l1_runbook, obs.resolve_owning_workload, obs.get_metadata = real

        # 4. DNS rebinding (foreign Host) and CSRF (cross-site Origin on a write) are refused; probes still answer.
        assert client.get("/pause", headers={"host": "evil.example:8080"}).status_code == 403
        assert client.get("/pause", headers={"host": "evil.example/health?"}).status_code == 403      # a Host can't pose as an open path
        assert client.get("/health", headers={"host": "10.1.2.3:8080"}).status_code != 403
        for origin in ("http://evil.example", "null"):
            assert client.delete("/pause", headers={"origin": origin}).status_code == 403, origin
        assert client.delete("/pause", headers={"origin": "http://localhost:8080"}).status_code == 200
        assert client.delete("/pause").status_code == 200                      # curl / in-cluster callers send no Origin
    finally:
        obs._kubectl, watcher.SCOPE_EXCLUDE = _real_kubectl, exclude


async def test_review_fixes():
    """Whole-project review: verify the workload, patch the right container, no fixes or alarms on stale data."""
    import importlib
    import api
    import l2
    import redact
    import state
    from fastapi.testclient import TestClient
    from models import DeploymentConditionStatus, ContainerResources, ResourceRequest, ResourceUsage
    importlib.reload(rem)
    importlib.reload(obs)
    real_sleep = asyncio.sleep
    try:
        # 1. "Healthy" means every replica of THIS workload, on the new revision. One good sibling isn't enough.
        def wl(desired=3, ready=3, updated=3, total=3, gen=2, seen=2, paused=False):
            return {"metadata": {"generation": gen}, "spec": {"replicas": desired, "paused": paused},
                    "status": {"readyReplicas": ready, "updatedReplicas": updated, "replicas": total, "observedGeneration": seen}}
        ok = lambda kind="Deployment", **kw: rem._workload_ready(kind, wl(**kw))[0]
        assert ok() and ok(paused=True, updated=0)
        assert not ok(ready=2) and not ok(updated=1) and not ok(total=4) and not ok(seen=1) and not ok(desired=0, ready=0)
        assert ok("StatefulSet", updated=0) and not ok("StatefulSet", ready=2)
        ds = {"metadata": {"generation": 1}, "spec": {}, "status": {"desiredNumberScheduled": 2, "numberReady": 1, "observedGeneration": 1}}
        assert not rem._workload_ready("DaemonSet", ds)[0]
        asked = []
        async def one_down(*a):
            asked.append(a)
            return 0, wl(ready=2), ""
        rem._kubectl_json = one_down
        healthy, msg = await rem.verify_workload_healthy("Deployment", "api", "prod", timeout_s=0.05, poll_interval_s=0.02)
        assert not healthy and "2/3 ready" in msg and asked[0][:3] == ("get", "deployment", "api"), (msg, asked)

        # 2. The crash is diagnosed from the container that's failing, not the first one or a sidecar's old OOM.
        def cs(name, ready, last=None, waiting=None):
            return ContainerStatus(name=name, ready=ready, restart_count=1, image="x", state="running",
                                   waiting=ContainerWaitingState(reason=waiting) if waiting else None,
                                   last_state=ContainerTerminatedState(exit_code=137 if last == "OOMKilled" else 1, reason=last) if last else None)
        async def usage(*_a):
            return ResourceUsage(pod="p", namespace="prod", containers=[
                ContainerResources(container="proxy", limits=ResourceRequest(memory="64Mi")),
                ContainerResources(container="app", limits=ResourceRequest(memory="256Mi"))])
        async def no_events(*_a):
            return []
        logs_of = []
        async def logs(pod, namespace, container=None, previous=False, tail=100):
            logs_of.append(container)
            return NS(lines=["boom"])
        obs.get_pod_resource_usage, obs.get_pod_events, obs.get_pod_logs = usage, no_events, logs
        for statuses, want in [([cs("proxy", True), cs("app", False, "OOMKilled", "CrashLoopBackOff")], ("app", "OOMKilled", "256Mi")),
                               ([cs("app", False, "Error", "CrashLoopBackOff"), cs("proxy", True, "OOMKilled")], ("app", "CrashLoopBackOff", "256Mi"))]:
            async def status(*_a, c=statuses):
                return pod_status().model_copy(update={"container_statuses": c})
            obs.get_pod_status = status
            d = await obs.diagnose_crash("p", "prod")
            assert (d.container, d.failure_class.value, d.memory_limit) == want, d
        assert set(logs_of) == {"app"}, logs_of

        # 3. A pod that's gone is not an incident and says nothing about its workload's tickets.
        async def gone(pod, namespace):
            return PodStatus(pod=pod, namespace=namespace, phase="Unknown", failure_hint='kubectl error: Error from server (NotFound): pods "p" not found')
        obs.get_pod_status = gone
        l2.tickets["prod/api/X"] = {"id": "prod/api/X", "namespace": "prod", "workload": "api", "kind": "Deployment",
                                    "status": "open", "notes": [], "updated_at": 0}
        r = await l1.run_l1_runbook("p", "prod", deployment="api")
        assert r.failure_class == "PodGone" and l2.tickets.pop("prod/api/X")["status"] == "open", r

        # 4. "One more replica" is only proposed when that is more: not past the cap (20 -> 10!), unread, or with an HPA.
        async def hung(*_a):
            return pod_status(started=iso(10), ready_since=iso(3))
        async def pegged(*_a):
            return ResourceUsage(pod="p", namespace="prod", containers=[ContainerResources(
                container="app", limits=ResourceRequest(cpu="500m"), cpu_usage="499m")])
        async def old(*_a, **_kw):
            return rollout(new_age=600)
        obs.get_pod_status, obs.get_pod_resource_usage, obs.get_rollout_state = hung, pegged, old
        obs.get_gitops_manager = _no_gitops
        asyncio.sleep = lambda *_a, **_kw: real_sleep(0)
        for desired, hpa, want in [(2, False, 3), (20, False, None), (0, False, None), (2, True, None), (2, None, None)]:
            async def conds(*_a, n=desired):
                return DeploymentConditionStatus(deployment="api", namespace="prod", replicas_desired=n)
            async def has(*_a, h=hpa):
                return h
            obs.get_deployment_conditions, obs.has_hpa = conds, has
            r = await l1.run_l1_runbook("api-new-abc12", "prod", deployment="api")
            assert ((r.proposed_fix or {}).get("params") or {}).get("replicas") == want, (desired, hpa, r.proposed_fix)
        asyncio.sleep = real_sleep
        l2.tickets.clear()
        importlib.reload(obs)
        async def hpas(*_a):
            return 0, {"items": [{"metadata": {"name": "any-name"}, "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "api"}}}]}, ""
        obs._kubectl_json = hpas
        assert await obs.has_hpa("Deployment", "api", "prod") is True and await obs.has_hpa("Deployment", "web", "prod") is False

        # 5. Optional refs aren't missing, an API error isn't "missing", and new-style events have a time.
        refs = obs._config_refs({"containers": [{"env": [{"valueFrom": {"secretKeyRef": {"name": "opt", "optional": True}}}],
                                                 "envFrom": [{"configMapRef": {"name": "need"}}]}],
                                 "volumes": [{"secret": {"secretName": "vol"}}, {"configMap": {"name": "optvol", "optional": True}}]})
        assert refs == {("configmap", "need"), ("secret", "vol")}, refs
        async def pod_json(*_a):
            return 0, {"spec": {"containers": [{"envFrom": [{"configMapRef": {"name": "need"}}]}]}}, ""
        async def flaky(*_a):
            return 1, "", "Unable to connect to the server: net/http: TLS handshake timeout"
        obs._kubectl_json, obs._kubectl = pod_json, flaky
        c = await obs.diagnose_container_config_error("p", "prod")
        assert not c.missing_refs and c.unverified_refs == ["configmap/need"] and not c.all_present, c
        evs = obs._events_from_json([{"reason": "Old", "lastTimestamp": "2026-01-01T00:00:00Z"},
                                     {"reason": "New", "lastTimestamp": None, "eventTime": "2026-01-02T00:00:00.000000Z", "count": None}])
        assert [e.reason for e in evs] == ["New", "Old"] and evs[0].count == 1, evs
        seen = []
        async def tail(*a):
            seen.append(a)
            return 0, "", ""
        obs._kubectl = tail
        await obs.get_pod_logs("p", "prod", tail=-1)
        assert "--tail=1" in seen[0], seen

        # 6. kubectl failing is an error on the dashboard, never "0 unhealthy".
        async def down(*_a):
            return 1, {}, "connection refused"
        obs._kubectl_json = down
        api._views.clear()
        client = TestClient(api.app, base_url="http://localhost")
        for path in ("/watch/live", "/watch/containers"):
            r = client.get(path)
            assert r.status_code == 503 and "connection refused" in r.json()["detail"], (path, r.text)
        api._views.clear()

        # 7. A view slower than its TTL is still fetched once.
        calls = []
        async def slow():
            calls.append(1)
            await asyncio.sleep(0.1)
            return 1
        ttl, api.VIEW_TTL_S = api.VIEW_TTL_S, 0.01
        first = asyncio.ensure_future(api._shared("slow", slow))
        await asyncio.sleep(0.05)
        await asyncio.gather(first, api._shared("slow", slow))
        api.VIEW_TTL_S = ttl
        api._views.clear()
        assert len(calls) == 1, calls

        # 8. Unreadable saved state is never overwritten with an empty one.
        writes = []
        async def no_api(*_a):
            return 1, {}, "connection refused"
        async def apply(data):
            writes.append(data)
            return 0, ""
        real = state._kubectl_json, state._apply, state.LOAD_RETRY_S
        state._kubectl_json, state._apply, state.LOAD_RETRY_S, state.NAMESPACE, state._last_saved = no_api, apply, 0, "pod-observer", ""
        await state.load_all()
        await state.flush()
        assert not writes and "Not saving" in state.status()["last_error"], (writes, state.status())
        state._kubectl_json, state._apply, state.LOAD_RETRY_S = real
        state.NAMESPACE, state._load_failed = "", False
        state._status["last_error"] = None

        # 9. A deleted pod is forgotten, not diagnosed; pods queuing behind one workload don't starve the others.
        crash = [NS(name="c", state=NS(waiting=NS(reason="CrashLoopBackOff"), terminated=None), ready=False, restart_count=3)]
        kpod = lambda name: NS(metadata=NS(name=name, namespace="prod", deletion_timestamp=None, labels=None, annotations=None),
                               status=NS(phase="Failed", container_statuses=crash, init_container_statuses=None, conditions=[]))
        order = []
        async def runbook(pod, namespace, **_kw):
            order.append(pod)
            await asyncio.sleep(0.02)
            return NS(resolution=NS(value="escalated"), severity=NS(value="P2"), failure_class="CrashLoopBackOff",
                      summary="x", remediations=[], proposed_fix=None)
        async def owner(pod, namespace):
            return ("Deployment", pod.split("-")[0])
        async def in_scope(*_a):
            return None
        saved = watcher.run_l1_runbook, watcher.remediation_scope, watcher._slots
        watcher.run_l1_runbook, watcher.remediation_scope, watcher._slots = runbook, in_scope, asyncio.Semaphore(2)
        obs.resolve_owning_workload, watcher.ENABLE_REMEDIATION = owner, True
        watcher._memory.clear(); watcher.history.clear(); watcher._workload_locks.clear()
        watcher._memory["prod/api-9"] = watcher._PodMemory("sig", 0.0)
        await watcher._handle_pod_event(kpod("api-9"), deleted=True)
        assert not order and "prod/api-9" not in watcher._memory
        watcher._memory["prod/db-0"] = watcher._PodMemory("sig", 0.0)
        watcher._in_flight.add("prod/db-0")                                # L1 deleted it itself: still the same incident
        await watcher._handle_pod_event(kpod("db-0"), deleted=True)
        watcher._in_flight.discard("prod/db-0")
        assert "prod/db-0" in watcher._memory
        await asyncio.gather(*(watcher._handle_pod_event(kpod(n)) for n in ["api-1", "api-2", "api-3", "web-1"]))
        assert order.index("web-1") <= 1, order
        async def looked_healthy(pod, namespace, **_kw):
            return NS(resolution=NS(value="resolved"), severity=NS(value="P3"), failure_class="Healthy",
                      summary="x", remediations=[], proposed_fix=None)
        watcher.run_l1_runbook = looked_healthy                            # read as Ready between two crashes
        await watcher._handle_pod_event(kpod("flap-1"))
        assert "prod/flap-1" not in watcher._memory, "the next crash would be suppressed as a repeat"
        watcher.run_l1_runbook, watcher.remediation_scope, watcher._slots = saved
        watcher._memory.clear(); watcher.history.clear()

        # 10. An existing startupProbe is never made stricter.
        async def generous(*_a):
            return 0, {"spec": {"template": {"spec": {"containers": [{"name": "app", "startupProbe": {"failureThreshold": 100}}]}}}}, ""
        rem._kubectl_json = generous
        r = await rem.patch_startup_probe("api", "prod", dry_run=True)
        assert not r.success and "already allows 100" in r.message, r.message

        # 11. Credentials the old patterns missed.
        for leak in ("redis://:hunter2@cache:6379", "sk-proj-abc_DEF-1234567890xyz", "github_pat_11ABCDEFG0abcdefghijklmnopqrstuvwxyz"):
            assert leak.split("://:")[-1].split("@")[0] not in redact.redact(f"using {leak} now"), redact.redact(leak)
    finally:
        asyncio.sleep = real_sleep
        importlib.reload(rem); importlib.reload(obs)
        rem._auto_actions.clear(); rem.action_log.clear(); l2.tickets.clear()


async def test_audit_fixes():
    """Whole-project audit, 2026-12: one check per bug."""
    import importlib
    import api
    import l2
    from fastapi.testclient import TestClient
    importlib.reload(obs)
    from models import NamespacePod
    client = TestClient(api.app, base_url="http://localhost")
    saved = {n: getattr(watcher, n) for n in ("run_l1_runbook", "run_workload_runbook", "remediation_scope", "scope_reason",
                                              "ENABLE_REMEDIATION", "NOTIFY_WEBHOOK_URL", "SCOPE_EXCLUDE")}
    kubectl = rem._kubectl

    def reset():
        watcher._memory.clear(); watcher.history.clear(); watcher._in_flight.clear(); watcher._notified.clear()
        rem.action_log.clear(); rem._auto_actions.clear(); rem.changing.clear(); api._views.clear(); l2.tickets.clear()

    def outcome(resolution="escalated", fc="CrashLoopBackOff"):
        return NS(resolution=NS(value=resolution), severity=NS(value="P2"), failure_class=fc, summary="x", remediations=[], proposed_fix=None)

    def kpod(name="api-1", phase="Running", waiting=None, ready=False, owners=None):
        c = NS(name="c", state=NS(waiting=NS(reason=waiting) if waiting else None, terminated=None), ready=ready, restart_count=3)
        return NS(metadata=NS(name=name, namespace="prod", deletion_timestamp=None, labels=None, annotations=None, owner_references=owners),
                  status=NS(phase=phase, container_statuses=[c], init_container_statuses=None, conditions=[]))
    async def in_scope(*_a, **_kw):
        return None
    async def owner(*_a):
        return ("Deployment", "api")
    try:
        watcher.remediation_scope = watcher.scope_reason = in_scope
        obs.resolve_owning_workload, watcher.ENABLE_REMEDIATION = owner, True

        # 1. L1's own memory raise isn't a bad deploy; a deploy made after it still is.
        reset()
        crash, state = pod_status(waiting="CrashLoopBackOff"), rollout()
        created = l1._ts(state["replicasets"][0]["created"])
        ok = RemediationResult(action="patch_memory_limit", target="api", namespace="prod", success=True, message="")
        rem.action_log.appendleft({"at": created + 1, "action": "patch_memory_limit", "result": ok.model_dump()})
        own = l1.own_change(state, "prod", "api")
        assert own == "patch_memory_limit" and l1.own_change(state, "prod", "web") is None
        assert not l1.rollback_decision(state, "api-new-abc12", crash, NOW, own)[0]
        assert l1.rollback_decision({**state, "replica_failure": "exceeded quota"}, "api-new-abc12", crash, NOW, own)[0]
        rem.action_log[0]["at"] = created - 60
        assert l1.own_change(state, "prod", "api") is None

        # 2. One rollback at a time: the dashboard is refused while L1 is on it, and the other way round.
        reset()
        undos = []
        async def slow_kubectl(*args):
            undos.append(args[:2])
            await asyncio.sleep(0.05)
            return 0, "ok", ""
        rem._kubectl = slow_kubectl
        req = api.FixRequest(namespace="prod", deployment="api", dry_run=False)
        rollback = lambda: api.fix("rollback_deployment", req, NS(client=None))
        run = lambda dry: rem.rollback_deployment("api", "prod", dry_run=dry)
        mode, l1.REMEDIATION_MODE = l1.REMEDIATION_MODE, "enforce"
        async with watcher.workload_turn("prod", "api", "Deployment"):
            assert (await l1._auto("rollback_deployment", "prod/api", [], [], run)).success
            undos.clear()
            try:
                await rollback()
                raise AssertionError("second rollback accepted")
            except api.HTTPException as e:
                assert e.status_code == 409 and not undos, (e.detail, undos)
        assert not rem.changing                                              # released with the turn
        human = asyncio.ensure_future(rollback())
        await asyncio.sleep(0.01)
        assert await l1._auto("rollback_deployment", "prod/api", [], [], run) is None
        assert (await human)["success"] and undos.count(("rollout", "undo")) == 1 and not rem.changing, undos
        l1.REMEDIATION_MODE = mode

        # 3. Secrets quoted from logs don't reach the webhook.
        entry = {"pod": "api-1", "namespace": "prod", "resolution": "escalated", "severity": "P1", "failure_class": "CrashLoopBackOff",
                 "summary": "Last log lines: postgres://app:hunter2@db/x refused", "detected_at": 0}
        for url in ("https://hooks.slack.com/x", "https://ops.example.com/x"):
            watcher.NOTIFY_WEBHOOK_URL = url
            sent = json.dumps(watcher._notification(entry, []))
            assert "hunter2" not in sent and "refused" in sent, sent
        watcher.NOTIFY_WEBHOOK_URL = ""

        # 4. A read-only dashboard can't pause or resume auto-fix.
        api.ACTIONS_ENABLED = False
        assert client.post("/pause", json={"minutes": 60}).status_code == 403 and client.delete("/pause").status_code == 403
        assert not watcher.pause_status()["active"] and client.get("/pause").status_code == 200
        api.ACTIONS_ENABLED = True

        # 5. Briefly ready between crashes is the same incident; healthy for a while, then broken, is a new one.
        reset()
        runs = []
        async def runbook(pod, **_kw):
            runs.append(pod)
            return outcome()
        watcher.run_l1_runbook = runbook
        for _ in range(5):
            await watcher._handle_pod_event(kpod(waiting="CrashLoopBackOff"))
            await watcher._handle_pod_event(kpod(ready=True))
        assert len(runs) == 1, runs
        watcher._memory["prod/api-1"].healthy_since -= l2.RECOVERED_AFTER_S
        await watcher._handle_pod_event(kpod(waiting="CrashLoopBackOff"))
        assert len(runs) == 2 and len(watcher.history) == 2, runs

        # 15. ...and a re-check of one that never recovered keeps its row and start time.
        started = watcher.history[0]["detected_at"] = watcher.history[0]["detected_at"] - 1800
        watcher._memory["prod/api-1"].last_triggered -= watcher.REDIAGNOSE_AFTER_S
        await watcher._handle_pod_event(kpod(waiting="CrashLoopBackOff"))
        assert len(runs) == 3 and len(watcher.history) == 2 and watcher.history[0]["detected_at"] == started

        # 6. An unreadable cluster is an error, never an empty "Needs an engineer"; nor does it close a ticket.
        async def down(*_a):
            return 1, {}, "Unable to connect to the server: i/o timeout"
        kubectl_json, obs._kubectl_json = obs._kubectl_json, down
        assert client.get("/watch/needs-attention").status_code == 503
        assert not obs.pod_gone(await obs.get_pod_status("api-1", "prod"))
        obs._kubectl_json = kubectl_json
        async def pods(**_kw):
            return [NamespacePod(name="api-1", namespace="prod", phase=phase[0], ready=phase[1], restarts=3)] if phase else []
        obs.get_namespace_pods = pods
        for phase, want in ((("Running", "0/1"), 1), (("Running", "1/1"), 0), (("Unknown", "0/1"), 1), (None, 0)):
            api._views.clear()
            assert client.get("/watch/needs-attention").json()["count"] == want, phase

        # 7. A Job's retries aren't incidents of their own (the sweep reports the Job); any other Failed pod is.
        assert not watcher._is_unhealthy(kpod(phase="Failed", owners=[NS(kind="Job")]))
        assert watcher._is_unhealthy(kpod(phase="Failed", owners=[NS(kind="ReplicaSet")])) and watcher._is_unhealthy(kpod(phase="Failed"))

        # 8. A slow rollback doesn't hold up the sweep.
        reset()
        async def workloads():
            return {"items": [{"kind": "Deployment", "name": "api", "namespace": "prod", "stuck": True, "message": "stuck", "health": "bad"}]}
        async def jobs(**_kw):
            return [{"namespace": "prod", "name": "j", "reason": "r", "message": "m", "cronjob": None, "failed_at": "t"}]
        async def nodes():
            return {"items": []}
        release = asyncio.Event()
        async def slow_runbook(*_a, **_kw):
            await release.wait()
            return outcome()
        obs.get_cluster_workloads, obs.get_failed_jobs, obs.get_cluster_nodes = workloads, jobs, nodes
        watcher.run_workload_runbook = slow_runbook
        await asyncio.wait_for(watcher._sweep_once(), 1)
        await asyncio.wait_for(watcher._sweep_once(), 1)                     # still running: not started twice
        assert [h["kind"] for h in watcher.history] == ["Job"] and len(watcher._workload_tasks) == 1
        release.set()
        await asyncio.gather(*watcher._workload_tasks)
        assert sorted(h["kind"] for h in watcher.history) == ["Deployment", "Job"] and not watcher._in_flight

        # A deleted Job leaves "Needs an engineer"; one that can't be read stays.
        l2._healthy_since.clear()
        async def no_jobs(**_kw):
            return []
        async def unreadable(**_kw):
            raise RuntimeError("timeout")
        async def needs():
            return sorted(i["kind"] for i in (await api._needs_attention())["items"])
        for fetch, want in ((jobs, ["Deployment", "Job"]), (unreadable, ["Deployment", "Job"]), (no_jobs, ["Deployment"])):
            obs.get_failed_jobs = fetch
            await needs()
            for k in l2._healthy_since:
                l2._healthy_since[k] -= l2.RECOVERED_AFTER_S
            assert await needs() == want, (fetch.__name__, want)

        # 11. "401" inside a tag isn't a login error.
        async def events(*_a, **_kw):
            return [NS(reason="Failed", message=text, model_dump=dict)]
        async def secrets(*_a):
            return {}
        obs.get_pod_events, obs.secrets_exist = events, secrets
        for text, want in (("Failed to pull image reg/api:build-20240401: i/o timeout", "P2"),
                           ("Failed to pull image reg/api:1: unexpected status: 401 Unauthorized", "P1")):
            _, severity, summary, _ = await l1._handle_image_pull("api-1", "prod", None, "Deployment", [], [], pod_status(waiting="ImagePullBackOff"))
            assert severity.value == want, summary

        # 13. Scaling to 0 is refused politely, not with a 500.
        r = client.post("/fix/scale_replicas", json={"namespace": "prod", "deployment": "api", "replicas": 0})
        assert r.status_code == 200 and not r.json()["success"] and "Minimum is 1" in r.json()["message"], r.text
    finally:
        reset()
        for n, v in saved.items():
            setattr(watcher, n, v)
        rem._kubectl = kubectl
        importlib.reload(obs)


async def test_unattended_fixes():
    """What L1 fixes without a human since 2026-12: one bad replica, failed pods, waits, startup probe, secrets, opt-ins."""
    import importlib
    from models import (ConfigRefCheck, ContainerCreatingStatus, ContainerResources, CrashDiagnosis, DeploymentConditionStatus,
                        EventType, FailureClass, K8sEvent, NodeCondition, NodePressureCheck, ResourceRequest, ResourceUsage)
    importlib.reload(obs); importlib.reload(rem)
    real_sleep, calls, meta = asyncio.sleep, [], {}
    asyncio.sleep = lambda *_a, **_kw: real_sleep(0)
    kubectl_json = obs._kubectl_json

    def ev(msg, reason="Failed", typ="Warning"):
        return K8sEvent(type=EventType(typ), reason=reason, message=msg)

    def returns(value):
        async def f(*_a, **_kw):
            return value
        return f

    def act(name, ok=True):
        async def f(*a, dry_run=False, **kw):
            calls.append((name, a[0] if a else kw.get("pod") or kw.get("deployment")))
            return RemediationResult(action=name, target="x", namespace="prod", success=ok, message=f"{name} done", dry_run=dry_run)
        return f

    for name in ("restart_pod", "delete_failed_pod", "delete_stuck_pod", "patch_startup_probe", "force_image_repull", "scale_replicas",
                 "use_recreate_strategy"):
        setattr(rem, name, act(name))
    real_grow, real_sync = rem.grow_volume, rem.sync_external_secret
    rem.grow_volume, rem.sync_external_secret = act("grow_volume"), act("sync_external_secret")
    rem.verify_workload_healthy = returns((True, "healthy"))
    obs.get_metadata, obs.get_gitops_manager, obs.recent_config_changes = returns(meta), returns(None), returns([])
    obs.get_rollout_state, obs.resolve_owning_workload = returns({"replicasets": []}), returns(("Deployment", "api"))
    obs.ready_siblings = obs.pod_claims = obs.external_secrets_for = returns([])
    obs.get_node_state = _ready_node
    obs.check_pod_node_pressure = returns(NodePressureCheck(pod="p", namespace="prod", summary="ok", conditions=[
        NodeCondition(node="n", condition="DiskPressure", status="False")]))

    async def run(st, kind="Deployment", events=(), want=None, did=(), keep=False):
        calls.clear()
        if not keep:
            rem._auto_actions.clear()
        obs.get_pod_status, obs.get_pod_events = returns(st), returns(list(events))
        r = await l1.run_l1_runbook(st.pod, "prod", deployment="api", kind=kind)
        assert r.resolution.value == want and [c[0] for c in calls] == list(did), (r.resolution, r.summary, calls)
        return r

    try:
        # 1. One bad replica: restarted when others of its revision are Ready. Once, and never a StatefulSet's.
        never = pod_status(started=iso(10), ready_since=iso(11))
        await run(never, want="escalated")
        obs.ready_siblings = returns([{"name": "api-2", "start_s": 20.0}])
        await run(never, want="resolved", did=["restart_pod"])
        await run(never, want="escalated", keep=True)
        await run(never, kind="StatefulSet", want="escalated")
        http503 = [ev("Readiness probe failed: HTTP probe failed with statuscode: 503", "Unhealthy")]
        await run(pod_status(started=iso(60), ready_since=iso(5)), events=http503, want="resolved", did=["restart_pod"])
        obs.ready_siblings = returns([{"name": "api-2", "start_s": 600.0}])        # healthy ones needed 10 min: still starting
        await run(never, want="escalated")
        obs.ready_siblings = returns([])

        # 2. Pods the kubelet ended (node shutdown): cleaned up, and escalated when the replacement isn't healthy.
        down = pod_status(phase="Failed", reason="Terminated")
        assert (await run(down, want="resolved", did=["delete_failed_pod"])).failure_class == "PodFailed"
        rem.verify_workload_healthy = returns((False, "0/1 ready"))
        await run(down, want="escalated", did=["delete_failed_pod"])
        rem.verify_workload_healthy = returns((True, "healthy"))

        # 3. Registry rate limit: wait (no restart, no rollback), then escalate. An older 429 doesn't hide a newer error.
        limited = ev('Failed to pull image "app:1": 429 Too Many Requests - toomanyrequests: You have reached your pull rate limit')
        obs.get_rollout_state = returns(rollout())
        await run(pod_status(waiting="ImagePullBackOff", phase="Pending", ready_since=iso(2)), events=[limited], want="waiting")
        obs.get_rollout_state = returns({"replicasets": []})
        assert "rate-limiting" in (await run(pod_status(waiting="ImagePullBackOff", phase="Pending", ready_since=iso(30)),
                                             events=[limited], want="escalated")).summary
        await run(pod_status(waiting="ImagePullBackOff", phase="Pending", ready_since=iso(2)),
                  events=[ev('Failed to pull image "app:build-4290": connection reset'), limited], want="resolved", did=["force_image_repull"])
        # A stuck pod blocks a StatefulSet's rollout, so only the pod is restarted.
        await run(pod_status(waiting="ImagePullBackOff", phase="Pending"), kind="StatefulSet",
                  events=[ev("Failed to pull image: connection reset")], want="resolved", did=["restart_pod"])
        assert "isn't valid" in (await run(pod_status(waiting="InvalidImageName", phase="Pending"), want="escalated")).summary
        assert (await run(pod_status(waiting="RunContainerError", message="exec: no such file"), want="escalated")).failure_class == "CreateContainerError"

        # 4. Pending: wait while an autoscaler adds a node, not when it says it can't, and not forever.
        def pending(minutes):
            return pod_status(phase="Pending").model_copy(update={"container_statuses": [], "scheduled_since": iso(minutes)})
        from models import PendingDiagnosis
        obs.diagnose_pending = returns(PendingDiagnosis(pod="p", namespace="prod", summary="0/3 nodes"))
        up, no = ev("scale-up: 3->4", "TriggeredScaleUp", "Normal"), ev("max size reached", "NotTriggerScaleUp", "Normal")
        await run(pending(3), events=[up], want="waiting")
        await run(pending(3), events=[no, up], want="escalated")
        await run(pending(20), events=[up], want="escalated")

        # 5. Slow starter: the startup probe goes in by itself only if the pod was never Ready.
        def crash(logs=("starting",), events=(), code=137):
            obs.diagnose_crash = returns(CrashDiagnosis(pod="p", namespace="prod", failure_class=FailureClass.CRASH_LOOP, exit_code=code,
                                                        container="api", previous_logs=list(logs), recent_events=list(events)))
        crash(events=[ev("Liveness probe failed: timeout", "Unhealthy")])
        loop = pod_status(waiting="CrashLoopBackOff", ready_since=iso(9)).model_copy(update={"start_time": iso(9)})
        r = await run(loop, want="resolved", did=["patch_startup_probe"])
        assert r.proposed_fix is None
        await run(loop, kind="StatefulSet", want="resolved", did=["patch_startup_probe", "restart_pod"])
        r = await run(loop.model_copy(update={"ready_since": iso(5)}), want="needs_human")       # it was Ready once
        assert r.proposed_fix["action"] == "patch_startup_probe"
        obs.get_gitops_manager = returns("Argo CD app 'x'")
        await run(loop, want="needs_human")                       # a spec change belongs in Git
        obs.get_gitops_manager = returns(None)

        # 6. Secrets managed by External Secrets: synced on the kubelet's word alone (no permission to read Secrets).
        obs.external_secrets_for = lambda names, ns: returns(["es"] if names == {"db"} else [])()
        obs.secrets_exist = returns({"db": "can't check (no RBAC)"})
        obs.diagnose_container_config_error = returns(ConfigRefCheck(pod="p", namespace="prod", all_present=False, unverified_refs=["secret/db"]))
        for msg in ('secret "db" not found', "couldn't find key URL in Secret prod/db"):
            await run(pod_status(waiting="CreateContainerConfigError", phase="Pending", message=msg), want="resolved", did=["sync_external_secret"])
        await run(pod_status(waiting="CreateContainerConfigError", phase="Pending", message='secret "other" not found'), want="escalated")
        await run(pod_status(waiting="ImagePullBackOff", phase="Pending", pull_secrets=["db"]), want="resolved",
                  events=[ev("Failed to pull image: 401 unauthorized: token expired")], did=["sync_external_secret", "restart_pod"])
        obs.diagnose_stuck_container_creating = returns(ContainerCreatingStatus(pod="p", namespace="prod", stuck_seconds=400, adverse_events=[
            ev('MountVolume.SetUp failed for volume "creds" : secret "db" not found', "FailedMount")]))
        await run(pod_status(waiting="ContainerCreating", phase="Pending"), want="resolved", did=["sync_external_secret"])

        # 7. Disk full: never a pointless restart; grown only with a cap, and only when it's clear which volume.
        data = [{"claim": "data", "mounts": ["/data"]}]
        full = "write /data/wal/1: no space left on device"
        dying = pod_status(waiting="CrashLoopBackOff")
        for logs, claims, cap, want, did in [
            (full, data, None, "escalated", []),
            (full, data, "50Gi", "resolved", ["grow_volume", "restart_pod"]),
            ("could not write to file: No space left on device", data, "50Gi", "resolved", ["grow_volume", "restart_pod"]),
            ("write /tmp/x/y: no space left on device", data, "50Gi", "escalated", []),              # not on the volume
            ("write /data-old/x: no space left on device", data, "50Gi", "escalated", []),
            ("No space left on device", data + [{"claim": "logs", "mounts": ["/logs"]}], "50Gi", "escalated", []),
        ]:
            meta.clear(); meta.update({"annotations": {obs.MAX_VOLUME_SIZE_KEY: cap}} if cap else {})
            crash([logs], code=1); obs.pod_claims = returns(claims)
            await run(dying, want=want, did=did)
        obs.pod_claims = returns([])

        # 8. CPU pegged: scaled only up to the workload's cap.
        obs.get_pod_resource_usage = returns(ResourceUsage(pod="p", namespace="prod", containers=[ContainerResources(
            container="api", limits=ResourceRequest(cpu="500m"), cpu_usage="499m")]))
        obs.has_hpa, obs.get_deployment_conditions = returns(False), returns(DeploymentConditionStatus(deployment="api", namespace="prod", replicas_desired=2))
        hung = pod_status(started=iso(60), ready_since=iso(5))
        for cap, want, did in [(None, "needs_human", []), ("2", "needs_human", []), ("lots", "needs_human", []), ("3", "resolved", ["scale_replicas"])]:
            meta.clear(); meta.update({"annotations": {obs.MAX_REPLICAS_KEY: cap}} if cap else {})
            await run(hung, want=want, did=did)
        rem.verify_workload_healthy, l1._pods_blocked = returns((False, "2/3")), returns("pod x can't be scheduled")
        assert "scaled back to 2" in (await run(hung, want="escalated", did=["scale_replicas", "scale_replicas"])).summary
        rem.verify_workload_healthy, l1._pods_blocked = returns((True, "healthy")), _real_pods_blocked

        # 9. Rollout deadlocked on its own old pod's volume -> Recreate, for a single replica that allows it.
        obs.diagnose_stuck_container_creating = returns(ContainerCreatingStatus(pod="p", namespace="prod", stuck_seconds=400, adverse_events=[
            ev('Multi-Attach error for volume "pv-1" Volume is already used by pod(s) api-old', "FailedAttachVolume")]))
        obs.pods_using_pv = returns([{"namespace": "prod", "name": "api-old", "node": "node-a", "deleting": False}])
        creating = pod_status(waiting="ContainerCreating", phase="Pending")
        for allow, replicas, want, did in [("", 1, "escalated", []), ("rerun-job, recreate", 1, "resolved", ["use_recreate_strategy"]),
                                           ("recreate", 2, "escalated", [])]:
            meta.clear(); meta.update({"annotations": {obs.ALLOW_KEY: allow}})
            obs.get_deployment_conditions = returns(DeploymentConditionStatus(deployment="api", namespace="prod", replicas_desired=replicas))
            await run(creating, want=want, did=did)

        # 10. Hung shutdown on a healthy node: only if allowed, only without volumes, never a StatefulSet.
        ending = pod_status(deleting=iso(12))
        for allow, claims, kind, want, did in [("", [], "Deployment", "needs_human", []), ("force-delete", [], "Deployment", "resolved", ["delete_stuck_pod"]),
                                               ("force-delete", data, "Deployment", "needs_human", []), ("force-delete", None, "Deployment", "needs_human", []),
                                               ("force-delete", [], "StatefulSet", "needs_human", [])]:
            meta.clear(); meta.update({"annotations": {obs.ALLOW_KEY: allow}})
            obs.pod_claims = returns(claims)
            await run(ending, kind=kind, want=want, did=did)

        # ---- the cluster-facing helpers ----
        def pod(name, uid="rs1", ready="True", rev=None):
            return {"metadata": {"name": name, "labels": {"controller-revision-hash": rev} if rev else {}, "ownerReferences": [{"controller": True, "uid": uid}]},
                    "status": {"conditions": [{"type": "Ready", "status": ready, "lastTransitionTime": "2026-01-01T00:00:30Z"}],
                               "containerStatuses": [{"state": {"running": {"startedAt": "2026-01-01T00:00:10Z"}}}]}}
        obs._kubectl_json = returns((0, {"items": [pod("a", ready="False"), pod("b"), pod("c", uid="old-rs"), pod("d", ready="False")]}, ""))
        assert await _real_siblings("a", "prod") == [{"name": "b", "start_s": 20.0}]
        obs._kubectl_json = returns((0, {"items": [pod("a", rev="1"), pod("b", rev="2")]}, ""))
        assert await _real_siblings("a", "prod") == []
        obs._kubectl_json = returns((0, {"spec": {"volumes": [{"name": "d", "persistentVolumeClaim": {"claimName": "data"}}, {"name": "tmp", "emptyDir": {}}],
                                                  "containers": [{"name": "api", "volumeMounts": [{"name": "d", "mountPath": "/data/"}]}, {"name": "side"}]}}, ""))
        assert await _real_claims("p", "prod", "api") == data and await _real_claims("p", "prod", "side") == []
        obs._kubectl_json = returns((1, {}, "timeout"))
        assert await _real_claims("p", "prod") is None

        # Growing a volume: by half, up to the cap, never while a resize is pending or the class forbids it.
        patches = []
        def pvc(asked, actual=None, expandable=True):
            state = {"actual": actual or asked}
            async def get(*a):
                if a[1] == "storageclass":
                    return 0, {"allowVolumeExpansion": expandable}, ""
                return 0, {"metadata": {}, "spec": {"storageClassName": "ebs", "resources": {"requests": {"storage": asked}}},
                           "status": {"capacity": {"storage": state["actual"]}}}, ""
            async def patch(*a):
                patches.append(json.loads(a[-1].split("=", 1)[1])["spec"]["resources"]["requests"]["storage"])
                state["actual"] = patches[-1]
                return 0, "", ""
            rem._kubectl_json, rem._kubectl = get, patch
        for asked, actual, expandable, cap, want in [("10Gi", None, True, "50Gi", "15Gi"), ("1Gi", None, True, "50Gi", "2Gi"), ("40Gi", None, True, "50Gi", "50Gi"),
                                                     ("50Gi", None, True, "50Gi", None), ("15Gi", "10Gi", True, "50Gi", None),
                                                     ("10Gi", None, False, "50Gi", None), ("10Gi", None, True, "lots", None)]:
            patches.clear(); pvc(asked, actual, expandable)
            r = await real_grow("data", "prod", cap)
            assert patches == ([want] if want else []) and r.success == bool(want), (asked, cap, r.message, patches)

        # A sync counts only once External Secrets reports a new, successful refresh.
        def es(ready):
            seen = {"n": 0}
            async def get(*_a):
                seen["n"] += 1
                return 0, {"status": {"refreshTime": f"t{seen['n'] if ready == 'True' else 0}", "conditions": [{"type": "Ready", "status": ready, "message": "AccessDenied"}]}}, ""
            rem._kubectl_json, rem._kubectl = get, returns((0, "", ""))
        es("True"); assert (await real_sync("es", "prod")).success
        rem.SYNC_WAIT_S = 0.05
        es("False"); r = await real_sync("es", "prod")
        assert not r.success and "AccessDenied" in r.message, r.message
    finally:
        asyncio.sleep, obs._kubectl_json = real_sleep, kubectl_json
        rem._auto_actions.clear(); rem.action_log.clear()
        importlib.reload(obs); importlib.reload(rem)


async def test_sweep_fixes():
    """Rerunning an opted-in Job once, and undoing our own cordon."""
    import importlib
    importlib.reload(obs); importlib.reload(rem)
    saved = watcher.REMEDIATION_MODE
    watcher.REMEDIATION_MODE = "enforce"
    created, objects, patched = [], {}, []
    job = {"metadata": {"name": "sync-1", "uid": "u1", "namespace": "prod", "ownerReferences": [{"kind": "CronJob", "name": "sync"}],
                        "annotations": {obs.ALLOW_KEY: "rerun-job"}, "labels": {"app": "sync", "controller-uid": "u1"}},
           "spec": {"selector": {"matchLabels": {"controller-uid": "u1"}},
                    "template": {"metadata": {"labels": {"app": "sync", "batch.kubernetes.io/job-name": "sync-1"}}, "spec": {"containers": []}}},
           "status": {"conditions": [{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded", "lastTransitionTime": iso(2)}]}}

    async def get(*a):
        if a[:2] == ("get", "jobs"):
            return 0, {"items": [json.loads(json.dumps(j)) for (k, _), j in objects.items() if k == "job"]}, ""
        found = objects.get((a[1], a[2]))
        return (0, json.loads(json.dumps(found)), "") if found else (1, {}, "Error from server (NotFound): not found")

    async def create(manifest, dry_run):
        if not dry_run:
            created.append(manifest)
            objects["job", manifest["metadata"]["name"]] = manifest | {"metadata": manifest["metadata"] | {"creationTimestamp": iso(0), "uid": "u2"}, "status": {}}
        return 0, "job"

    nodes = []
    async def kubectl(*a):
        patched.append(a[:3])
        return 0, "", ""
    async def no_workloads():
        return {"items": []}
    async def get_nodes():
        return {"items": nodes}
    async def in_scope(*_a, **_kw):
        return None
    obs._kubectl_json = rem._kubectl_json = get
    rem.ops_jobs._create, rem._kubectl, scope = create, kubectl, watcher.scope_reason
    obs.get_cluster_workloads, obs.get_cluster_nodes, watcher.scope_reason = no_workloads, get_nodes, in_scope

    def again():                       # the next sweep, after the cooldown
        for m in watcher._memory.values():
            m.last_triggered -= 3600
    def last():
        return watcher.history[0]["resolution"], watcher.history[0]["summary"]
    def fresh(**annotations):
        objects.clear(); created.clear(); watcher._memory.clear(); watcher.history.clear(); rem._auto_actions.clear()
        objects["job", "sync-1"] = j = json.loads(json.dumps(job))
        objects["cronjob", "sync"] = {"metadata": {}, "status": {}}
        return j

    try:
        fresh()
        await watcher._sweep_once()
        retry = created[0]
        assert last()[0] == "waiting" and len(created) == 1, last()
        assert "selector" not in retry["spec"] and retry["spec"]["template"]["metadata"]["labels"] == {"app": "sync"}, retry
        assert retry["metadata"]["labels"] == {"app": "sync"} and "ownerReferences" not in retry["metadata"], retry
        assert retry["metadata"]["annotations"] == {obs.RERUN_OF_KEY: "sync-1"} and retry["spec"]["ttlSecondsAfterFinished"]
        again(); await watcher._sweep_once()
        assert len(created) == 1 and len(watcher.history) == 1, created                    # still running: the same incident
        objects["job", retry["metadata"]["name"]]["status"] = {"conditions": [{"type": "Complete", "status": "True"}]}
        again(); await watcher._sweep_once()
        assert last()[0] == "resolved" and "succeeded" in last()[1], last()
        again(); await watcher._sweep_once()
        assert len(watcher.history) == 2, list(watcher.history)                             # and that's the end of it

        fresh(); await watcher._sweep_once()                                               # the retry fails too: told once, not retried
        objects["job", created[0]["metadata"]["name"]]["status"] = {"conditions": [{"type": "Failed", "status": "True", "lastTransitionTime": iso(0)}]}
        again(); await watcher._sweep_once()
        assert last()[0] == "escalated" and "failed too" in last()[1] and len(created) == 1 and len(watcher.history) == 2, last()

        for change, why in [(lambda j: j["metadata"].pop("annotations"), "failed: BackoffLimitExceeded"),             # not opted in
                            (lambda j: j["status"]["conditions"][0].update(lastTransitionTime=iso(300)), "too long ago"),
                            (lambda j: objects["cronjob", "sync"]["status"].update(lastSuccessfulTime=iso(0)), "newer run")]:
            change(fresh()); await watcher._sweep_once()
            assert not created and last()[0] == "escalated" and why in last()[1], last()
        fresh()["metadata"].pop("annotations")                                              # allowed on the CronJob instead
        objects["cronjob", "sync"]["metadata"] = {"annotations": {obs.ALLOW_KEY: "rerun-job"}}
        await watcher._sweep_once(); assert len(created) == 1
        watcher.REMEDIATION_MODE = "shadow"
        fresh(); await watcher._sweep_once()
        assert not created and last()[0] == "proposed", last()
        watcher.REMEDIATION_MODE = "enforce"

        # Uncordon: only our cordon, only after the node stayed Ready, not while paused or opted out.
        objects.clear()
        def node(ours=True, unsched=True, ready_for=20):
            nodes[:] = [{"name": "n1", "ready": True, "unschedulable": unsched, "cordoned_by_us": ours, "ready_since": iso(ready_for)}]
            objects["node", "n1"] = {"metadata": {}}
            patched.clear(); watcher._memory.clear(); rem._auto_actions.clear()
        for args, want in [({}, [("patch", "node", "n1")]), ({"ours": False}, []), ({"ready_for": 3}, []), ({"unsched": False}, [("annotate", "node", "n1")])]:
            node(**args); await watcher._sweep_once()
            assert patched == want, (args, patched)
        node(); objects["node", "n1"] = {"metadata": {"labels": {obs.OPT_OUT_KEY: "false"}}}
        await watcher._sweep_once(); assert not patched
        node(); watcher.set_pause(5); await watcher._sweep_once(); watcher.clear_pause()
        assert not patched
        # Our mark goes only on a node that's down: a healthy one is being taken out on purpose.
        async def grab(*a):
            patched.append(a[3]); return 0, "", ""
        rem._kubectl = grab
        for ready, marked in [(False, True), (True, False)]:
            async def state(*_a, r=ready):
                return {"ready": r}
            rem.get_node_state = state
            patched.clear(); await rem.cordon_node("n1")
            assert (obs.CORDONED_KEY in patched[0]) == marked, patched
    finally:
        watcher.REMEDIATION_MODE, watcher.scope_reason = saved, scope
        watcher._memory.clear(); watcher.history.clear(); rem._auto_actions.clear(); rem.action_log.clear()
        importlib.reload(obs); importlib.reload(rem.ops_jobs); importlib.reload(rem)


async def test_background_checks():
    """Certificates / ExternalSecrets, a node that breaks pods, restarts after a config change, and crash loops seen between two crashes."""
    import importlib
    import addons
    importlib.reload(obs); importlib.reload(rem)
    from models import DeploymentConditionStatus
    names = ("REMEDIATION_MODE", "scope_reason")
    saved, sleep = {n: getattr(watcher, n) for n in names}, asyncio.sleep
    watcher.REMEDIATION_MODE = "enforce"
    did = []

    def returns(value):
        async def f(*_a, **_kw):
            return value
        return f

    def act(name, ok=True):
        async def f(target, *a, dry_run=False, **_kw):
            did.append((name, target, dry_run))
            return RemediationResult(action=name, target=target, namespace="prod", success=ok, message=f"{name} done.", dry_run=dry_run)
        return f

    def fresh():
        did.clear(); watcher._memory.clear(); watcher.history.clear(); rem._auto_actions.clear()
    def last():
        return watcher.history[0]["resolution"], watcher.history[0]["summary"]
    watcher.scope_reason = returns(None)

    try:
        # ---- which certificates / ExternalSecrets are worth another attempt ----
        def obj(name, ready, ref, since=300, **status):
            return {"metadata": {"name": name, "namespace": "prod"}, "spec": ref,
                    "status": {"conditions": [{"type": "Ready", "status": ready, "lastTransitionTime": iso(since)}] + status.pop("conditions", []), **status}}
        le, broken = {"issuerRef": {"name": "le", "kind": "ClusterIssuer"}}, {"issuerRef": {"name": "bad"}}
        lists = {
            "certificates.cert-manager.io": [
                obj("ok", "True", le), obj("stuck", "False", le, lastFailureTime=iso(90)), obj("fresh", "False", le, lastFailureTime=iso(10)),
                obj("issuing", "False", le, conditions=[{"type": "Issuing", "status": "True"}]), obj("no-issuer", "False", broken),
                obj("overdue", "True", le, since=90000, notAfter=iso(-60 * 24 * 40), renewalTime=iso(120))],
            "issuers.cert-manager.io": [{"kind": "Issuer", **obj("bad", "False", {})}],
            "clusterissuers.cert-manager.io": [{"kind": "ClusterIssuer", "metadata": {"name": "le"}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}],
            "externalsecrets.external-secrets.io": [obj("db", "False", {"secretStoreRef": {"name": "aws"}}), obj("new", "False", {"secretStoreRef": {"name": "aws"}}, since=1)],
            "secretstores.external-secrets.io": [{"kind": "SecretStore", **obj("aws", "True", {})}],
        }
        async def listing(_get, resource, *_a):
            return (0, {"items": lists[resource]}, "") if resource in lists else (1, {}, "the server doesn't have a resource type")
        addons._kubectl_json = listing
        found = await addons.failing()
        assert {k[1]: v and v["retry"] for k, v in found["Certificate"].items()} == {
            "ok": None, "stuck": True, "fresh": False, "issuing": False, "no-issuer": False, "overdue": True}, found
        assert {k[1]: v["retry"] for k, v in found["ExternalSecret"].items()} == {"db": True, "new": False}, found
        lists.clear()
        assert await addons.failing() == {}

        # ---- one attempt a day, the outcome reported once, and nothing that L1 didn't act on ----
        rem.renew_certificate, rem.sync_external_secret = act("renew"), act("sync", ok=False)
        real_failing, bad = addons.failing, {"why": "not ready", "retry": True}
        state = {"Certificate": {("prod", "web"): bad, ("prod", "hopeless"): {"why": "x", "retry": False}}}
        addons.failing = lambda: returns(state)()
        fresh()
        await watcher._check_addons(); await watcher._check_addons()
        assert did == [("renew", "web", False)] and len(watcher.history) == 1 and last()[0] == "waiting", (did, list(watcher.history))
        state["Certificate"]["prod", "web"] = None
        await watcher._check_addons(); await watcher._check_addons()
        assert len(watcher.history) == 2 and last()[0] == "resolved", list(watcher.history)
        fresh(); state["Certificate"]["prod", "web"] = bad
        await watcher._check_addons()
        for m in watcher._memory.values():
            m.last_triggered -= watcher.ADDON_SETTLE_S + 1
        await watcher._check_addons(); await watcher._check_addons()
        assert last()[0] == "escalated" and len(watcher.history) == 2 and len(did) == 1, (last(), did)
        state = {}                                                 # couldn't be read: says nothing about it
        await watcher._check_addons(); assert last()[0] == "escalated"
        state = {"Certificate": {}}
        await watcher._check_addons(); assert last()[0] == "resolved" and "no longer exists" in last()[1]
        fresh(); state = {"ExternalSecret": {("prod", "db"): bad}}
        await watcher._check_addons(); assert last()[0] == "escalated" and did == [("sync", "db", False)]
        watcher.REMEDIATION_MODE = "shadow"
        fresh(); await watcher._check_addons(); assert last()[0] == "proposed" and did == [("sync", "db", True)]
        watcher.REMEDIATION_MODE = "enforce"
        addons.failing = real_failing

        # ---- a node that breaks pods ----
        def pod(app, node, ready, minutes=10, kind="ReplicaSet"):
            return {"metadata": {"name": f"{app}-{node}", "namespace": "prod", "ownerReferences": [{"controller": True, "kind": kind, "uid": app}]},
                    "spec": {"nodeName": node}, "status": {"phase": "Running", "conditions": [
                        {"type": "Ready", "status": "True" if ready else "False", "lastTransitionTime": iso(minutes)}]}}
        def node(name, **kw):
            return {"name": name, "ready": True, "unschedulable": False, "pressures": [], "taints": [], "suspect": False, "cordoned_by_us": False, **kw}
        nodes = [node("n1"), node("n2")]
        blame = lambda pods, ns=nodes: (obs.find_bad_node(pods, ns, NOW, 300) or [None])[0]
        apps = [p for a in "abc" for p in (pod(a, "n1", False), pod(a, "n2", True))]
        assert blame(apps) == "n1"
        assert blame(apps[:4]) is None                                                        # only two workloads
        assert blame([p for a in "abc" for p in (pod(a, "n1", False, minutes=2), pod(a, "n2", True))]) is None      # not for long
        assert blame([pod(a, "n1", False) for a in "abc"]) is None                            # they don't run anywhere: not the node
        assert blame(apps + [pod(a, "n1", True) for a in "xyz"]) is None                      # just as many run there
        assert blame(apps + [pod("a", "n1", True)]) is None                                   # a replica of it does run there
        assert blame(apps + [p for a in "def" for p in (pod(a, "n2", False), pod(a, "n1", True))]) is None      # both nodes
        three = nodes + [node("n3")]
        assert blame(apps + [p for a in "defg" for p in (pod(a, "n3", False), pod(a, "n2", True))], three) is None      # two bad nodes: a wider problem

        obs.get_metadata = returns({})
        obs._kubectl_json = returns((0, {"items": apps}, ""))
        async def owner(name, _ns):
            return ("StatefulSet" if name.startswith("c") else "Deployment", name[0])
        obs.resolve_owning_workload = owner
        rem.cordon_node, rem.restart_pod = act("cordon"), act("restart")
        def sick():
            fresh()
            for p in apps[::2]:
                watcher._memory[f"prod/{p['metadata']['name']}"] = watcher._PodMemory("x", time.time())
        sick(); await watcher._check_bad_node(nodes)
        assert did == [("cordon", "n1", False), ("restart", "a-n1", False), ("restart", "b-n1", False)], did       # not the StatefulSet's
        assert last()[0] == "escalated" and "Moved 2" in last()[1] and "prod/a, prod/b, prod/c" in last()[1], last()
        for ns in ([node("n1"), node("n2", taints=["cp=:NoSchedule"])], [node("n1"), node("n2", pressures=["DiskPressure"])],       # nowhere to go
                   nodes + [node("n9", suspect=True, unschedulable=True)], [node("n1")]):                                          # one at a time
            sick(); await watcher._check_bad_node(ns)
            assert not did, (ns, did)
        fresh(); await watcher._check_bad_node(nodes); assert not did                         # nothing known to be failing: pods aren't even read
        watcher.CORDON_BAD_NODES = False
        sick(); await watcher._check_bad_node(nodes); assert not did
        watcher.CORDON_BAD_NODES = True
        watcher.REMEDIATION_MODE = "shadow"
        sick(); await watcher._check_bad_node(nodes)
        assert did == [("cordon", "n1", True)] and last()[0] == "proposed", did
        watcher.REMEDIATION_MODE = "enforce"

        # ---- restart after a config change ----
        spec = {"containers": [{"name": "a", "envFrom": [{"configMapRef": {"name": "app"}}]}]}
        asked = []
        async def cm(*a):
            asked.append(a)
            return 0, {"metadata": {"managedFields": [{"time": iso(5), "fieldsV1": {"f:data": {}}}, {"time": iso(1), "fieldsV1": {"f:metadata": {}}}]}}, ""
        obs._kubectl_json = cm
        at = await obs.config_changed_at(spec, "prod")
        assert abs(NOW - at["configmap/app"] - 300) < 2 and "--show-managed-fields" in asked[0], (at, asked)      # a label edit doesn't count

        obs._kubectl_json = returns((0, {"items": [{"metadata": {}, "status": {"phase": ph, "startTime": iso(m)}} for ph, m in (("Failed", 500), ("Running", 5))]}, ""))
        assert abs(NOW - await obs.oldest_pod_start({"app": "api"}, "prod") - 300) < 2        # an evicted pod left behind is no reason to restart

        w = {"kind": "Deployment", "name": "api", "namespace": "prod", "gitops": None}
        obs._kubectl_json = returns((0, {"spec": {"template": {"spec": spec}, "selector": {"matchLabels": {"app": "api"}}}}, ""))
        rem.force_image_repull, rem.verify_workload_healthy = act("restart"), returns((True, "2/2 ready"))
        for changed, started, want in [(5, 60, True), (5, 1, False), (0, 60, False)]:         # changed after start; before it; still being edited
            fresh()
            obs.config_changed_at, obs.oldest_pod_start = returns({"configmap/app": time.time() - changed * 60}), returns(time.time() - started * 60)
            await watcher._check_config_change(w)
            assert bool(did) == want, (changed, started, did)
        obs.config_changed_at = returns({"configmap/app": time.time() - 300})
        obs.oldest_pod_start, rem.verify_workload_healthy = returns(time.time() - 3600), returns((False, "1/2 ready"))
        fresh(); await watcher._check_config_change(w); n = len(did)
        fixed_change = await obs.config_changed_at(); obs.config_changed_at = returns(fixed_change)
        fresh(); await watcher._check_config_change(w); await watcher._check_config_change(w)
        assert n == 1 and len(did) == 1 and last()[0] == "escalated" and "new config" in last()[1], (did, last())      # once per change
        assert not rem.changing
        fresh(); await watcher._check_config_change({**w, "gitops": "Argo CD app 'x'"})
        assert not did and "restart it from there" in last()[1]

        # ---- a lost node is cordoned without asking, but only if it's the only one ----
        obs.get_cluster_workloads, obs.get_failed_jobs = returns({"items": []}), returns([])
        obs.get_node_state = returns({"exists": True, "ready": False, "not_ready_s": 900, "reason": "NodeStatusUnknown"})
        rem.cordon_node, obs.get_metadata = act("cordon"), returns({})
        async def sweep(*ns):
            obs.get_cluster_nodes = returns({"items": list(ns)})
            fresh(); await watcher._sweep_once()
            return [d[1] for d in did], [(h["resolution"], bool(h["proposed_fix"])) for h in watcher.history]
        lost, lost2 = node("n1", ready=False), node("n2", ready=False)
        assert await sweep(lost, node("n2")) == (["n1"], [("escalated", False)])
        assert await sweep(lost, lost2) == ([], [("needs_human", True)] * 2)                  # several at once: ask
        assert await sweep(lost, {**lost2, "unschedulable": True, "cordoned_by_us": True}) == ([], [("needs_human", True)])
        assert await sweep(lost, {**lost2, "unschedulable": True}) == (["n1"], [("escalated", False)])     # a human's: not our count
        obs.get_metadata = returns({"labels": {obs.OPT_OUT_KEY: "false"}})
        assert await sweep(lost, node("n2")) == ([], [("needs_human", True)])
        obs.get_metadata = returns({})
        rem.cordon_node = act("cordon", ok=False)
        assert await sweep(lost, node("n2")) == (["n1"], [("needs_human", True)])             # it failed: ask
        watcher.REMEDIATION_MODE = "shadow"
        assert await sweep(lost, node("n2")) == ([], [("needs_human", True)])
        watcher.REMEDIATION_MODE = "enforce"

        # ---- volumes are grown before they're full ----
        text = """# TYPE kubelet_volume_stats_used_bytes gauge
kubelet_volume_stats_used_bytes{namespace="prod",persistentvolumeclaim="data"} 9e+09
kubelet_volume_stats_capacity_bytes{namespace="prod",persistentvolumeclaim="data"} 1e+10
kubelet_volume_stats_capacity_bytes{namespace="prod",persistentvolumeclaim="half"} 1e+10
kubelet_volume_stats_available_bytes{namespace="prod",persistentvolumeclaim="data"} 1e+09
"""
        assert obs.parse_volume_usage(text) == {("prod", "data"): 90.0}
        assert obs.parse_volume_usage("") == {}
        obs._kubectl_json = returns((0, {"status": {"addresses": [{"type": "InternalIP", "address": "127.0.0.1"}],
                                                    "daemonEndpoints": {"kubeletEndpoint": {"Port": 1}}}}, ""))
        assert await obs.volume_usage({"n1"}) == {}                                          # no token, no kubelet: unknown, no crash
        db = {"kind": "StatefulSet", "name": "db", "namespace": "prod", "max_volume_size": "50Gi"}
        rem.grow_volume = act("grow")
        obs.mounted_claims = returns(({"data"}, {"n1"}))
        async def volumes(pct):
            obs.volume_usage = returns({("prod", "data"): pct} if pct is not None else {})
            await watcher._check_volumes([db, {**db, "name": "web", "max_volume_size": None}])
        fresh(); await volumes(84); await volumes(None); assert not did and not watcher.history
        await volumes(90); assert did == [("grow", "data", False)] and last()[0] == "resolved" and "90% full" in last()[1], last()
        rem.grow_volume = act("grow", ok=False)
        fresh(); await volumes(90); await volumes(91); await volumes(None)
        assert len(did) == 1 and len(watcher.history) == 1 and last()[0] == "escalated", did       # reported once
        obs.mounted_claims = returns(None)
        await volumes(None); assert last()[0] == "escalated"                                 # unreadable isn't gone
        obs.mounted_claims = returns(({"data"}, {"n1"}))
        await volumes(40); assert last() == ("resolved", "Volume data has room again (40% full)."), last()
        fresh(); await volumes(90); obs.mounted_claims = returns((set(), set()))
        await volumes(None); assert last()[0] == "resolved" and "no longer in use" in last()[1]
        obs.mounted_claims, watcher.scope_reason = returns(({"data"}, {"n1"})), returns("paused")
        fresh(); await volumes(90); assert not did
        watcher.scope_reason = returns(None)

        # ---- replicas L1 added go away once the load has passed ----
        obs._kubectl_json = returns((0, {"spec": {"replicas": 2, "selector": {"matchLabels": {"app": "api"}}, "template": {"spec": {"containers": [
            {"name": "app", "resources": {"limits": {"cpu": "500m"}}}, {"name": "sidecar"}]}}}}, ""))
        obs._kubectl = returns((0, "api-1 app 100m 5Mi\napi-1 sidecar 900m 5Mi\napi-2 app 150m 5Mi", ""))
        assert await obs.cpu_demand("api", "prod") == 0.5
        obs._kubectl = returns((0, "api-1 app 100m 5Mi", ""))
        assert await obs.cpu_demand("api", "prod") is None                                   # a pod without metrics isn't an idle pod

        marks = []
        async def annotate(*a):
            marks.append(a[-1]); return 0, "", ""
        rem._kubectl = annotate
        for old, want in [({}, 3), ({"from": 2, "to": 3, "at": 1}, 2), ({"from": 2, "to": 5, "at": 1}, 3)]:       # first; again; someone changed it
            rem.get_metadata = returns({"annotations": {obs.SCALED_UP_KEY: json.dumps(old)}})
            await rem.remember_scale_up("api", "prod", 3, 4)
            assert rem.scaled_up(marks[-1].split("=", 1)[1])["from"] == want, (old, marks[-1])
        assert rem.scaled_up("junk") == rem.scaled_up("[]") == rem.scaled_up(None) == {}

        up = {"kind": "Deployment", "name": "api", "namespace": "prod", "desired": 3, "health": "ok", "gitops": None,
              "scaled_up": json.dumps({"from": 2, "to": 3, "at": 1})}
        async def scale(name, _ns, replicas, dry_run=False):
            did.append(("scale", replicas, dry_run))
            return RemediationResult(action="scale_replicas", target=name, namespace="prod", success=True, message="ok", dry_run=dry_run)
        async def forget(*_a):
            did.append("forget")
        rem.scale_replicas, rem.forget_scale_up, obs.has_hpa = scale, forget, returns(False)
        obs.get_deployment_conditions = returns(DeploymentConditionStatus(deployment="api", namespace="prod", replicas_desired=3))
        async def after(demand, waited, w=up):
            fresh(); watcher._cpu_low_since.clear()
            obs.cpu_demand = returns(demand)
            await watcher._check_scaled_up(w)
            if watcher._cpu_low_since:
                watcher._cpu_low_since["scaled:prod/api"] -= waited
            await watcher._check_scaled_up(w)
            return list(did)
        hour = watcher.SCALE_DOWN_AFTER_S + 1
        assert await after(0.9, hour) == [("scale", 2, False), "forget"] and last()[0] == "resolved", did
        assert await after(0.9, 60) == [] == await after(1.1, hour) == await after(None, hour)          # not for long; still busy; unknown
        assert await after(0.9, hour, {**up, "desired": 5}) == ["forget"] * 2                 # someone scaled it: theirs
        assert await after(0.9, hour, {**up, "health": "warn"}) == []
        obs.has_hpa = returns(None); assert await after(0.9, hour) == []
        obs.has_hpa = returns(False)
        obs.get_deployment_conditions = returns(DeploymentConditionStatus(deployment="api", namespace="prod", replicas_desired=6))
        assert await after(0.9, hour) == []                                                  # scaled by someone while we waited
        assert not rem.changing

        # ---- a crash loop that L1 sees while the container is briefly up ----
        from models import CrashDiagnosis, EventType, FailureClass, K8sEvent
        asyncio.sleep = lambda *_a, **_kw: sleep(0)
        dying = pod_status(started=iso(1), ready_since=iso(9)).model_copy(update={"start_time": iso(9)})
        dying.container_statuses[0].restart_count = 3
        dying.container_statuses[0].last_state = ContainerTerminatedState(exit_code=137, reason="Error")
        kill = [K8sEvent(type=EventType.WARNING, reason="Unhealthy", message="Liveness probe failed: timeout")]
        obs.get_pod_status, obs.get_pod_events, obs.get_rollout_state = returns(dying), returns(kill), returns({"replicasets": []})
        obs.get_gitops_manager, obs.diagnose_crash = returns(None), returns(CrashDiagnosis(
            pod="p", namespace="prod", failure_class=FailureClass.UNKNOWN, exit_code=137, recent_events=kill, previous_logs=["starting"]))
        rem.verify_workload_healthy = returns((True, "ok"))
        async def probe(deployment, namespace, dry_run=False, **_kw):
            did.append("probe")
            return RemediationResult(action="patch_startup_probe", target=deployment, namespace=namespace, success=True, message="added")
        rem.patch_startup_probe = probe
        fresh(); r = await l1.run_l1_runbook("api-1", "prod", deployment="api")
        assert did == ["probe"] and r.resolution.value == "resolved", (did, r.summary)

        # A slow check runs in the background, one of each at a time.
        gate, started = asyncio.Event(), []
        async def slow():
            started.append(1)
            await gate.wait()
        asyncio.sleep = sleep
        watcher._in_background("slow", slow); watcher._in_background("slow", slow)
        await asyncio.sleep(0)
        stopping = asyncio.create_task(watcher.shutdown(5)); await asyncio.sleep(0.05)
        assert started == [1] and not stopping.done(), "shut down in the middle of a check"
        gate.set(); await stopping
        assert not watcher._running_checks
        watcher._stop_event.clear()
    finally:
        asyncio.sleep = sleep
        fresh(); rem.action_log.clear()
        for n, v in saved.items():
            setattr(watcher, n, v)
        importlib.reload(obs); importlib.reload(rem); importlib.reload(addons)


if __name__ == "__main__":
    test_budgets()
    test_rollback_decision()
    asyncio.run(test_memory_ceiling())
    asyncio.run(test_runbook_paths())
    test_watcher_detection()
    asyncio.run(test_statefulset_and_evicted())
    asyncio.run(test_step4_handlers())
    asyncio.run(test_delete_failed_pod_refuses_running())
    test_gitops_detection()
    asyncio.run(test_gitops_shadow_and_isolation())
    test_watcher_dedupe_and_notify()
    asyncio.run(test_watcher_parallel_and_per_workload())
    asyncio.run(test_remediation_scope())
    asyncio.run(test_state_survives_restart())
    test_redact_patterns()
    asyncio.run(test_nothing_sensitive_reaches_claude())
    asyncio.run(test_e2e_findings())
    asyncio.run(test_round2_autofix())
    asyncio.run(test_round2_watcher_and_api())
    asyncio.run(test_unretrievable_previous_logs())
    asyncio.run(test_infra_gaps())
    asyncio.run(test_round3_safety())
    asyncio.run(test_api_hardening())
    asyncio.run(test_review_fixes())
    asyncio.run(test_audit_fixes())
    asyncio.run(test_unattended_fixes())
    asyncio.run(test_sweep_fixes())
    asyncio.run(test_background_checks())
    print("all L1 auto-fix checks passed")
