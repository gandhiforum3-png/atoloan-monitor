"""Which line, cause and fix the dashboard puts first. Run: python test_explain.py"""
import explain
from models import ContainerStatus, ContainerTerminatedState as T, ContainerWaitingState as W, PodStatus


def ctr(waiting=None, last=None, **kw):
    return ContainerStatus(**{"name": "api", "ready": False, "restart_count": 5, "image": "reg/api:2", "state": "waiting" if waiting else "running",
                           "waiting": W(reason=waiting) if waiting else None, "last_state": last, **kw})


def fix(c, workload=True, rollback=(False, ""), missing=(), changes=(), **pod):
    s = PodStatus(**{"pod": "api-1", "namespace": "prod", "phase": "Running", "node": "n1", "container_statuses": [c] if c else [], **pod})
    v = explain.verdict(s, explain.culprit(s), workload, rollback, list(missing), list(changes))
    return v["fix"], v["cause"] + " " + v["next"]


def test_error_line():
    pick = lambda *lines: lines[explain.error_line(list(lines))]
    assert pick("start", "Traceback (most recent call last):", '  File "a.py", line 3', "KeyError: 'DATABASE_URL'") == "KeyError: 'DATABASE_URL'"
    assert pick("java.lang.RuntimeException: boom", "\tat a.B(C.java:1)", "Caused by: java.net.ConnectException: refused", "\tat x.Y(Z.java:2)").startswith("Caused by")
    assert pick("INFO up", "dial tcp 10.0.0.1:5432: connection refused", "INFO bye") == "dial tcp 10.0.0.1:5432: connection refused"
    assert explain.error_line(["INFO ready", "INFO request ok"]) is None and explain.error_line([]) is None


def test_fix():
    crash, oom = ctr("CrashLoopBackOff", T(exit_code=1, reason="Error")), ctr("CrashLoopBackOff", T(exit_code=137, reason="OOMKilled"))
    assert fix(crash)[0] is None and "Restarting won't fix" in fix(crash)[1]
    assert fix(crash, rollback=(True, "bad deploy"))[0] == "rollback_deployment"
    assert fix(crash, changes=["configmap/app changed 4 min ago"])[0] is None and "configmap/app" in fix(crash, changes=["configmap/app changed 4 min ago"])[1]
    assert fix(oom)[0] == "patch_memory_limit" and fix(oom, workload=False)[0] is None
    assert fix(oom, rollback=(True, ""))[0] == "rollback_deployment"
    missing = fix(ctr("CreateContainerConfigError"), rollback=(True, ""), missing=["secret/db"])
    assert missing[0] is None and "Create secret/db" in missing[1]
    assert fix(ctr("CreateContainerConfigError"))[0] == "restart_pod"
    assert fix(ctr("ImagePullBackOff"))[0] is None and "reg/api:2" in fix(ctr("ImagePullBackOff"))[1]
    assert "command wasn't found" in fix(ctr("CrashLoopBackOff", T(exit_code=127)))[1]
    assert "No node" in fix(None, phase="Pending", node=None)[1]
    assert fix(ctr())[0] == "restart_pod" and "readiness" in fix(ctr())[1]
    assert fix(None, ready=True) == (None, "It's healthy right now. Nothing to fix.")
    assert fix(crash, deletion_timestamp="2026-01-01T00:00:00Z")[0] == "delete_stuck_pod"


def test_culprit_and_report():
    init = ctr("CrashLoopBackOff", T(exit_code=1), name="migrate")
    s = PodStatus(pod="p", namespace="n", phase="Pending", init_container_statuses=[init], container_statuses=[ctr("PodInitializing")])
    assert explain.culprit(s).name == "migrate"
    healthy_sidecar = ctr(last=T(exit_code=1), name="proxy", ready=True)
    s = PodStatus(pod="p", namespace="n", phase="Running", container_statuses=[healthy_sidecar, ctr("ImagePullBackOff")])
    assert explain.culprit(s).name == "api"
    text = explain._report("p", "n", {"workload": {"kind": "Deployment", "name": "api"}, "cause": "c", "next": "x", "deploy": None,
        "config_changes": [], "log": {"container": "api", "previous": True, "lines": ["connect postgres://u:hunter2@db failed"], "hit": 0}})
    assert "hunter2" not in text and "kubectl logs p -n n -c api --previous" in text


if __name__ == "__main__":
    test_error_line(); test_fix(); test_culprit_and_report()
    print("all explain checks passed")
