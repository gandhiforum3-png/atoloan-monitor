"""
End-to-end scenarios against a real cluster with Pod Observer installed in
enforce mode (see e2e/run.sh). Standard library only.

Each scenario breaks a real workload and waits for the real outcome:
  1. bad deploy        -> watcher rolls the Deployment back automatically
  2. OOMKilled         -> memory limit raised, original recorded in an annotation
  3. opt-out label     -> diagnosed, but never touched
  4. restart           -> Pod Observer's own pod is deleted; state comes back from the ConfigMap
  5. startup noise     -> normal pod startups are never diagnosed as incidents
  plus: hung pod restarted, quota blocking pod creation escalated, maintenance
  pause honoured, dependency crash not restarted, liveness-killed slow starter
  gets a startup probe through the approval flow, missing Secret volume escalated,
  OOMKilled StatefulSet pod replaced, one bad replica restarted, slow starter fixed
  without approval, failed pod cleaned up, invalid image name rolled back, failed Job
  rerun, full volume grown, ExternalSecret synced, our own cordon undone, certificate
  retried, failing ExternalSecret synced before a pod needs it, restart after a config
  change, a node that breaks pods cordoned, a lost node cordoned and uncordoned,
  a volume grown before it's full, an overloaded app scaled up and back down.
Independent scenarios run in parallel; those that affect the whole cluster run after them.
"""

from __future__ import annotations

import json
import socket
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

NS = "e2e"
GOOD_IMAGE = "busybox:1.36"
BAD_IMAGE = "busybox:does-not-exist-e2e"
OPT_OUT = "pod-observer.io/auto-remediate"


def kubectl(*args: str, stdin: str | None = None, check: bool = True) -> str:
    r = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


def apply(obj: dict) -> None:
    kubectl("apply", "-f", "-", stdin=json.dumps(obj))


def get(kind: str, name: str, ns: str = NS) -> dict:
    return json.loads(kubectl("get", kind, name, "-n", ns, "-o", "json"))


def wait_for(what: str, check, timeout: float = 300, every: float = 5):
    deadline = time.time() + timeout * 2       # scenarios share the cluster and L1's slots
    last = None
    while time.time() < deadline:
        try:
            last = check()
            if last:
                return last
        except Exception as e:           # transient API / port-forward errors while things restart
            last = e
        time.sleep(every)
    raise AssertionError(f"timed out after {timeout * 2:.0f}s waiting for: {what} (last: {last!r})")


def deployment(name: str, image: str, command: list[str], memory: str | None = None, labels: dict | None = None,
               ns: str = NS, replicas: int = 1, container: dict | None = None, volumes: list | None = None) -> dict:
    resources = {"limits": {"memory": memory}, "requests": {"memory": "8Mi"}} if memory else {}
    return {
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "namespace": ns, "labels": labels or {}},
        "spec": {
            "replicas": replicas,
            "selector": {"matchLabels": {"app": name}},
            "template": {
                "metadata": {"labels": {"app": name}},
                "spec": {"terminationGracePeriodSeconds": 1, "volumes": volumes or [],
                         "containers": [{"name": "app", "image": image, "command": command, "resources": resources,
                                         **(container or {})}]},
            },
        },
    }


def exec_probe(path: str, **timing) -> dict:
    return {"exec": {"command": ["cat", path]}, "periodSeconds": 5, "failureThreshold": 1, **timing}


def one_node() -> str:
    """A node ordinary pods run on. For scenarios that share a directory through hostPath."""
    nodes = json.loads(kubectl("get", "nodes", "-o", "json"))["items"]
    return next(n["metadata"]["name"] for n in nodes if not any(t["effect"] == "NoSchedule" for t in n["spec"].get("taints", [])))


def template_image(name: str) -> str:
    return get("deployment", name)["spec"]["template"]["spec"]["containers"][0]["image"]


class API:
    """Port-forward to the Pod Observer Service; restart() after its pod is replaced."""

    def __init__(self):
        self.proc = None
        self.restart()

    def restart(self):
        if self.proc:
            self.proc.terminate()
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.proc = subprocess.Popen(["kubectl", "-n", "pod-observer", "port-forward", "svc/pod-observer", f"{self.port}:80"],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_for("port-forward to Pod Observer", lambda: self.get("/health", _retry=False), timeout=60, every=1)

    def get(self, path: str, method: str = "GET", body: dict | None = None, _retry: bool = True) -> dict:
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return json.loads(r.read())
        except OSError:
            # kubectl port-forward stalls under load; rebuild it once rather than wait out timeouts.
            if not _retry:
                raise
            self.restart()
            return self.get(path, method, body, _retry=False)

    def incident(self, prefix: str, ns: str = NS, where=lambda i: True):
        return next((i for i in self.get("/watch/history?limit=200")["items"]
                     if i["namespace"] == ns and i["pod"].startswith(prefix) and where(i)), None)

    def l1_action(self, action: str, target_prefix: str):
        """The automatic action L1 recorded in the action log, if any."""
        return next((a for a in self.get("/fix/log")["items"] if a["action"] == action and a["actor"] == "L1 (automatic)"
                     and a["result"]["namespace"] == NS and a["result"]["target"].startswith(target_prefix)), None)

    def history_for(self, prefix: str) -> list[dict]:
        return [i for i in self.get("/watch/history?limit=200")["items"] if i["namespace"] == NS and i["pod"].startswith(prefix)]

    def close(self):
        self.proc.terminate()


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

def bad_deploy_is_rolled_back(api: API) -> None:
    apply(deployment("bad-deploy", GOOD_IMAGE, ["sleep", "3600"]))
    kubectl("-n", NS, "rollout", "status", "deploy/bad-deploy", "--timeout=120s")
    kubectl("-n", NS, "set", "image", "deploy/bad-deploy", f"app={BAD_IMAGE}")
    wait_for("bad-deploy rolled back to the good image", lambda: template_image("bad-deploy") == GOOD_IMAGE)
    entry = wait_for("rollback recorded in incident history",
                     lambda: next((i for i in api.history_for("bad-deploy-") if "Bad deploy" in i["summary"]), None), timeout=120)
    assert entry["resolution"] == "resolved", entry
    logged = wait_for("rollback in the action log", lambda: api.l1_action("rollback_deployment", "bad-deploy"), timeout=30)
    assert logged["result"]["success"], logged
    kubectl("-n", NS, "rollout", "status", "deploy/bad-deploy", "--timeout=120s")


def oom_raises_memory_limit(api: API) -> None:
    # dd needs a 40 MiB buffer; the 32 Mi limit kills it; +50% (48 Mi) is enough.
    apply(deployment("oom", GOOD_IMAGE, ["sh", "-c", "dd if=/dev/zero of=/dev/null bs=40M count=1 && sleep 3600"], memory="32Mi"))

    def patched():
        d = get("deployment", "oom")
        limit = d["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"]
        originals = json.loads((d["metadata"].get("annotations") or {}).get("pod-observer.io/original-memory-limits", "{}"))
        return limit != "32Mi" and originals.get("app") == "32Mi" and limit

    limit = wait_for("memory limit raised with the original recorded", patched)
    assert limit == "48Mi", limit
    assert api.l1_action("patch_memory_limit", "oom"), "memory patch missing from the action log"
    assert not [i for i in api.history_for("oom-") if i["failure_class"] == "ProbeFailure"], \
        "a fresh OOMKill was misclassified as a probe failure"
    kubectl("-n", NS, "rollout", "status", "deploy/oom", "--timeout=180s")


def opted_out_workload_is_left_alone(api: API) -> None:
    apply(deployment("opted-out", GOOD_IMAGE, ["sleep", "3600"], labels={OPT_OUT: "false"}))
    kubectl("-n", NS, "rollout", "status", "deploy/opted-out", "--timeout=120s")
    kubectl("-n", NS, "set", "image", "deploy/opted-out", f"app={BAD_IMAGE}")
    entries = wait_for("opted-out incident diagnosed", lambda: api.history_for("opted-out-"), timeout=180)
    assert entries[0]["summary"].startswith("Diagnose only. Auto-remediation is off"), entries[0]["summary"]
    time.sleep(30)                        # give a (wrong) rollback, or a duplicate diagnosis. Every chance to happen
    assert template_image("opted-out") == BAD_IMAGE, "opted-out Deployment was changed"
    assert len(api.history_for("opted-out-")) == 1, "the same unchanged incident was diagnosed more than once"


def state_survives_restart(api: API) -> None:
    before = len(api.history_for(""))
    cm = get("configmap", "pod-observer-state", ns="pod-observer")
    budget = json.loads(cm["data"]["budget"])
    assert any(w == f"{NS}/bad-deploy" for _, w in budget), budget
    old_pod = kubectl("-n", "pod-observer", "get", "pod", "-l", "app.kubernetes.io/name=pod-observer",
                      "-o", "jsonpath={.items[0].metadata.name}")
    kubectl("-n", "pod-observer", "delete", "pod", old_pod, "--wait=true")
    kubectl("-n", "pod-observer", "rollout", "status", "deploy/pod-observer", "--timeout=180s")
    api.restart()
    after = len(api.history_for(""))
    assert after >= before > 0, (before, after)
    assert api.get("/watch/status")["state"]["persisted"] is True


def normal_startups_are_not_incidents(api: API) -> None:
    time.sleep(30)                        # Pod Observer's replacement pod has just started (previous scenario)
    # Real system-pod failures are fair game (a freshly started cluster's storage-provisioner can
    # genuinely crash while the API server comes up). What must never appear is "probe failure"
    # noise from pods that were only briefly not-ready while starting.
    noise = [i for i in api.get("/watch/history?limit=200")["items"]
             if i["namespace"] in ("pod-observer", "kube-system") and i["failure_class"] == "ProbeFailure"]
    assert not noise, f"normal startups diagnosed as probe failures: {noise}"


def hung_pod_is_restarted(api: API) -> None:
    # Ready for 30 s, then its readiness check starts failing forever. A hung app.
    apply(deployment("hung", GOOD_IMAGE, ["sh", "-c", "touch /tmp/ready; sleep 30; rm /tmp/ready; sleep 3600"],
                     container={"readinessProbe": exec_probe("/tmp/ready")}))
    logged = wait_for("hung pod restarted by L1", lambda: api.l1_action("restart_pod", "hung-"), timeout=300)
    assert logged["result"]["success"], logged
    entry = wait_for("recorded as a hung pod", lambda: api.incident("hung-", where=lambda i: "Hung pod" in i["summary"]), timeout=120)
    assert entry["resolution"] == "resolved", entry


def quota_blocking_pod_creation_is_escalated(api: API) -> None:
    kubectl("create", "namespace", "e2e-quota", check=False)
    apply({"apiVersion": "v1", "kind": "ResourceQuota", "metadata": {"name": "one-pod", "namespace": "e2e-quota"},
           "spec": {"hard": {"pods": "1"}}})
    apply(deployment("quota", GOOD_IMAGE, ["sleep", "3600"], ns="e2e-quota", replicas=2))
    entry = wait_for("workload-level incident for pods that can't be created",
                     lambda: api.incident("quota", ns="e2e-quota", where=lambda i: i.get("kind") == "Deployment"), timeout=180)
    assert entry["failure_class"] == "WorkloadFailure" and "quota" in entry["summary"].lower(), entry


def maintenance_pause_blocks_fixes(api: API) -> None:
    api.get("/pause", "POST", {"minutes": 10, "reason": "e2e maintenance"})
    try:
        apply(deployment("paused", GOOD_IMAGE, ["sleep", "3600"]))
        kubectl("-n", NS, "rollout", "status", "deploy/paused", "--timeout=120s")
        kubectl("-n", NS, "set", "image", "deploy/paused", f"app={BAD_IMAGE}")
        entry = wait_for("paused incident diagnosed", lambda: api.incident("paused-"), timeout=180)
        assert "paused cluster-wide" in entry["summary"], entry["summary"]
        time.sleep(20)
        assert template_image("paused") == BAD_IMAGE, "a fix was applied during the maintenance window"
    finally:
        api.get("/pause", "DELETE")


def dependency_crash_is_not_restarted(api: API) -> None:
    apply(deployment("dep-crash", GOOD_IMAGE,
                     ["sh", "-c", "echo 'dial tcp 10.96.0.99:5432: connect: connection refused'; exit 1"]))
    entry = wait_for("dependency crash escalated",
                     lambda: api.incident("dep-crash-", where=lambda i: "dependency is unreachable" in i["summary"]), timeout=180)
    assert entry["resolution"] == "escalated", entry
    assert not api.l1_action("restart_pod", "dep-crash"), "restarted a pod whose dependency is down"


def liveness_kills_get_an_approved_startup_probe(api: API) -> None:
    # Needs 45 s to start, but liveness kills it after ~15 s: a restart loop that restarts can't fix.
    apply(deployment("slow-start", GOOD_IMAGE, ["sh", "-c", "sleep 45; touch /tmp/alive; sleep 3600"],
                     container={"livenessProbe": exec_probe("/tmp/alive", initialDelaySeconds=5, failureThreshold=2)}))
    entry = wait_for("startup probe proposed for approval",
                     lambda: api.incident("slow-start-", where=lambda i: (i.get("proposed_fix") or {}).get("action") == "patch_startup_probe"),
                     timeout=240)
    assert entry["resolution"] == "needs_human", entry
    assert not api.l1_action("restart_pod", "slow-start"), "restarted instead of proposing"
    fix = entry["proposed_fix"]["params"]
    result = api.get("/fix/patch_startup_probe", "POST", {"namespace": NS, "deployment": fix["deployment"],
                                                          "kind": fix["kind"], "container": fix["container"], "dry_run": False})
    assert result["success"], result
    probe = get("deployment", "slow-start")["spec"]["template"]["spec"]["containers"][0].get("startupProbe")
    assert probe and probe["failureThreshold"] == 30, probe
    kubectl("-n", NS, "rollout", "status", "deploy/slow-start", "--timeout=240s")


def missing_secret_volume_is_escalated(api: API) -> None:
    apply(deployment("no-secret", GOOD_IMAGE, ["sleep", "3600"],
                     container={"volumeMounts": [{"name": "creds", "mountPath": "/creds"}]},
                     volumes=[{"name": "creds", "secret": {"secretName": "does-not-exist-e2e"}}]))
    entry = wait_for("stuck ContainerCreating escalated",
                     lambda: api.incident("no-secret-", where=lambda i: i["failure_class"] == "ContainerCreatingStuck"), timeout=240)
    assert entry["resolution"] == "escalated", entry


def oomkilled_statefulset_pod_is_replaced(api: API) -> None:
    # Kubernetes never replaces a StatefulSet pod that didn't get Ready, so the new limit must be brought to it.
    d = deployment("sts-oom", GOOD_IMAGE, ["sh", "-c", "dd if=/dev/zero of=/dev/null bs=40M count=1 && touch /tmp/ready && sleep 3600"],
                   memory="32Mi", container={"readinessProbe": exec_probe("/tmp/ready")})
    d["kind"] = "StatefulSet"
    d["spec"]["serviceName"] = "sts-oom"
    apply(d)
    wait_for("the running pod to have the new limit",
             lambda: get("pod", "sts-oom-0")["spec"]["containers"][0]["resources"]["limits"]["memory"] == "48Mi")
    kubectl("-n", NS, "rollout", "status", "sts/sts-oom", "--timeout=240s")


def one_bad_replica_is_restarted(api: API) -> None:
    # The first pod to take the lock never gets Ready; every other one does.
    d = deployment("odd", GOOD_IMAGE, ["sh", "-c", "mkdir /shared/lock || touch /tmp/ready; sleep 3600"], replicas=2,
                     container={"readinessProbe": exec_probe("/tmp/ready"), "volumeMounts": [{"name": "s", "mountPath": "/shared"}]},
                     volumes=[{"name": "s", "hostPath": {"path": f"/tmp/odd-{int(time.time())}", "type": "DirectoryOrCreate"}}])
    d["spec"]["template"]["spec"]["nodeSelector"] = {"kubernetes.io/hostname": one_node()}
    apply(d)
    entry = wait_for("the bad replica restarted", lambda: api.incident("odd-", where=lambda i: "Only this pod was failing" in i["summary"]))
    assert entry["resolution"] == "resolved", entry


def slow_starter_gets_a_startup_probe_by_itself(api: API) -> None:
    apply(deployment("slow-ready", GOOD_IMAGE, ["sh", "-c", "sleep 45; touch /tmp/alive; sleep 3600"],
                     container={"livenessProbe": exec_probe("/tmp/alive", initialDelaySeconds=5, failureThreshold=2),
                                "readinessProbe": exec_probe("/tmp/alive")}))
    entry = wait_for("startup probe applied", lambda: api.incident("slow-ready-", where=lambda i: "slow starter" in i["summary"]), timeout=300)
    assert entry["resolution"] == "resolved" and api.l1_action("patch_startup_probe", "slow-ready"), entry


def failed_pod_is_cleaned_up(api: API) -> None:
    apply(deployment("shutdown", GOOD_IMAGE, ["sleep", "3600"]))
    kubectl("-n", NS, "rollout", "status", "deploy/shutdown", "--timeout=120s")
    pod = kubectl("-n", NS, "get", "pod", "-l", "app=shutdown", "-o", "jsonpath={.items[0].metadata.name}")
    # What the kubelet writes when its node shuts down.
    kubectl("-n", NS, "patch", "pod", pod, "--subresource=status", "--type=merge", "-p", json.dumps(
        {"status": {"phase": "Failed", "reason": "Terminated", "message": "Pod was terminated in response to imminent node shutdown."}}))
    wait_for("the failed pod deleted", lambda: not kubectl("-n", NS, "get", "pod", pod, "--ignore-not-found"), timeout=120)
    entry = wait_for("recorded", lambda: api.incident(pod, where=lambda i: i["failure_class"] == "PodFailed"), timeout=120)
    assert entry["resolution"] == "resolved", entry


def invalid_image_name_is_rolled_back(api: API) -> None:
    apply(deployment("bad-name", GOOD_IMAGE, ["sleep", "3600"]))
    kubectl("-n", NS, "rollout", "status", "deploy/bad-name", "--timeout=120s")
    kubectl("-n", NS, "set", "image", "deploy/bad-name", "app=Not A:Valid/Image")
    wait_for("rolled back", lambda: template_image("bad-name") == GOOD_IMAGE, timeout=180)


def job(name: str, script: str, annotations: dict) -> dict:
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": NS, "annotations": annotations},
            "spec": {"backoffLimit": 0, "template": {"spec": {
                "restartPolicy": "Never", "nodeSelector": {"kubernetes.io/hostname": one_node()}, "volumes": [{"name": "s", "hostPath": {"path": f"/tmp/{name}-{int(time.time())}", "type": "DirectoryOrCreate"}}],
                "containers": [{"name": "job", "image": GOOD_IMAGE, "command": ["sh", "-c", script],
                                "volumeMounts": [{"name": "s", "mountPath": "/shared"}]}]}}}}


def failed_job_is_rerun_if_allowed(api: API) -> None:
    fails_once = "mkdir /shared/ran && exit 1; exit 0"
    apply(job("rerun-me", fails_once, {"pod-observer.io/allow": "rerun-job"}))
    apply(job("leave-me", fails_once, {}))
    wait_for("the rerun reported as successful", lambda: api.incident("rerun-me", where=lambda i: i["resolution"] == "resolved"))
    wait_for("the other Job escalated", lambda: api.incident("leave-me", where=lambda i: i["resolution"] == "escalated"))
    jobs = [j["metadata"]["name"] for j in json.loads(kubectl("-n", NS, "get", "jobs", "-o", "json"))["items"]]
    assert sum(j.startswith("rerun-me-rerun-") for j in jobs) == 1 and not any(j.startswith("leave-me-") for j in jobs), jobs


def full_volume_is_grown_up_to_its_cap(api: API) -> None:
    # kind's storage can't really expand, so this plays the storage driver: it reports the new size once L1 asked for it.
    apply({"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass", "metadata": {"name": "e2e-expandable"}, "provisioner": "rancher.io/local-path",
           "volumeBindingMode": "WaitForFirstConsumer", "allowVolumeExpansion": True})
    apply({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "full", "namespace": NS},
           "spec": {"accessModes": ["ReadWriteOnce"], "storageClassName": "e2e-expandable", "resources": {"requests": {"storage": "1Gi"}}}})
    d = deployment("full", GOOD_IMAGE, ["sh", "-c", "mkdir /data/ran || sleep 3600; echo 'write /data/wal: no space left on device'; rmdir /data/ran; exit 1"],
                   container={"volumeMounts": [{"name": "d", "mountPath": "/data"}]},
                   volumes=[{"name": "d", "persistentVolumeClaim": {"claimName": "full"}}])
    d["metadata"]["annotations"] = {"pod-observer.io/max-volume-size": "2Gi"}
    apply(d)
    wait_for("the claim grown", lambda: get("pvc", "full")["spec"]["resources"]["requests"]["storage"] == "2Gi")
    kubectl("-n", NS, "patch", "pvc", "full", "--subresource=status", "--type=merge", "-p", '{"status": {"capacity": {"storage": "2Gi"}}}')
    logged = wait_for("growth in the action log", lambda: api.l1_action("grow_volume", "full"), timeout=200)
    assert logged["result"]["success"], logged


def filling_volume_is_grown_early(api: API) -> None:
    # A `local` volume reports the node's disk, which is always over this run's 1% threshold (not /tmp: that's an empty tmpfs in kind).
    apply({"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass", "metadata": {"name": "e2e-local"}, "provisioner": "kubernetes.io/no-provisioner",
           "volumeBindingMode": "WaitForFirstConsumer", "allowVolumeExpansion": True})
    apply({"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": "e2e-filling"}, "spec": {
        "capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"], "storageClassName": "e2e-local", "persistentVolumeReclaimPolicy": "Retain",
        "local": {"path": "/var/lib"}, "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [
            {"key": "kubernetes.io/hostname", "operator": "In", "values": [one_node()]}]}]}}}})
    apply({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "filling", "namespace": NS},
           "spec": {"accessModes": ["ReadWriteOnce"], "storageClassName": "e2e-local", "resources": {"requests": {"storage": "1Gi"}}}})
    d = deployment("filling", GOOD_IMAGE, ["sleep", "3600"], container={"volumeMounts": [{"name": "d", "mountPath": "/data"}]},
                   volumes=[{"name": "d", "persistentVolumeClaim": {"claimName": "filling"}}])
    d["metadata"]["annotations"] = {"pod-observer.io/max-volume-size": "2Gi"}
    apply(d)
    wait_for("the claim grown", lambda: get("pvc", "filling")["spec"]["resources"]["requests"]["storage"] == "2Gi", timeout=240)
    kubectl("-n", NS, "patch", "pvc", "filling", "--subresource=status", "--type=merge", "-p", '{"status": {"capacity": {"storage": "2Gi"}}}')
    entry = wait_for("recorded", lambda: api.incident("filling", where=lambda i: i["failure_class"] == "VolumeFilling" and i["resolution"] == "resolved"), timeout=200)
    assert "% full" in entry["summary"], entry
    restarts = json.loads(kubectl("-n", NS, "get", "pods", "-l", "app=filling", "-o", "json"))["items"][0]["status"]["containerStatuses"][0]["restartCount"]
    assert restarts == 0, "the app was touched"


def overloaded_app_is_scaled_up_and_back(api: API) -> None:
    d = deployment("busy", GOOD_IMAGE, ["sh", "-c", "while true; do while [ -e /tmp/busy ]; do :; done; sleep 1; done"], container={
        "resources": {"requests": {"cpu": "50m"}, "limits": {"cpu": "100m"}},
        "readinessProbe": {"exec": {"command": ["sh", "-c", "[ ! -e /tmp/busy ]"]}, "periodSeconds": 2, "failureThreshold": 1, "timeoutSeconds": 5}})
    d["metadata"]["annotations"] = {"pod-observer.io/max-replicas": "2"}
    apply(d)
    kubectl("-n", NS, "rollout", "status", "deploy/busy", "--timeout=120s")
    time.sleep(10)                                                            # clearly Ready first, then overloaded
    pod = kubectl("-n", NS, "get", "pods", "-l", "app=busy", "-o", "jsonpath={.items[0].metadata.name}")
    kubectl("-n", NS, "exec", pod, "--", "touch", "/tmp/busy")
    replicas = lambda: get("deploy", "busy")["spec"]["replicas"]
    wait_for("scaled up", lambda: replicas() == 2, timeout=400)
    kubectl("-n", NS, "exec", pod, "--", "rm", "/tmp/busy")
    wait_for("scaled back", lambda: replicas() == 1, timeout=500)
    entry = wait_for("recorded", lambda: api.incident("busy", where=lambda i: i["failure_class"] == "LoadPassed"), timeout=120)
    assert entry["resolution"] == "resolved", entry


def external_secret_is_synced(api: API) -> None:
    # Plays External Secrets: answers the force-sync annotation by writing the Secret and a new refreshTime.
    group = "external-secrets.io"
    crd(group, "externalsecrets", "ExternalSecret")
    apply({"apiVersion": f"{group}/v1", "kind": "ExternalSecret", "metadata": {"name": "creds", "namespace": NS}, "spec": {"target": {"name": "from-es"}}})
    apply(deployment("needs-es", GOOD_IMAGE, ["sleep", "3600"], container={"envFrom": [{"secretRef": {"name": "from-es"}}]}))
    wait_for("a forced sync", lambda: "force-sync" in (get("externalsecret", "creds")["metadata"].get("annotations") or {}), every=2)
    kubectl("-n", NS, "create", "secret", "generic", "from-es", "--from-literal=A=1")
    kubectl("-n", NS, "patch", "externalsecret", "creds", "--subresource=status", "--type=merge", "-p", json.dumps(
        {"status": {"refreshTime": "2026-01-01T00:00:00Z", "conditions": [{"type": "Ready", "status": "True"}]}}))
    entry = wait_for("resolved by the sync", lambda: api.incident("needs-es-", where=lambda i: "External Secrets" in i["summary"]))
    assert entry["resolution"] == "resolved", entry


def crd(group: str, plural: str, kind: str, scope: str = "Namespaced") -> None:
    apply({"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": {"name": f"{plural}.{group}"},
           "spec": {"group": group, "scope": scope, "names": {"plural": plural, "singular": kind.lower(), "kind": kind},
                    "versions": [{"name": "v1", "served": True, "storage": True, "subresources": {"status": {}},
                                  "schema": {"openAPIV3Schema": {"type": "object", "x-kubernetes-preserve-unknown-fields": True}}}]}})
    kubectl("wait", "--for=condition=Established", f"crd/{plural}.{group}", "--timeout=60s")


def set_status(resource: str, name: str, status: dict) -> None:
    kubectl("-n", NS, "patch", resource, name, "--subresource=status", "--type=merge", "-p", json.dumps({"status": status}))


LONG_AGO = "2026-01-01T00:00:00Z"
READY = {"conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": LONG_AGO}]}
NOT_READY = {"conditions": [{"type": "Ready", "status": "False", "reason": "Failed", "message": "e2e", "lastTransitionTime": LONG_AGO}]}


def stuck_certificate_is_retried(api: API) -> None:
    # Plays cert-manager: issues once the Issuing condition is set.
    group = "cert-manager.io"
    for args in (("clusterissuers", "ClusterIssuer", "Cluster"), ("issuers", "Issuer"), ("certificates", "Certificate")):
        crd(group, *args)
    apply({"apiVersion": f"{group}/v1", "kind": "Issuer", "metadata": {"name": "ca", "namespace": NS}, "spec": {}})
    apply({"apiVersion": f"{group}/v1", "kind": "Certificate", "metadata": {"name": "web-tls", "namespace": NS},
           "spec": {"secretName": "web-tls", "issuerRef": {"name": "ca", "kind": "Issuer"}}})
    set_status("issuers.cert-manager.io", "ca", READY)
    set_status("certificates.cert-manager.io", "web-tls", {**NOT_READY, "lastFailureTime": LONG_AGO})

    def conditions():
        return {c["type"]: c["status"] for c in get("certificates.cert-manager.io", "web-tls")["status"]["conditions"]}
    wait_for("a renewal triggered", lambda: conditions().get("Issuing") == "True", timeout=120, every=2)
    assert conditions()["Ready"] == "False", "the other conditions were lost"
    set_status("certificates.cert-manager.io", "web-tls", READY)
    wait_for("recorded as resolved", lambda: api.incident("web-tls", where=lambda i: i["resolution"] == "resolved"), timeout=120)


def failing_external_secret_is_synced_early(api: API) -> None:
    group = "external-secrets.io"
    for args in (("clustersecretstores", "ClusterSecretStore", "Cluster"), ("secretstores", "SecretStore"), ("externalsecrets", "ExternalSecret")):
        crd(group, *args)
    apply({"apiVersion": f"{group}/v1", "kind": "SecretStore", "metadata": {"name": "store", "namespace": NS}, "spec": {}})
    apply({"apiVersion": f"{group}/v1", "kind": "ExternalSecret", "metadata": {"name": "unused", "namespace": NS},
           "spec": {"secretStoreRef": {"name": "store", "kind": "SecretStore"}, "target": {"name": "unused"}}})
    set_status("secretstores.external-secrets.io", "store", READY)
    set_status("externalsecrets.external-secrets.io", "unused", NOT_READY)
    wait_for("a forced sync", lambda: "force-sync" in (get("externalsecret", "unused")["metadata"].get("annotations") or {}), timeout=120, every=2)
    set_status("externalsecrets.external-secrets.io", "unused", {**READY, "refreshTime": LONG_AGO})
    wait_for("recorded as resolved", lambda: api.incident("unused", where=lambda i: i["resolution"] == "resolved"), timeout=120)


def config_change_restarts_if_allowed(api: API) -> None:
    def config(value: str) -> None:
        apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "settings", "namespace": NS}, "data": {"MODE": value}})
    config("old")
    for name, allow in (("follows", "restart-on-config-change"), ("ignores", "")):
        d = deployment(name, GOOD_IMAGE, ["sleep", "3600"], container={"envFrom": [{"configMapRef": {"name": "settings"}}]})
        d["metadata"]["annotations"] = {"pod-observer.io/allow": allow}
        apply(d)
        kubectl("-n", NS, "rollout", "status", f"deploy/{name}", "--timeout=120s")
    time.sleep(2)
    config("new")
    entry = wait_for("the restart recorded", lambda: api.incident("follows", where=lambda i: i["failure_class"] == "ConfigChanged"), timeout=150)
    assert entry["resolution"] == "resolved", entry
    mode = lambda name: kubectl("-n", NS, "exec", f"deploy/{name}", "--", "printenv", "MODE").strip()
    assert (mode("follows"), mode("ignores")) == ("new", "old"), (mode("follows"), mode("ignores"))


def node_that_breaks_pods_is_cordoned(api: API) -> None:
    kubectl("-n", NS, "delete", "deploy,sts,job", "--all", "--wait=true")        # earlier scenarios' pods run fine on every node
    own = kubectl("-n", "pod-observer", "get", "pod", "-l", "app.kubernetes.io/name=pod-observer", "-o", "jsonpath={.items[0].spec.nodeName}")
    nodes = json.loads(kubectl("get", "nodes", "-l", "!node-role.kubernetes.io/control-plane", "-o", "json"))["items"]
    bad = next(n["metadata"]["name"] for n in nodes if n["metadata"]["name"] != own)
    names = [f"spread-{i}" for i in range(6)]
    for name in names:
        d = deployment(name, GOOD_IMAGE, ["sh", "-c", f'[ "$NODE" = {bad} ] || touch /tmp/ready; sleep 3600'], replicas=2,
                       container={"readinessProbe": exec_probe("/tmp/ready"),
                                  "env": [{"name": "NODE", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}}]})
        d["spec"]["template"]["spec"]["affinity"] = {"podAntiAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [{
            "weight": 100, "podAffinityTerm": {"topologyKey": "kubernetes.io/hostname", "labelSelector": {"matchLabels": {"app": name}}}}]}}
        apply(d)
    try:
        wait_for(f"{bad} cordoned", lambda: get("node", bad)["spec"].get("unschedulable"), timeout=240)
        entry = wait_for("recorded", lambda: api.incident(bad, ns=""), timeout=120)
        assert entry["failure_class"] == "NodeSuspect" and entry["resolution"] == "escalated", entry
        for name in names:
            kubectl("-n", NS, "rollout", "status", f"deploy/{name}", "--timeout=240s")
        cordoned = [n["metadata"]["name"] for n in json.loads(kubectl("get", "nodes", "-o", "json"))["items"] if n["spec"].get("unschedulable")]
        assert cordoned == [bad], cordoned
    finally:
        kubectl("uncordon", bad)


def own_cordon_is_undone(api: API) -> None:
    node = kubectl("get", "nodes", "-o", "jsonpath={.items[0].metadata.name}")
    unschedulable = lambda: json.loads(kubectl("get", "node", node, "-o", "json"))["spec"].get("unschedulable", False)
    try:
        kubectl("cordon", node)                                   # someone else's: stays
        time.sleep(40)
        assert unschedulable(), "undid a cordon that wasn't Pod Observer's"
        kubectl("annotate", "node", node, "pod-observer.io/cordoned=1")
        wait_for("our cordon undone", lambda: not unschedulable(), timeout=90)
    finally:
        kubectl("uncordon", node)


def lost_node_is_cordoned_and_comes_back(api: API) -> None:
    own = kubectl("-n", "pod-observer", "get", "pod", "-l", "app.kubernetes.io/name=pod-observer", "-o", "jsonpath={.items[0].spec.nodeName}")
    nodes = json.loads(kubectl("get", "nodes", "-l", "!node-role.kubernetes.io/control-plane", "-o", "json"))["items"]
    node = next(n["metadata"]["name"] for n in nodes if n["metadata"]["name"] != own)
    cordoned = lambda: get("node", node)["spec"].get("unschedulable", False)
    kubelet = lambda what: subprocess.run(["docker", "exec", node, "systemctl", what, "kubelet"], check=True)      # its nodes are containers
    kubelet("stop")
    try:
        wait_for(f"{node} cordoned", cordoned, timeout=240)
        entry = wait_for("recorded", lambda: api.incident(node, ns="", where=lambda i: i["failure_class"] == "NodeNotReady"), timeout=60)
        assert entry["resolution"] == "escalated" and "L1 cordoned it" in entry["summary"], entry
        kubelet("start")
        wait_for("uncordoned once it's back", lambda: not cordoned(), timeout=240)
    finally:
        kubelet("start")
        kubectl("uncordon", node)


PARALLEL = [bad_deploy_is_rolled_back, oom_raises_memory_limit, opted_out_workload_is_left_alone,
            hung_pod_is_restarted, quota_blocking_pod_creation_is_escalated,
            dependency_crash_is_not_restarted, liveness_kills_get_an_approved_startup_probe,
            missing_secret_volume_is_escalated, oomkilled_statefulset_pod_is_replaced, one_bad_replica_is_restarted,
            slow_starter_gets_a_startup_probe_by_itself, failed_pod_is_cleaned_up, invalid_image_name_is_rolled_back,
            failed_job_is_rerun_if_allowed, full_volume_is_grown_up_to_its_cap, external_secret_is_synced,
            stuck_certificate_is_retried, failing_external_secret_is_synced_early, config_change_restarts_if_allowed,
            filling_volume_is_grown_early, overloaded_app_is_scaled_up_and_back]
ONE_BY_ONE = [maintenance_pause_blocks_fixes, own_cordon_is_undone, state_survives_restart, normal_startups_are_not_incidents,
              node_that_breaks_pods_is_cordoned, lost_node_is_cordoned_and_comes_back]
SCENARIOS = PARALLEL + ONE_BY_ONE


def run_scenario(scenario) -> bool:
    t0, api = time.time(), None
    try:
        api = API()
        scenario(api)
        print(f"PASS {scenario.__name__} ({time.time() - t0:.0f}s)", flush=True)
        return True
    except Exception as e:
        print(f"FAIL {scenario.__name__} ({time.time() - t0:.0f}s): {e}", flush=True)
        return False
    finally:
        if api:
            api.close()


def main() -> int:
    kubectl("create", "namespace", NS, check=False)
    try:
        with ThreadPoolExecutor(8) as pool:
            passed = list(pool.map(run_scenario, PARALLEL))
        passed += [run_scenario(s) for s in ONE_BY_ONE]
        failed = passed.count(False)
    finally:
        kubectl("delete", "namespace", NS, "e2e-quota", "--wait=false", check=False)
    if failed:
        print(kubectl("-n", "pod-observer", "logs", "deploy/pod-observer", "--tail=150", check=False))
    print(f"{len(SCENARIOS) - failed}/{len(SCENARIOS)} scenarios passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
