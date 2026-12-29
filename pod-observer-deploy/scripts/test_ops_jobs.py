"""
Self-checks for ops_jobs.py: template validation, parameter checks (pattern, required,
unknown, newline), the Job built from a workload (one container, no init steps or probes,
own labels, params as env), the run flow (reason required, server dry run before the real
create, a refused dry run stops it), run listing, and logs only for our own Jobs. No cluster.

    python test_ops_jobs.py
"""

import asyncio
import json

import ops_jobs as O

T = {"name": "reset-admin-2fa", "namespace": "dealer-prod", "from": {"kind": "Deployment", "name": "dealer-api"},
     "container": "api", "command": ["python", "-m", "scripts.create_admin_user"],
     "args": ["--reset-2fa", "--email", "$(EMAIL)"],
     "params": [{"name": "EMAIL", "pattern": r"[^@\s]+@[^@\s]+\.[a-z]+"}]}
MIG = {"name": "run-migrations", "namespace": "app-prod", "from": {"kind": "Deployment", "name": "api"},
       "container": "migrate", "command": ["python", "scripts/run_migrations.py"]}

# ---- template validation ----
assert set(O.load_templates(json.dumps([T, MIG]))) == {"reset-admin-2fa", "run-migrations"}
assert O.load_templates("") == {} and O.load_templates(None) == {}
for bad, why in [({**T, "name": "Bad_Name"}, "name"), ({**T, "namespace": ""}, "namespace"),
                 ({**T, "from": {"kind": "Pod", "name": "x"}}, "kind"), ({**T, "command": "python x"}, "command string"),
                 ({**T, "params": [{"name": "email", "pattern": "x"}]}, "param name"),
                 ({**T, "params": [{"name": "EMAIL"}]}, "no pattern"), ({**T, "params": [{"name": "EMAIL", "pattern": "("}]}, "bad regex")]:
    try:
        O.load_templates(json.dumps([bad]))
        raise AssertionError(f"accepted template with bad {why}")
    except O.OpsError:
        pass
try:
    O.load_templates(json.dumps([T, T]))
    raise AssertionError("duplicate accepted")
except O.OpsError:
    pass

# ---- params ----
t = O.load_templates(json.dumps([T]))["reset-admin-2fa"]
assert O.check_params(t, {"EMAIL": "a@b.com"}) == {"EMAIL": "a@b.com"}
for bad in [{}, {"EMAIL": ""}, {"EMAIL": "nope"}, {"EMAIL": "a@b.com; rm -rf /"}, {"EMAIL": "a@b.com\nX"},
            {"EMAIL": "a@b.com", "OTHER": "1"}, {"EMAIL": "a" * 300 + "@b.com"}]:
    try:
        O.check_params(t, bad)
        raise AssertionError(f"accepted params {bad}")
    except O.OpsError:
        pass
d = O.load_templates(json.dumps([{**T, "params": [{"name": "LIMIT", "pattern": r"\d+", "default": "10"}]}]))["reset-admin-2fa"]
assert O.check_params(d, {}) == {"LIMIT": "10"}

# ---- the Job ----
SRC = {"spec": {"template": {"metadata": {"labels": {"app": "dealer-api"}}, "spec": {
    "serviceAccountName": "dealer", "nodeName": "n1", "imagePullSecrets": [{"name": "reg"}],
    "volumes": [{"name": "cfg", "configMap": {"name": "cfg"}}],
    "initContainers": [{"name": "create-db", "image": "postgres:16"}],
    "containers": [
        {"name": "api", "image": "reg/dealer:prod", "ports": [{"containerPort": 8000}],
         "livenessProbe": {"httpGet": {"path": "/hello"}}, "readinessProbe": {}, "envFrom": [{"secretRef": {"name": "db"}}],
         "env": [{"name": "PGHOST", "value": "db"}, {"name": "EMAIL", "value": "old"}], "volumeMounts": [{"name": "cfg", "mountPath": "/c"}]},
        {"name": "sidecar", "image": "proxy"}]}}}}
job = O.build_job(t, SRC, {"EMAIL": "a@b.com"}, "ticket 42", now=1797500000)
pod = job["spec"]["template"]["spec"]
c = pod["containers"][0]
assert job["metadata"]["name"] == "ops-reset-admin-2fa-20261217-093320" and job["metadata"]["namespace"] == "dealer-prod", job["metadata"]
assert len(pod["containers"]) == 1 and "initContainers" not in pod and "nodeName" not in pod and pod["restartPolicy"] == "Never"
assert c["image"] == "reg/dealer:prod" and c["command"] == T["command"] and c["args"] == T["args"]
assert not ({"livenessProbe", "readinessProbe", "ports"} & set(c)), c.keys()
assert c["env"] == [{"name": "PGHOST", "value": "db"}, {"name": "EMAIL", "value": "a@b.com"}], c["env"]   # param overrides
assert c["envFrom"] == [{"secretRef": {"name": "db"}}] and pod["serviceAccountName"] == "dealer" and pod["volumes"]
assert job["spec"]["template"]["metadata"]["labels"] == {"app.kubernetes.io/managed-by": "pod-observer", O.LABEL: "reset-admin-2fa"}
assert "app" not in job["spec"]["template"]["metadata"]["labels"]        # never behind the app's Service
assert job["spec"]["backoffLimit"] == 0 and job["spec"]["ttlSecondsAfterFinished"] == 7 * 86400
assert job["metadata"]["annotations"]["pod-observer.io/reason"] == "ticket 42"
mig = O.load_templates(json.dumps([MIG]))["run-migrations"]
SRC_INIT = {"spec": {"template": {"spec": {"initContainers": [{"name": "migrate", "image": "reg/api:1", "env": [{"name": "OWNER", "value": "1"}]}],
                                           "containers": [{"name": "api", "image": "reg/api:1"}]}}}}
mj = O.build_job(mig, SRC_INIT, {}, "r")
assert mj["spec"]["template"]["spec"]["containers"][0]["env"] == [{"name": "OWNER", "value": "1"}]   # init container as source
try:
    O.build_job(mig, SRC, {}, "r")
    raise AssertionError("missing container accepted")
except O.OpsError as e:
    assert "api, sidecar, create-db" in str(e), e

# ---- run flow ----
O.TEMPLATES = O.load_templates(json.dumps([T]))
created = []
async def kj(*args):
    if args[:2] == ("get", "deployment"):
        return 0, SRC, ""
    if args[:2] == ("get", "job"):
        return (0, {"metadata": {"labels": {O.LABEL: "x"}}}, "") if args[2] == "ours" else (0, {"metadata": {"labels": {}}}, "")
    if args[:2] == ("get", "jobs"):
        return 0, {"items": [
            {"metadata": {"name": "j1", "namespace": "dealer-prod", "labels": {O.LABEL: "reset-admin-2fa"},
                          "annotations": {"pod-observer.io/reason": "r", "pod-observer.io/params": '{"EMAIL": "a@b.com"}'}},
             "status": {"startTime": "2026-12-17T10:00:00Z", "completionTime": "2026-12-17T10:01:00Z",
                        "conditions": [{"type": "Complete", "status": "True"}]}},
            {"metadata": {"name": "j2", "namespace": "dealer-prod", "labels": {O.LABEL: "reset-admin-2fa"}},
             "status": {"startTime": "2026-12-17T11:00:00Z", "failed": 1,
                        "conditions": [{"type": "Failed", "status": "True", "message": "BackoffLimitExceeded"}]}}]}, ""
    return 1, {}, "unexpected"
refuse = [False]
async def create(manifest, dry_run):
    created.append(dry_run)
    if dry_run and refuse[0]:
        return 1, 'jobs.batch is forbidden: User "system:serviceaccount:pod-observer:pod-observer" cannot create'
    return 0, f"job.batch/{manifest['metadata']['name']}"
O._kubectl_json, O._create = kj, create
async def logs_stub(*args):
    return 0, "migrated 3 tables", ""
O._kubectl = logs_stub

run = lambda **kw: asyncio.run(O.run("reset-admin-2fa", {"EMAIL": "a@b.com"}, kw.get("reason", "ticket 42"), kw.get("dry_run", False)))
try:
    run(reason="  ")
    raise AssertionError("empty reason accepted")
except O.OpsError:
    pass
r = run(dry_run=True)
assert r["ok"] and r["dry_run"] and created == [True] and r["manifest"]["kind"] == "Job", r
created.clear()
r = run()
assert r["ok"] and not r["dry_run"] and created == [True, False] and r["message"].startswith("Started job.batch/ops-reset-admin-2fa-"), r
created.clear(); refuse[0] = True
r = run()
assert not r["ok"] and created == [True] and "forbidden" in r["message"], r     # refused dry run: never created

v = asyncio.run(O.runs())
assert [(x["job"], x["state"]) for x in v["items"]] == [("j2", "failed"), ("j1", "succeeded")], v
assert v["items"][1]["params"] == {"EMAIL": "a@b.com"} and v["items"][1]["finished"] - v["items"][1]["started"] == 60
assert v["items"][0]["failure"] == "BackoffLimitExceeded"
assert asyncio.run(O.logs("dealer-prod", "ours")) == "migrated 3 tables"
for ns, job_name in [("dealer-prod", "theirs"), ("kube-system", "ours")]:
    try:
        asyncio.run(O.logs(ns, job_name))
        raise AssertionError(f"logs of {ns}/{job_name} allowed")
    except O.OpsError:
        pass

print("ops jobs ok")
