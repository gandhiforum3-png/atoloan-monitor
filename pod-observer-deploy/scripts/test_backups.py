"""
Self-checks for backups.py: which CronJobs count as backups, age / suspended / never ran /
failed latest run, custom max age, volumes covered by a backup job / snapshot / opt-out,
node-local wording, and get_backups wiring with fake kubectl output. No cluster.

    python test_backups.py
"""

import asyncio
from datetime import datetime, timezone

import backups as B

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc).timestamp()
iso = lambda h: datetime.fromtimestamp(NOW - h * 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def cj(name="db-backup", ns="db", ok_h=5, created_h=500, suspend=False, labels=None, ann=None):
    return {"metadata": {"name": name, "namespace": ns, "creationTimestamp": iso(created_h), "labels": labels or {}, "annotations": ann or {}},
            "spec": {"schedule": "0 3 * * *", "suspend": suspend},
            "status": {"lastSuccessfulTime": iso(ok_h) if ok_h is not None else None, "lastScheduleTime": iso(1)}}


def job(name, owner="db-backup", ns="db", created_h=1, failed=False):
    return {"metadata": {"name": name, "namespace": ns, "creationTimestamp": iso(created_h),
                         "ownerReferences": [{"kind": "CronJob", "name": owner}]},
            "status": {"conditions": [{"type": "Failed", "status": "True", "message": "BackoffLimitExceeded"}] if failed else []}}


assert B.is_backup_cronjob(cj()) and B.is_backup_cronjob(cj(name="pg-dump")) and B.is_backup_cronjob(cj(name="nightly", labels={B.LABEL: "true"}))
assert not B.is_backup_cronjob(cj(name="cleanup"))

ok = B.check_cronjob(cj(), [job("j1", created_h=5)], NOW)
assert ok["health"] == "ok" and ok["schedule"] == "0 3 * * *" and ok["max_age_h"] == 36, ok
assert B.check_cronjob(cj(ok_h=40), [], NOW)["problems"] == ["last good backup was 40 h ago (allowed: 36 h)"]
assert B.check_cronjob(cj(ok_h=40, ann={B.MAX_AGE_ANN: "200"}), [], NOW)["health"] == "ok"      # weekly backup
assert B.check_cronjob(cj(ok_h=40, ann={B.MAX_AGE_ANN: "x"}), [], NOW)["max_age_h"] == 36       # bad annotation -> default
assert B.check_cronjob(cj(ok_h=None, created_h=2), [], NOW)["health"] == "warn"                 # new, not run yet
assert B.check_cronjob(cj(ok_h=None), [], NOW)["problems"] == ["has never completed a run"]
assert B.check_cronjob(cj(suspend=True), [], NOW)["health"] == "bad"
f = B.check_cronjob(cj(), [job("j1", created_h=30), job("j2", failed=True), job("other", owner="x", failed=True, created_h=0)], NOW)
assert f["health"] == "warn" and f["problems"] == ["latest run j2 failed: BackoffLimitExceeded"], f

pvc = lambda name="data", ns="db", ann=None: {"metadata": {"name": name, "namespace": ns, "annotations": ann or {}},
                                            "spec": {"volumeName": "pv-1", "storageClassName": "local-path", "resources": {"requests": {"storage": "10Gi"}}},
                                            "status": {"phase": "Bound"}}
local_pv = {"metadata": {"name": "pv-1"}, "spec": {"hostPath": {"path": "/var/lib/rancher"},
            "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "kubernetes.io/hostname", "values": ["ip-10-0-1-5"]}]}]}}}}
ebs_pv = {"metadata": {"name": "pv-1"}, "spec": {"csi": {"driver": "ebs.csi.aws.com"}}}
v = B.check_volume(pvc(), local_pv, set(), None, NOW)
assert v["health"] == "warn" and "on ip-10-0-1-5's own disk" in v["problems"][0] and v["node_local"], v
assert "own disk" not in B.check_volume(pvc(), ebs_pv, set(), None, NOW)["problems"][0]
assert B.check_volume(pvc(), local_pv, {"db"}, None, NOW)["covered_by"] == "backup job in namespace"
assert B.check_volume(pvc(), ebs_pv, set(), NOW - 3600, NOW)["covered_by"] == "VolumeSnapshot"
assert B.check_volume(pvc(), ebs_pv, set(), NOW - 50 * 3600, NOW)["health"] == "warn"            # snapshot too old
assert B.check_volume(pvc(ann={B.LABEL: "none"}), local_pv, set(), None, NOW)["health"] == "ok"

# get_backups wiring: suspended backup job doesn't cover its namespace; snapshots CRD missing is fine
async def fake_list(resource):
    return {"cronjobs.batch": (True, [cj(suspend=True), cj(name="cleanup", ns="app")], None),
            "jobs.batch": (True, [], None),
            "persistentvolumeclaims": (True, [pvc(), {**pvc("tmp"), "status": {"phase": "Pending"}}], None),
            "persistentvolumes": (True, [local_pv], None),
            "volumesnapshots.snapshot.storage.k8s.io": (False, [], None)}[resource]
B._list = fake_list
r = asyncio.run(B.get_backups())
assert [i["name"] for i in r["cronjobs"]["items"]] == ["db-backup"] and r["cronjobs"]["items"][0]["health"] == "bad", r
assert [i["name"] for i in r["volumes"]["items"]] == ["data"] and r["volumes"]["items"][0]["health"] == "warn", r     # Pending skipped
assert r["volumes"]["snapshots_installed"] is False and r["summary"] == {"bad": 1, "warn": 1, "errors": 0}, r["summary"]

print("backups ok")
