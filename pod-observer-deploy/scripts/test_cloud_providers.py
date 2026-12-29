"""
Self-checks for gcp_checks.py and azure_checks.py with a fake REST API (no SDKs, no network):
VM state, databases, buckets / storage accounts, backups (database backups, versioning or
soft delete, disk snapshots, the disk_snapshots opt-out), CPU / disk metrics (peak vs newest,
auto-grow mutes disk use, a failed metrics call is metrics_error only), paging, an unreadable
resource doesn't hide the rest, and the hub runs both providers.

    python test_cloud_providers.py
"""

import asyncio
from datetime import datetime, timezone

import azure_checks as Z
import gcp_checks as G

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


def fake(routes: dict):
    """url (+ pageToken) -> JSON, or a function of params; an Exception value is raised. Records the calls."""
    calls = []

    def get(url, params=None):
        key = url + (f"#{params['pageToken']}" if params and params.get("pageToken") else "")
        calls.append(key)
        r = routes[key]
        r = r(params) if callable(r) else r
        if isinstance(r, Exception):
            raise r
        return r
    get.calls = calls
    return get


def by_name(report, section):
    return {i["name"]: i for i in report["sections"][section]["items"]}


# ---------------------------------------------------------------- GCP
P = "https://compute.googleapis.com/compute/v1/projects/p1"
SQLU = "https://sqladmin.googleapis.com/v1/projects/p1/instances"
GCS = "https://storage.googleapis.com/storage/v1/b"
DISK = "https://www.googleapis.com/compute/v1/projects/p1/zones/us-central1-a/disks"
vm = lambda name, status, env="prod", disk=None: {
    "id": f"id-{name}", "name": name, "status": status, "labels": {"env": env}, "zone": f"{P}/zones/us-central1-a",
    "machineType": f"{P}/zones/us-central1-a/machineTypes/e2-small",
    "networkInterfaces": [{"networkIP": "10.0.0.2", "accessConfigs": [{"natIP": "34.1.1.1"}]}],
    "disks": [{"deviceName": "boot", "source": f"{DISK}/{disk or name}"}]}
GROUTES = {
    f"{P}/aggregated/instances": {"items": {"zones/us-central1-a": {"instances": [vm("web", "RUNNING"), vm("dev-box", "RUNNING", env="dev")]}},
                                  "nextPageToken": "t2"},
    f"{P}/aggregated/instances#t2": {"items": {"zones/us-central1-b": {"instances": [vm("worker", "TERMINATED")]},
                                               "zones/europe-west1-b": {"warning": {"code": "NO_RESULTS_ON_PAGE"}}}},
    f"{SQLU}/pg": {"name": "pg", "state": "RUNNABLE", "databaseVersion": "POSTGRES_16", "settings": {
        "tier": "db-custom-2-8192", "availabilityType": "REGIONAL", "deletionProtectionEnabled": True, "dataDiskSizeGb": "20",
        "backupConfiguration": {"enabled": True, "pointInTimeRecoveryEnabled": True, "transactionLogRetentionDays": 7,
                                "backupRetentionSettings": {"retainedBackups": 7}}}},
    f"{SQLU}/pg/backupRuns": {"items": [{"status": "SUCCESSFUL", "endTime": "2026-12-15T03:10:00.123Z"},
                                        {"status": "FAILED", "endTime": "2026-12-15T11:00:00Z"}]},
    f"{SQLU}/legacy": {"name": "legacy", "state": "RUNNABLE", "databaseVersion": "MYSQL_8_0",
                       "settings": {"tier": "db-f1-micro", "activationPolicy": "NEVER", "backupConfiguration": {"enabled": False}}},
    f"{SQLU}/legacy/backupRuns": {},
    f"{SQLU}/gone": RuntimeError("HTTP 404: The Cloud SQL instance does not exist."),
    f"{GCS}/private": {"location": "US", "storageClass": "STANDARD", "iamConfiguration": {"publicAccessPrevention": "enforced"},
                       "versioning": {"enabled": True}},
    f"{GCS}/private/iam": {"bindings": [{"role": "roles/storage.objectViewer", "members": ["serviceAccount:a@p1.iam.gserviceaccount.com"]}]},
    f"{GCS}/site": {"location": "US", "iamConfiguration": {"publicAccessPrevention": "inherited"},
                    "softDeletePolicy": {"retentionDurationSeconds": "604800"}},
    f"{GCS}/site/iam": {"bindings": [{"role": "roles/storage.objectViewer", "members": ["allUsers"]}]},
    f"{GCS}/scratch": {"location": "US", "iamConfiguration": {"publicAccessPrevention": "enforced"},
                       "softDeletePolicy": {"retentionDurationSeconds": "0"}},
    f"{GCS}/scratch/iam": {"bindings": []},
    f"{P}/global/snapshots": {"items": [
        {"sourceDisk": "https://compute.googleapis.com/compute/v1/projects/p1/zones/us-central1-a/disks/web", "status": "READY",
         "creationTimestamp": "2026-12-15T02:00:00.000-08:00"},
        {"sourceDisk": f"{DISK}/web", "status": "CREATING", "creationTimestamp": "2026-12-15T11:59:00Z"},
        {"sourceDisk": f"{DISK}/worker", "status": "READY", "creationTimestamp": "2026-12-10T00:00:00Z"}]},
}
MON = "https://monitoring.googleapis.com/v3/projects/p1/timeSeries"
series = lambda label, key, *vals: {"resource": {"labels": {label: key}}, "points": [{"value": {"doubleValue": v}} for v in vals]}
GMETRICS = {     # points newest first, 0–1 fractions
    "compute.googleapis.com/instance/cpu/utilization": [series("instance_id", "id-web", 0.30, 0.88)],
    "cloudsql.googleapis.com/database/cpu/utilization": [series("database_id", "p1:pg", 0.2, 0.6)],
    "cloudsql.googleapis.com/database/disk/utilization": [series("database_id", "p1:pg", 0.5, 0.99), series("database_id", "p1:legacy", 0.97)],
}
GROUTES[MON] = lambda params: {"timeSeries": GMETRICS[params["filter"].split('"')[1]]}
GCFG = {"provider": "gcp", "project": "p1", "instance_labels": {"env": "prod"},
        "cloud_sql": ["pg", "legacy", "gone"], "buckets": ["private", "site", "scratch"]}

r = G.check_env(GCFG, fake(GROUTES), NOW)
vms = by_name(r, "compute")
assert set(vms) == {"web", "worker"}, vms                     # paged; dev-box filtered out by label
assert r["metrics_error"] is None, r["metrics_error"]
assert vms["web"]["health"] == "warn" and vms["web"]["problems"] == ["CPU at 88% (1 h peak)"], vms["web"]     # peak, not newest
assert vms["web"]["sub"] == "us-central1-a, e2-small" and vms["web"]["details"] == "10.0.0.2, 34.1.1.1, CPU 88% (1 h peak)"
assert vms["worker"]["health"] == "bad" and vms["worker"]["problems"] == ["VM is terminated"]
sql = by_name(r, "sql")
assert sql["pg"]["health"] == "ok", sql["pg"]                  # disk: the newest 50 %, not the older 99 %
assert sql["pg"]["details"] == "20 GB disk, 50% used, auto-grow off, CPU 60% (1 h peak)", sql["pg"]["details"]
assert sql["legacy"]["health"] == "bad" and "stopped" in sql["legacy"]["problems"][0] and "deletion protection is off" in sql["legacy"]["problems"]
assert "disk 97% full" in sql["legacy"]["problems"] and sql["legacy"]["cpu_peak"] is None
assert sql["gone"]["health"] == "bad" and "does not exist" in sql["gone"]["problems"][0]
st = by_name(r, "storage")
assert st["private"]["health"] == "ok", st["private"]
assert st["site"]["health"] == "bad" and st["site"]["problems"][0].startswith("public: roles/storage.objectViewer"), st["site"]
assert st["scratch"]["health"] == "ok"
b = by_name(r, "backups")
assert b["pg"]["health"] == "ok" and b["pg"]["latest"] == datetime(2026, 12, 15, 3, 10, 0, 123000, tzinfo=timezone.utc).timestamp(), b["pg"]
assert b["pg"]["details"] == "7 backups kept, point-in-time recovery 7 days"
assert b["legacy"]["health"] == "bad" and b["legacy"]["problems"] == ["automated backups are off"], b["legacy"]
assert "gone" not in b                                         # already reported as unreadable above
assert b["private"]["health"] == "ok" and b["site"]["health"] == "ok" and b["site"]["details"] == "versioning off, soft delete 7 days"
assert b["scratch"]["health"] == "warn" and "can't be recovered" in b["scratch"]["problems"][0]
assert b["web boot"]["health"] == "ok", b["web boot"]          # READY snapshot 2 h old (other host spelling, tz offset); CREATING one ignored
assert b["worker boot"]["health"] == "warn" and "days old" in b["worker boot"]["problems"][0]
assert r["sections"]["compute"]["title"] == "Compute Engine VMs" and r["summary"]["bad"] == 5, r["summary"]

g = fake(GROUTES)
r = G.check_env({**GCFG, "disk_snapshots": False}, g, NOW)
assert f"{P}/global/snapshots" not in g.calls and not any(i["kind"] == "Disk snapshots" for i in r["sections"]["backups"]["items"])

r = G.check_env({**GCFG, "buckets": []}, fake({**GROUTES, MON: RuntimeError("HTTP 403: monitoring denied")}), NOW)
assert "HTTP 403: monitoring denied" in r["metrics_error"] and by_name(r, "compute")["web"]["health"] == "ok" and not r["sections"]["sql"]["error"]
sql = by_name(r, "sql")
assert sql["pg"]["details"] == "20 GB disk, auto-grow off", sql["pg"]
r = G.check_env({**GCFG, "cloud_sql": [], "buckets": []}, fake({**GROUTES, f"{P}/aggregated/instances": RuntimeError("HTTP 403: denied")}), NOW)
assert r["sections"]["compute"]["error"] == "RuntimeError: HTTP 403: denied" and "backups" not in r["sections"], r["sections"]

# A local SSD can't be snapshotted: nothing to warn about.
import gcp_checks
assert gcp_checks.check_disks([{"name": "vm", "disks": [{"type": "SCRATCH", "deviceName": "local-ssd-0"}]}], {}, datetime.now(timezone.utc), 36) == []

# ---------------------------------------------------------------- Azure
RG = "/subscriptions/s1/resourceGroups/rg1"
DISKID = f"{RG}/providers/Microsoft.Compute/disks"
azvm = lambda name, env="prod", data=(): {
    "id": f"{RG}/providers/Microsoft.Compute/virtualMachines/{name}", "name": name, "location": "eastus", "tags": {"env": env},
    "properties": {"hardwareProfile": {"vmSize": "Standard_B2s"}, "storageProfile": {
        "osDisk": {"name": f"{name}-os", "managedDisk": {"id": f"{DISKID}/{name}-os"}},
        "dataDisks": [{"name": d, "managedDisk": {"id": f"{DISKID}/{d}"}} for d in data]}}}
view = lambda power, prov="succeeded": {"statuses": [{"code": f"ProvisioningState/{prov}"}, {"code": f"PowerState/{power}"}]}
PG = f"{RG}/providers/Microsoft.DBforPostgreSQL/flexibleServers"
MY = f"{RG}/providers/Microsoft.DBforMySQL/flexibleServers"
SA = f"{RG}/providers/Microsoft.Storage/storageAccounts"
ZROUTES = {
    f"{RG}/providers/Microsoft.Compute/virtualMachines": {"value": [azvm("web", data=["web-data"]), azvm("dev", env="dev")],
                                                          "nextLink": "https://management.azure.com/next1?api-version=2024-07-01"},
    "https://management.azure.com/next1?api-version=2024-07-01": {"value": [azvm("batch")]},
    f"{RG}/providers/Microsoft.Compute/virtualMachines/web/instanceView": view("running"),
    f"{RG}/providers/Microsoft.Compute/virtualMachines/batch/instanceView": view("deallocated", "failed/AllocationFailed"),
    f"{PG}/pg": {"id": f"{PG}/pg", "name": "pg", "sku": {"name": "Standard_B1ms"}, "properties": {
        "state": "Ready", "version": "16", "storage": {"storageSizeGB": 32, "autoGrow": "Enabled"}, "highAvailability": {"mode": "ZoneRedundant"},
        "backup": {"backupRetentionDays": 7, "geoRedundantBackup": "Disabled", "earliestRestoreDate": "2026-12-08T12:00:00.1234567+00:00"}}},
    f"{PG}/pg/backups": {"value": [{"properties": {"completedTime": "2026-12-15T01:00:00.1234567+00:00"}},
                                   {"properties": {"completedTime": "2026-12-14T01:00:00+00:00"}}]},
    f"{MY}/my": {"id": f"{MY}/my", "name": "my", "sku": {"name": "Standard_B1s"}, "properties": {"state": "Stopped", "version": "8.0.21",
                                                                                                "backup": {"backupRetentionDays": 7}}},
    f"{MY}/my/backups": {"value": [{"properties": {"completedTime": "2026-12-11T01:00:00Z"}}]},
    f"{SA}/goodacct": {"id": f"{SA}/goodacct", "location": "eastus", "sku": {"name": "Standard_GRS"},
                       "properties": {"allowBlobPublicAccess": False, "supportsHttpsTrafficOnly": True, "minimumTlsVersion": "TLS1_2"}},
    f"{SA}/goodacct/blobServices/default": {"properties": {"isVersioningEnabled": True, "deleteRetentionPolicy": {"enabled": True, "days": 7}}},
    f"{SA}/openacct": {"id": f"{SA}/openacct", "location": "eastus", "sku": {"name": "Standard_LRS"},
                       "properties": {"allowBlobPublicAccess": True, "minimumTlsVersion": "TLS1_0"}},
    f"{SA}/openacct/blobServices/default": {"properties": {"deleteRetentionPolicy": {"enabled": False}}},
    "/subscriptions/s1/providers/Microsoft.Compute/snapshots": {"value": [
        {"properties": {"creationData": {"sourceResourceId": f"{DISKID}/WEB-OS"}, "timeCreated": "2026-12-15T06:00:00.1234567Z", "provisioningState": "Succeeded"}},
        {"properties": {"creationData": {"sourceResourceId": f"{DISKID}/web-data"}, "timeCreated": "2026-12-15T11:00:00Z", "provisioningState": "Failed"}}]},
}
INS = "/providers/Microsoft.Insights/metrics"
metric = lambda **m: {"value": [{"name": {"value": k}, "timeseries": [{"data": [{"maximum": v} for v in vals]}]} for k, vals in m.items()]}
ZROUTES.update({     # data oldest first; None = no sample in that 5 min
    f"{RG}/providers/Microsoft.Compute/virtualMachines/web{INS}": metric(**{"Percentage CPU": [10, 50, None]}),
    f"{RG}/providers/Microsoft.Compute/virtualMachines/batch{INS}": RuntimeError("HTTP 403: no metrics"),
    f"{PG}/pg{INS}": metric(cpu_percent=[20, 40], storage_percent=[99]),
    f"{MY}/my{INS}": metric(cpu_percent=[], storage_percent=[97, 88]),
})
ZCFG = {"provider": "azure", "subscription_id": "s1", "resource_group": "rg1", "vm_tags": {"env": "prod"},
        "postgres": ["pg"], "mysql": ["my"], "storage_accounts": ["goodacct", "openacct"]}

r = Z.check_env(ZCFG, fake(ZROUTES), NOW)
vms = by_name(r, "vms")
assert set(vms) == {"web", "batch"}, vms                       # paged via nextLink; dev filtered out by tag
assert vms["web"]["health"] == "ok" and vms["web"]["sub"] == "eastus, Standard_B2s" and vms["web"]["cpu_peak"] == 50
assert vms["web"]["details"] == "provisioning succeeded, CPU 50% (1 h peak)"
assert r["metrics_error"] == "batch: HTTP 403: no metrics", r["metrics_error"]
assert vms["batch"]["health"] == "bad" and vms["batch"]["problems"] == ["VM is deallocated", "provisioning failed"], vms["batch"]
db = by_name(r, "databases")
assert db["pg"]["health"] == "ok" and db["pg"]["sub"] == "PostgreSQL 16, Standard_B1ms, HA ZoneRedundant", db["pg"]   # 99 % but auto-grow
assert db["pg"]["details"] == "32 GB storage, 99% used, auto-grow on, CPU 40% (1 h peak)", db["pg"]["details"]
assert db["my"]["health"] == "bad" and db["my"]["problems"] == ["state is stopped", "disk 88% full"], db["my"]   # newest, not 97
assert db["my"]["cpu_peak"] is None
sa = by_name(r, "storage")
assert sa["goodacct"]["health"] == "ok"
assert sa["openacct"]["health"] == "bad" and len(sa["openacct"]["problems"]) == 2, sa["openacct"]
b = by_name(r, "backups")
assert b["pg"]["health"] == "ok" and "restore back to 2026-12-08 12:00 UTC" in b["pg"]["details"], b["pg"]
assert b["my"]["health"] == "warn" and "4 days old" in b["my"]["problems"][0], b["my"]
assert b["goodacct"]["health"] == "ok" and b["openacct"]["health"] == "warn"
assert b["web web-os"]["health"] == "ok", b["web web-os"]      # disk id compared case-insensitively
assert b["web web-data"]["health"] == "warn" and "Azure Backup" in b["web web-data"]["problems"][0]   # failed snapshot doesn't count
assert b["batch batch-os"]["latest"] is None

g = fake(ZROUTES)
r = Z.check_env({**ZCFG, "disk_snapshots": False}, g, NOW)
assert not any("snapshots" in c for c in g.calls)
r = Z.check_env({**ZCFG, "vm_tags": None}, fake({**ZROUTES, f"{PG}/pg/backups": RuntimeError("HTTP 403: no")}), NOW)
assert "dev" in by_name(r, "vms") and "HTTP 403" in r["sections"]["backups"]["error"] and "my" in by_name(r, "backups")
assert Z._ts("2026-12-15T01:00:00") == datetime(2026, 12, 15, 1, tzinfo=timezone.utc)

# ---------------------------------------------------------------- hub runs both
import hub

sent = []
async def send(text, event):
    sent.append(text)
hub._send = send
for cfg, routes, sect in ((GCFG, GROUTES, "storage"), (ZCFG, ZROUTES, "storage")):
    c = hub.Cluster({"name": "x", "url": "http://x", "cloud": cfg})
    c._cloud_client = fake(routes)
    asyncio.run(hub.check_cloud(c))
    assert c.cloud["sections"][sect]["items"] and any(k.startswith("backups/") for k in c.cloud_levels), c.cloud
    assert hub.CLOUD_PROVIDERS[cfg["provider"]].where(cfg) in ("p1", "rg1")
assert sent == []                                              # first poll is the baseline

print("cloud providers ok")
