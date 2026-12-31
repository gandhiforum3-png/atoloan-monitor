"""
The "gcp" cloud provider: read-only health of one environment's Google Cloud resources,
for the hub's Cloud tab (interface: see aws_checks.py).

  Compute    VMs matching labels: running (not stopped, suspended, repairing), CPU (1 h peak)
  Cloud SQL  instances by name: runnable, not stopped, deletion protection, CPU (1 h peak),
             disk use (when auto-grow is off)
  Storage    buckets by name: public access prevention, no allUsers / allAuthenticatedUsers grant

  Backups (own section, for the Backups tab):
        Cloud SQL  automated backups on, newest successful backup, point-in-time recovery
        Storage    object versioning or soft delete (deleted / overwritten objects recoverable)
        Disks      newest snapshot of each disk of the VMs above (snapshot schedules count)

Config (one cluster's "cloud" block in hub-clusters.json):
  {"provider": "gcp", "project": "myapp-prod",
   "instance_labels": {"env": "prod"},              # {} = every VM in the project; omit to skip VMs
   "cloud_sql": ["myapp-postgres"], "buckets": ["myapp-uploads-prod"],
   "backup_max_age_hours": 36,                      # optional
   "disk_snapshots": false}                         # optional: don't expect disk snapshots

Credentials: Application Default Credentials. GKE workload identity, the VM's service
account, or GOOGLE_APPLICATION_CREDENTIALS (a key file). Read-only roles: Compute Viewer,
Cloud SQL Viewer, Monitoring Viewer (CPU / disk use), Storage Legacy Bucket Reader / a role
with storage.buckets.get and storage.buckets.getIamPolicy. VM disk use isn't read: Compute
Engine reports it only through the Ops Agent.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

from aws_checks import (CPU_BAD, CPU_TEXT, CPU_WARN, DISK_BAD, DISK_TEXT, DISK_WARN, SNAPSHOT_MAX_AGE_H,  # shared item / health helpers
                        _age_h, _item, _over, _try)

REQUIRED = ("project",)
INSTALL_HINT = "google-auth isn't installed: pip install -r scripts/requirements-hub.txt"
SCOPES = ["https://www.googleapis.com/auth/cloud-platform.read-only", "https://www.googleapis.com/auth/monitoring.read"]
COMPUTE = "https://compute.googleapis.com/compute/v1/projects/{p}"
SQL = "https://sqladmin.googleapis.com/v1/projects/{p}/instances/{i}"
GCS = "https://storage.googleapis.com/storage/v1/b/{b}"
MON = "https://monitoring.googleapis.com/v3/projects/{p}/timeSeries"
PUBLIC = {"allUsers", "allAuthenticatedUsers"}

Get = Callable[..., dict]       # get(url, params=None) -> JSON; raises on HTTP errors


def where(cfg: dict) -> str:
    return cfg["project"]


def clients(cfg: dict) -> Get:
    import google.auth      # hub-only dependency (requirements-hub.txt); imported here so the tests don't need it
    from google.auth.transport.requests import AuthorizedSession
    creds, _ = google.auth.default(scopes=SCOPES)
    session = AuthorizedSession(creds)

    def get(url: str, params: Optional[dict] = None) -> dict:
        r = session.get(url, params=params, timeout=30)
        if r.status_code >= 400:
            try:
                msg = r.json()["error"]["message"]
            except Exception:
                msg = r.text[:200]
            raise RuntimeError(f"HTTP {r.status_code}: {msg}")
        return r.json()
    return get


def _pages(get: Get, url: str, params: Optional[dict] = None):
    params = dict(params or {})
    while True:
        page = get(url, params)
        yield page
        if not page.get("nextPageToken"):
            return
        params["pageToken"] = page["nextPageToken"]


def _ts(s: Optional[str]) -> Optional[datetime]:
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def _tail(url: str) -> str:
    return (url or "").rsplit("/", 1)[-1]


def _disk_key(url: str) -> str:
    """Snapshot.sourceDisk and Instance.disks[].source spell the API host differently: compare from projects/ on."""
    return url[url.find("projects/"):] if "projects/" in (url or "") else url


def _series(get: Get, proj: str, metric: str, label: str, now: datetime, peak: bool) -> dict[str, float]:
    """Cloud Monitoring, last hour in 5 min maxima: resource label value -> % (peak: the worst 5 min, else the newest)."""
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    params = {"filter": f'metric.type = "{metric}"', "interval.startTime": (now - timedelta(hours=1)).strftime(fmt),
              "interval.endTime": now.strftime(fmt), "aggregation.alignmentPeriod": "300s",
              "aggregation.perSeriesAligner": "ALIGN_MAX"}
    out = {}
    for page in _pages(get, MON.format(p=proj), params):
        for ts in page.get("timeSeries", []):
            vals = [pt["value"]["doubleValue"] for pt in ts.get("points", []) if "doubleValue" in pt.get("value", {})]
            if vals:        # points come newest first; utilization is a 0–1 fraction
                out[ts["resource"]["labels"].get(label)] = (max(vals) if peak else vals[0]) * 100
    return out


def _instances(get: Get, cfg: dict) -> list[dict]:
    want = cfg.get("instance_labels") or {}
    out = []
    # shortcut: lists every VM in the project and filters labels here; use the API's filter if projects get huge.
    for page in _pages(get, COMPUTE.format(p=cfg["project"]) + "/aggregated/instances"):
        for scope in (page.get("items") or {}).values():
            out += [i for i in scope.get("instances", []) if all((i.get("labels") or {}).get(k) == v for k, v in want.items())]
    return out


def check_instances(instances: list[dict], cpu: Optional[dict] = None) -> list[dict]:
    """cpu: instance id -> 1 h peak %."""
    items = []
    for i in instances:
        st = i.get("status")
        peak = (cpu or {}).get(str(i.get("id")))
        p = ([] if st == "RUNNING" else
             [("bad", f"VM is {st.lower()}")] if st in ("STOPPED", "TERMINATED", "SUSPENDED") else
             [("warn", f"VM is {(st or 'unknown').lower()}")])
        p += _over(peak, CPU_WARN, CPU_BAD, CPU_TEXT)
        nics = i.get("networkInterfaces") or [{}]
        ips = [nics[0].get("networkIP")] + [a.get("natIP") for a in nics[0].get("accessConfigs", [])]
        items.append(_item("GCE instance", i["name"], p, id=str(i.get("id") or ""), state=st, sub=f"{_tail(i.get('zone'))}, {_tail(i.get('machineType'))}",
                           details=", ".join([x for x in ips if x] + ([f"CPU {peak:.0f}% (1 h peak)"] if peak is not None else [])) or "–",
                           cpu_peak=peak))
    return items


def check_sql(db: dict, cpu: Optional[float] = None, disk: Optional[float] = None) -> dict:
    """cpu: 1 h peak %, disk: % of the data disk used (None: no data)."""
    s = db.get("settings") or {}
    st = db.get("state")
    p = []
    if st != "RUNNABLE":
        p.append(("bad" if st in ("SUSPENDED", "FAILED", "MAINTENANCE_FAILED") else "warn", f"state is {(st or 'unknown').lower()}"))
    elif s.get("activationPolicy") == "NEVER":
        p.append(("bad", "instance is stopped (activation policy NEVER)"))
    p += _over(cpu, CPU_WARN, CPU_BAD, CPU_TEXT)
    if not s.get("storageAutoResize"):     # auto-grow on: Cloud SQL adds space before it fills
        p += _over(disk, DISK_WARN, DISK_BAD, DISK_TEXT)
    if not s.get("deletionProtectionEnabled"):
        p.append(("warn", "deletion protection is off"))
    ha = "high availability" if s.get("availabilityType") == "REGIONAL" else "single zone"
    return _item("Cloud SQL instance", db["name"], p, state=st, sub=f"{db.get('databaseVersion')}, {s.get('tier')}, {ha}",
                 details=f"{s.get('dataDiskSizeGb', '–')} GB disk" + (f", {disk:.0f}% used" if disk is not None else "")
                         + f", auto-grow {'on' if s.get('storageAutoResize') else 'off'}"
                         + (f", CPU {cpu:.0f}% (1 h peak)" if cpu is not None else ""),
                 cpu_peak=cpu, disk_used=disk)


def check_sql_backup(db: dict, latest: Optional[datetime], now: datetime, max_age_h: float) -> dict:
    bc = (db.get("settings") or {}).get("backupConfiguration") or {}
    pitr = bc.get("pointInTimeRecoveryEnabled") or bc.get("binaryLogEnabled")      # Postgres / MySQL
    p = []
    if not bc.get("enabled"):
        p.append(("bad", "automated backups are off"))
    elif latest is None:
        p.append(("bad", "no successful backup found"))
    elif now - latest > timedelta(hours=max_age_h):
        p.append(("warn", f"newest successful backup is {_age_h(now, latest)} old"))
    if bc.get("enabled") and not pitr:
        p.append(("warn", "point-in-time recovery is off: restores only reach the last backup"))
    kept = (bc.get("backupRetentionSettings") or {}).get("retainedBackups")
    return _item("Cloud SQL backups", db["name"], p, latest=latest.timestamp() if latest else None,
                 details=f"{kept or '–'} backups kept, point-in-time recovery "
                         + (f"{bc.get('transactionLogRetentionDays', '–')} days" if pitr else "off"))


def check_bucket(name: str, b: Any, iam: Any) -> dict:
    if isinstance(b, Exception):
        return _item("GCS bucket", name, [("bad", f"can't read bucket: {b}")])
    p = []
    public = [] if isinstance(iam, Exception) else sorted(
        {bd["role"] for bd in iam.get("bindings", []) if PUBLIC & set(bd.get("members", []))})
    if public:
        p.append(("bad", f"public: {', '.join(public)} granted to allUsers / allAuthenticatedUsers"))
    elif isinstance(iam, Exception):
        p.append(("warn", f"can't read bucket IAM policy: {iam}"))
    pap = (b.get("iamConfiguration") or {}).get("publicAccessPrevention")
    if pap != "enforced":
        p.append(("warn", f"public access prevention is {pap or 'not set'}, not enforced"))
    key = "customer-managed key" if (b.get("encryption") or {}).get("defaultKmsKeyName") else "Google-managed key"
    return _item("GCS bucket", name, p, sub=", ".join(x.lower() for x in (b.get("location"), b.get("storageClass")) if x),
                 details=f"public access prevention {pap or '–'}, {key}")


def check_bucket_recovery(name: str, b: Any) -> dict:
    if isinstance(b, Exception):
        return _item("GCS versioning", name, [("warn", f"can't read bucket: {b}")])
    ver = bool((b.get("versioning") or {}).get("enabled"))
    soft_s = int((b.get("softDeletePolicy") or {}).get("retentionDurationSeconds") or 0)
    p = [] if ver or soft_s else [("warn", "versioning and soft delete are off: a deleted or overwritten object can't be recovered")]
    return _item("GCS versioning", name, p, details=f"versioning {'on' if ver else 'off'}, soft delete "
                 + (f"{soft_s // 86400} days" if soft_s else "off"))


def check_disks(instances: list[dict], snaps: dict, now: datetime, max_age_h: float) -> list[dict]:
    """snaps: _disk_key(disk) -> newest READY snapshot time (absent: none)."""
    items = []
    for i in instances:
        for d in i.get("disks", []):
            if d.get("type") == "SCRATCH":      # a local SSD can't be snapshotted
                continue
            t = snaps.get(_disk_key(d.get("source", "")))
            p = ([("warn", "no snapshot: if this disk is lost, so is everything on it")] if t is None
                 else [("warn", f"newest snapshot is {_age_h(now, t)} old")] if now - t > timedelta(hours=max_age_h) else [])
            items.append(_item("Disk snapshots", f"{i['name']} {d.get('deviceName', '')}".strip(), p, id=_disk_key(d.get("source", "")),
                               latest=t.timestamp() if t else None, details=_tail(d.get("source", ""))))
    return items


def _raise(e: Exception):
    raise e


def check_env(cfg: dict, get: Get, now: Optional[datetime] = None) -> dict:
    """Blocking (requests): call through asyncio.to_thread."""
    now = now or datetime.now(timezone.utc)
    max_age = float(cfg.get("backup_max_age_hours") or SNAPSHOT_MAX_AGE_H)
    proj = cfg["project"]
    sections: dict[str, dict] = {}

    def section(name, title, fn):
        try:
            sections[name] = {"title": title, "items": fn(), "error": None}
        except Exception as e:
            sections[name] = {"title": title, "items": [], "error": f"{type(e).__name__}: {e}"[:300]}

    metric_errors = []

    def series(metric, label, peak):
        found = _try(_series, get, proj, metric, label, now, peak)
        if isinstance(found, Exception):
            metric_errors.append(f"{metric.split('/', 1)[1]}: {found}"[:200])
            return {}
        return found

    vms = dbs = None
    if "instance_labels" in cfg:
        found = _try(_instances, get, cfg)
        vms = None if isinstance(found, Exception) else found
        cpu = series("compute.googleapis.com/instance/cpu/utilization", "instance_id", True) if vms else {}
        section("compute", "Compute Engine VMs", lambda: check_instances(vms, cpu) if vms is not None else _raise(found))
    if cfg.get("cloud_sql"):
        dbs = [(n, _try(get, SQL.format(p=proj, i=n))) for n in cfg["cloud_sql"]]
        sql_cpu = series("cloudsql.googleapis.com/database/cpu/utilization", "database_id", True)
        sql_disk = series("cloudsql.googleapis.com/database/disk/utilization", "database_id", False)
        section("sql", "Cloud SQL", lambda: [check_sql(d, sql_cpu.get(f"{proj}:{n}"), sql_disk.get(f"{proj}:{n}")) if not isinstance(d, Exception)
                                             else _item("Cloud SQL instance", n, [("bad", f"can't read: {d}")]) for n, d in dbs])
    buckets = [(n, _try(get, GCS.format(b=n))) for n in cfg.get("buckets") or []]
    if buckets:
        section("storage", "Cloud Storage buckets",
                lambda: [check_bucket(n, b, _try(get, GCS.format(b=n) + "/iam")) for n, b in buckets])

    def backup_items():
        out, errors = [], []
        for n, d in dbs or []:
            if isinstance(d, Exception):
                continue
            runs = _try(get, SQL.format(p=proj, i=n) + "/backupRuns", {"maxResults": 30})
            if isinstance(runs, Exception):
                errors.append(f"Cloud SQL backups {n}: {runs}"[:300])
                continue
            done = [_ts(r.get("endTime")) for r in runs.get("items", []) if r.get("status") == "SUCCESSFUL" and r.get("endTime")]
            out.append(check_sql_backup(d, max(done) if done else None, now, max_age))
        out += [check_bucket_recovery(n, b) for n, b in buckets]
        if vms and cfg.get("disk_snapshots", True):
            try:
                newest: dict[str, datetime] = {}
                for page in _pages(get, COMPUTE.format(p=proj) + "/global/snapshots"):
                    for sn in page.get("items", []):
                        k, t = _disk_key(sn.get("sourceDisk", "")), _ts(sn.get("creationTimestamp"))
                        if sn.get("status") == "READY" and t and t > newest.get(k, datetime.min.replace(tzinfo=timezone.utc)):
                            newest[k] = t
                out += check_disks(vms, newest, now, max_age)
            except Exception as e:
                errors.append(f"Disk snapshots: {type(e).__name__}: {e}"[:300])
        return {"title": "Backups", "items": out, "error": "; ".join(errors) or None}
    if dbs or buckets or vms:
        try:
            sections["backups"] = backup_items()
        except Exception as e:
            sections["backups"] = {"title": "Backups", "items": [], "error": f"{type(e).__name__}: {e}"[:300]}

    items = [i for s in sections.values() for i in s["items"]]
    return {"checked_at": time.time(), "metrics_error": "; ".join(metric_errors) or None, "sections": sections,
            "summary": {"bad": sum(i["health"] == "bad" for i in items), "warn": sum(i["health"] == "warn" for i in items),
                        "errors": sum(1 for s in sections.values() if s["error"])}}
