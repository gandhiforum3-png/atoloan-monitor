"""
The "aws" cloud provider: read-only health of one environment's AWS resources, for the
hub's Cloud tab. A provider module (this, gcp_checks.py, azure_checks.py) gives the hub
REQUIRED (config keys), INSTALL_HINT, where(cfg) (shown next to the provider's name),
clients(cfg) and check_env(cfg, clients) -> {"sections": {name: {"title", "items", "error"}}}.
Items in a section named "backups" show on the Backups tab. The dashboard has its own
columns for AWS; other providers' items fill "sub" and "details" for the generic table.


  EC2   instances matching tags: running, both status checks passing, CPU (1 h max)
  RDS   instances by identifier: available, free storage, CPU, connections,
        deletion protection
  SES   the region's account: sending enabled, out of the sandbox, quota used,
        bounce / complaint rate; listed identities verified with DKIM
  S3    listed buckets: every public-access block on, default encryption

  Backups (own section, for the Backups tab):
        RDS   automated backups on, newest automated snapshot, point-in-time restore lag
        S3    versioning on (deleted / overwritten files recoverable)
        EBS   newest snapshot of each disk of the EC2 instances above. On k3s that
              disk holds the cluster state and any local volumes (in-cluster databases)

Config (one cluster's "cloud" block in hub-clusters.json):
  {"provider": "aws", "region": "us-east-1", "profile": "myapp",                         # profile optional
   "ec2_tags": {"Environment": "prod", "Project": "myapp"},
   "rds": ["myapp-postgres-prod"], "s3": ["myapp-uploads-prod"],
   "ses_identities": ["example.com"],                                 # omit a key to skip that check
   "backup_max_age_hours": 36,                                        # optional: newest snapshot older than this warns
   "disk_snapshots": false}                                           # optional: don't expect EBS snapshots (e.g. AWS Backup)

Every call is a Describe / Get: see docs in README for the IAM policy. Each item gets
health ok / warn / bad and plain-language problems, like the cluster add-ons.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

CPU_WARN, CPU_BAD = 85.0, 95.0
STORAGE_WARN, STORAGE_BAD = 0.15, 0.05          # free fraction of allocated RDS storage
SNAPSHOT_MAX_AGE_H = 36                         # daily automated snapshots: older than this means they stopped
RESTORE_LAG_WARN_M, RESTORE_LAG_BAD_H = 30, 6    # RDS keeps its latest restorable time within ~5 min
BOUNCE_WARN, BOUNCE_BAD = 0.05, 0.10            # AWS reviews an account at 5 %, may pause sending at 10 %
COMPLAINT_WARN, COMPLAINT_BAD = 0.001, 0.005    # … and at 0.1 % / 0.5 %
QUOTA_WARN = 0.8


def _worst(levels) -> str:
    return max(levels, key=["ok", "warn", "bad"].index, default="ok")


def _item(kind: str, name: str, problems: list[tuple[str, str]], **fields) -> dict:
    """problems: (level, text) pairs -> health = the worst level."""
    return {"kind": kind, "name": name, **fields, "health": _worst(l for l, _ in problems),
            "problems": [t for _, t in problems]}


def _over(pct: Optional[float], warn: float, bad: float, text: str) -> list[tuple[str, str]]:
    """A percentage at or past warn / bad -> one problem, text.format(pct). None (no data) -> none."""
    lvl = None if pct is None else "bad" if pct >= bad else "warn" if pct >= warn else None
    return [(lvl, text.format(pct))] if lvl else []


CPU_TEXT = "CPU at {:.0f}% (1 h peak)"
DISK_WARN, DISK_BAD = (1 - STORAGE_WARN) * 100, (1 - STORAGE_BAD) * 100     # % used, same bar as RDS free storage
DISK_TEXT = "disk {:.0f}% full"


REQUIRED = ("region",)


def where(cfg: dict) -> str:
    return cfg["region"]

INSTALL_HINT = "boto3 isn't installed: pip install -r scripts/requirements-hub.txt"


def clients(cfg: dict) -> Callable[[str], Any]:
    import boto3        # hub-only dependency (requirements-hub.txt); imported here so the tests don't need it
    session = boto3.session.Session(profile_name=cfg.get("profile"), region_name=cfg.get("region"))
    cache: dict[str, Any] = {}

    def client(service: str) -> Any:
        if service not in cache:
            cache[service] = session.client(service)
        return cache[service]
    return client


def _metrics(cw, queries: list[tuple[str, str, str, list, str]], now: datetime) -> dict[str, Optional[float]]:
    """One GetMetricData for everything: (id, namespace, metric, dimensions, stat) -> latest value (None if no data)."""
    if not queries:
        return {}
    resp = cw.get_metric_data(
        MetricDataQueries=[{"Id": qid, "MetricStat": {"Metric": {"Namespace": ns, "MetricName": m, "Dimensions": dims},
                                                      "Period": 300, "Stat": stat}, "ReturnData": True}
                           for qid, ns, m, dims, stat in queries],
        StartTime=now - timedelta(hours=1), EndTime=now, ScanBy="TimestampDescending")
    out = {}
    for r in resp.get("MetricDataResults", []):
        vals = r.get("Values") or []
        out[r["Id"]] = (max(vals) if r["Id"].startswith("cpu") else vals[0]) if vals else None   # CPU: worst 5 min in the hour
    return out


def _ec2(client, cfg) -> tuple[list[dict], dict, list]:
    filters = [{"Name": f"tag:{k}", "Values": [v]} for k, v in (cfg.get("ec2_tags") or {}).items()]
    reservations = client("ec2").describe_instances(Filters=filters)["Reservations"]
    instances = [i for r in reservations for i in r["Instances"] if i["State"]["Name"] not in ("shutting-down", "terminated")]
    statuses = {s["InstanceId"]: s for s in client("ec2").describe_instance_status(
        InstanceIds=[i["InstanceId"] for i in instances], IncludeAllInstances=True)["InstanceStatuses"]} if instances else {}
    queries = [(f"cpu_{n}", "AWS/EC2", "CPUUtilization", [{"Name": "InstanceId", "Value": i["InstanceId"]}], "Maximum")
               for n, i in enumerate(instances)]
    return instances, statuses, queries


def check_ec2(instances: list, statuses: dict, metric: dict) -> list[dict]:
    items = []
    for n, i in enumerate(instances):
        tags = {t["Key"]: t["Value"] for t in i.get("Tags", [])}
        state = i["State"]["Name"]
        st = statuses.get(i["InstanceId"], {})
        sys_s, inst_s = st.get("SystemStatus", {}).get("Status"), st.get("InstanceStatus", {}).get("Status")
        cpu = metric.get(f"cpu_{n}")
        p = []
        if state != "running":
            p.append(("bad", f"instance is {state}"))
        for label, s in (("system", sys_s), ("instance", inst_s)):
            if state == "running" and s == "impaired":
                p.append(("bad", f"{label} status check failing"))
            elif state == "running" and s in ("insufficient-data", "initializing"):
                p.append(("warn", f"{label} status check: {s}"))
        p += _over(cpu, CPU_WARN, CPU_BAD, CPU_TEXT)
        events = [e.get("Description", e.get("Code")) for e in st.get("Events", []) if "Completed" not in e.get("Description", "")]
        p += [("warn", f"scheduled: {e}") for e in events]
        items.append(_item("EC2 instance", tags.get("Name", i["InstanceId"]), p, id=i["InstanceId"], state=state,
                           type=i.get("InstanceType"), public_ip=i.get("PublicIpAddress"), private_ip=i.get("PrivateIpAddress"),
                           checks=f"{sys_s or '–'} / {inst_s or '–'}", cpu_peak=cpu))
    return items


def check_rds(db: dict, snapshot: Optional[datetime], metric: dict, n: int, now: datetime) -> dict:
    alloc_gb = db.get("AllocatedStorage") or 0
    free = metric.get(f"free_{n}")
    free_frac = free / (alloc_gb * 1024 ** 3) if free is not None and alloc_gb else None
    cpu, conns = metric.get(f"cpu_rds_{n}"), metric.get(f"conn_{n}")
    p = []
    if db["DBInstanceStatus"] != "available":
        p.append(("bad" if db["DBInstanceStatus"] in ("stopped", "failed", "storage-full", "incompatible-parameters", "inaccessible-encryption-credentials") else "warn",
                  f"status is {db['DBInstanceStatus']}"))
    if free_frac is not None and free_frac < STORAGE_BAD:
        p.append(("bad", f"only {free / 1024 ** 3:.1f} GB free of {alloc_gb} GB"))
    elif free_frac is not None and free_frac < STORAGE_WARN:
        p.append(("warn", f"{free / 1024 ** 3:.1f} GB free of {alloc_gb} GB"))
    p += _over(cpu, CPU_WARN, CPU_BAD, CPU_TEXT)
    if not db.get("DeletionProtection"):
        p.append(("warn", "deletion protection is off"))
    return _item("RDS instance", db["DBInstanceIdentifier"], p, status=db["DBInstanceStatus"], engine=f"{db.get('Engine')} {db.get('EngineVersion')}",
                 instance_class=db.get("DBInstanceClass"), multi_az=db.get("MultiAZ"), storage_gb=alloc_gb,
                 free_gb=round(free / 1024 ** 3, 1) if free is not None else None, cpu_peak=cpu,
                 connections=conns, backup_days=db.get("BackupRetentionPeriod"),
                 latest_snapshot=snapshot.timestamp() if snapshot else None)


def _age_h(now: datetime, t: datetime) -> str:
    h = (now - t).total_seconds() / 3600
    return f"{h:.0f} h" if h < 72 else f"{h / 24:.0f} days"


def check_rds_backup(db: dict, snapshot: Optional[datetime], now: datetime, max_age_h: float = SNAPSHOT_MAX_AGE_H) -> dict:
    p = []
    restorable = db.get("LatestRestorableTime")
    if not db.get("BackupRetentionPeriod"):
        p.append(("bad", "automated backups are off (retention 0 days): no snapshots, no point-in-time restore"))
    else:
        if snapshot is None:
            p.append(("bad", "no automated snapshot found"))
        elif now - snapshot > timedelta(hours=max_age_h):
            p.append(("warn", f"newest automated snapshot is {_age_h(now, snapshot)} old"))
        if restorable and now - restorable > timedelta(hours=RESTORE_LAG_BAD_H):
            p.append(("bad", f"point-in-time restore only reaches {_age_h(now, restorable)} ago"))
        elif restorable and now - restorable > timedelta(minutes=RESTORE_LAG_WARN_M):
            p.append(("warn", f"point-in-time restore lags {(now - restorable).total_seconds() / 60:.0f} min"))
    return _item("RDS backups", db["DBInstanceIdentifier"], p, retention_days=db.get("BackupRetentionPeriod"),
                 window=db.get("PreferredBackupWindow"), latest=snapshot.timestamp() if snapshot else None,
                 restorable_to=restorable.timestamp() if restorable else None)


def check_s3_versioning(name: str, ver: Any) -> dict:
    if isinstance(ver, Exception):
        return _item("S3 versioning", name, [("warn", f"can't read versioning: {ver}")], status=None)
    status = ver.get("Status") or "Off"
    p = [] if status == "Enabled" else [("warn", f"versioning is {status.lower()}: a deleted or overwritten file can't be recovered")]
    return _item("S3 versioning", name, p, status=status, mfa_delete=ver.get("MFADelete"))


def check_ebs(instances: list, snaps: dict, now: datetime, max_age_h: float = SNAPSHOT_MAX_AGE_H) -> list[dict]:
    """snaps: volume id -> newest completed snapshot time (absent: none)."""
    items = []
    for i in instances:
        name = {t["Key"]: t["Value"] for t in i.get("Tags", [])}.get("Name", i["InstanceId"])
        for bd in i.get("BlockDeviceMappings", []):
            vol = (bd.get("Ebs") or {}).get("VolumeId")
            if not vol:
                continue
            t = snaps.get(vol)
            p = ([("warn", "no snapshot: if this disk is lost, so is everything on it (k3s state, local volumes)")] if t is None
                 else [("warn", f"newest snapshot is {_age_h(now, t)} old")] if now - t > timedelta(hours=max_age_h) else [])
            items.append(_item("EBS snapshots", f"{name} {bd.get('DeviceName', '')}".strip(), p, id=vol, volume=vol,
                               latest=t.timestamp() if t else None))
    return items


def check_ses(account: dict, identities: dict, metric: dict) -> list[dict]:
    q = account.get("SendQuota") or {}
    used = (q.get("SentLast24Hours") or 0) / q["Max24HourSend"] if q.get("Max24HourSend") else None
    bounce, complaint = metric.get("ses_bounce"), metric.get("ses_complaint")
    p = []
    if not account.get("SendingEnabled", True):
        p.append(("bad", "sending is paused for this account"))
    if account.get("EnforcementStatus") not in (None, "HEALTHY"):
        p.append(("bad", f"account under review: {account['EnforcementStatus']}"))
    if not account.get("ProductionAccessEnabled"):
        p.append(("warn", "still in the SES sandbox: mail only reaches verified addresses"))
    if used is not None and used >= QUOTA_WARN:
        p.append(("warn", f"{used:.0%} of the 24 h sending quota used"))
    for rate, label, warn, bad in ((bounce, "bounce", BOUNCE_WARN, BOUNCE_BAD), (complaint, "complaint", COMPLAINT_WARN, COMPLAINT_BAD)):
        if rate is not None and rate >= bad:
            p.append(("bad", f"{label} rate {rate:.2%}. AWS may pause sending"))
        elif rate is not None and rate >= warn:
            p.append(("warn", f"{label} rate {rate:.2%}. AWS reviews accounts above {warn:.1%}"))
    items = [_item("SES account", "sending", p, sent_24h=q.get("SentLast24Hours"), quota_24h=q.get("Max24HourSend"),
                   bounce_rate=bounce, complaint_rate=complaint, production=account.get("ProductionAccessEnabled"))]
    for name, ident in identities.items():
        if isinstance(ident, Exception):
            items.append(_item("SES identity", name, [("bad", f"can't read: {ident}")]))
            continue
        dkim = (ident.get("DkimAttributes") or {}).get("Status")
        ip = []
        if not ident.get("VerifiedForSendingStatus"):
            ip.append(("bad", "not verified for sending"))
        if dkim != "SUCCESS":
            ip.append(("warn", f"DKIM status {dkim or 'not set up'}: mail may land in spam"))
        items.append(_item("SES identity", name, ip, verified=ident.get("VerifiedForSendingStatus"), dkim=dkim))
    return items


def check_s3(name: str, pab: Any, enc: Any) -> dict:
    p = []
    if isinstance(pab, Exception):
        p.append(("bad", "no public-access block on the bucket" if "NoSuchPublicAccessBlockConfiguration" in str(pab) else f"can't read public-access block: {pab}"))
        off = None
    else:
        off = [k for k in ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets") if not pab.get(k)]
        if off:
            p.append(("bad", f"public access not fully blocked: {', '.join(off)} off"))
    if isinstance(enc, Exception):
        p.append(("warn", f"can't read default encryption: {enc}"))
    algo = None if isinstance(enc, Exception) else enc[0]["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] if enc else None
    return _item("S3 bucket", name, p, public_access_blocked=None if off is None else not off, encryption=algo)


def _try(f, *a, **kw):
    try:
        return f(*a, **kw)
    except Exception as e:      # one unreadable resource is a finding, not a crash
        return e


def check_env(cfg: dict, client: Callable[[str], Any], now: Optional[datetime] = None) -> dict:
    """Blocking (boto3): call through asyncio.to_thread."""
    now = now or datetime.now(timezone.utc)
    sections: dict[str, dict] = {}

    def section(name, fn):
        try:
            sections[name] = {"items": fn(), "error": None}
        except Exception as e:
            sections[name] = {"items": [], "error": f"{type(e).__name__}: {e}"[:300]}

    queries = []
    ec2, rds, rds_gone, rds_errors = None, [], [], []
    if "ec2_tags" in cfg:
        try:
            instances, statuses, q = _ec2(client, cfg)
            ec2 = (instances, statuses)
            queries += q
        except Exception as e:
            sections["ec2"] = {"items": [], "error": f"{type(e).__name__}: {e}"[:300]}
    if cfg.get("rds"):
        def read_db(i):
            db = client("rds").describe_db_instances(DBInstanceIdentifier=i)["DBInstances"][0]
            s = client("rds").describe_db_snapshots(DBInstanceIdentifier=i, SnapshotType="automated").get("DBSnapshots", [])
            done = [x["SnapshotCreateTime"] for x in s if x.get("Status") == "available" and x.get("SnapshotCreateTime")]
            return db, max(done) if done else None
        for i in cfg["rds"]:
            found = _try(read_db, i)
            if not isinstance(found, Exception):
                rds.append(found)
            elif "DBInstanceNotFound" in str(found):        # deleted or renamed: alert. Anything else: just unreadable
                rds_gone.append(_item("RDS instance", i, [("bad", "the database doesn't exist")], status="not found"))
            else:
                rds_errors.append(f"{i}: {type(found).__name__}: {found}"[:300])
        for n, (db, _) in enumerate(rds):
            d = [{"Name": "DBInstanceIdentifier", "Value": db["DBInstanceIdentifier"]}]
            queries += [(f"free_{n}", "AWS/RDS", "FreeStorageSpace", d, "Minimum"),
                        (f"cpu_rds_{n}", "AWS/RDS", "CPUUtilization", d, "Maximum"),
                        (f"conn_{n}", "AWS/RDS", "DatabaseConnections", d, "Maximum")]
    if "ses_identities" in cfg:
        queries += [("ses_bounce", "AWS/SES", "Reputation.BounceRate", [], "Average"),
                    ("ses_complaint", "AWS/SES", "Reputation.ComplaintRate", [], "Average")]
    metric_error = None
    try:
        metric = _metrics(client("cloudwatch"), queries, now)
    except Exception as e:      # metrics missing: still report states, flag the gap
        metric, metric_error = {}, f"CloudWatch: {type(e).__name__}: {e}"[:300]

    if ec2:
        section("ec2", lambda: check_ec2(ec2[0], ec2[1], metric))
    if cfg.get("rds"):
        section("rds", lambda: [check_rds(db, snap, metric, n, now) for n, (db, snap) in enumerate(rds)] + rds_gone)
        sections["rds"]["error"] = sections["rds"]["error"] or "; ".join(rds_errors) or None
    if "ses_identities" in cfg:
        section("ses", lambda: check_ses(client("sesv2").get_account(),
                                         {i: _try(client("sesv2").get_email_identity, EmailIdentity=i) for i in cfg["ses_identities"]},
                                         metric))
    max_age = float(cfg.get("backup_max_age_hours") or SNAPSHOT_MAX_AGE_H)

    def backup_items():
        out, errors = [], list(rds_errors)
        out += [check_rds_backup(db, snap, now, max_age) for db, snap in rds]
        for b in cfg.get("s3") or []:
            out.append(check_s3_versioning(b, _try(client("s3").get_bucket_versioning, Bucket=b)))
        vols = [bd["Ebs"]["VolumeId"] for i in (ec2[0] if ec2 else []) for bd in i.get("BlockDeviceMappings", []) if bd.get("Ebs")]
        if vols and cfg.get("disk_snapshots", True):
            try:
                newest: dict[str, datetime] = {}
                for sn in client("ec2").describe_snapshots(OwnerIds=["self"], Filters=[{"Name": "volume-id", "Values": vols}]).get("Snapshots", []):
                    if sn.get("State") == "completed" and sn["StartTime"] > newest.get(sn["VolumeId"], datetime.min.replace(tzinfo=timezone.utc)):
                        newest[sn["VolumeId"]] = sn["StartTime"]
                out += check_ebs(ec2[0], newest, now, max_age)
            except Exception as e:
                errors.append(f"EBS snapshots: {type(e).__name__}: {e}"[:300])
        return {"items": out, "error": "; ".join(errors) or None}
    if cfg.get("rds") or cfg.get("s3") or ec2:
        try:
            sections["backups"] = backup_items()
        except Exception as e:
            sections["backups"] = {"items": [], "error": f"{type(e).__name__}: {e}"[:300]}

    if cfg.get("s3"):
        def s3_items():
            s3 = client("s3")
            out = []
            for b in cfg["s3"]:
                pab = _try(lambda: s3.get_public_access_block(Bucket=b)["PublicAccessBlockConfiguration"])
                enc = _try(lambda: s3.get_bucket_encryption(Bucket=b)["ServerSideEncryptionConfiguration"]["Rules"])
                out.append(check_s3(b, pab, enc))
            return out
        section("s3", s3_items)

    items = [i for s in sections.values() for i in s["items"]]
    return {"region": cfg.get("region"), "checked_at": time.time(), "metrics_error": metric_error,
            "sections": sections,
            "summary": {"bad": sum(i["health"] == "bad" for i in items), "warn": sum(i["health"] == "warn" for i in items),
                        "errors": sum(1 for s in sections.values() if s["error"]) + bool(metric_error)}}
