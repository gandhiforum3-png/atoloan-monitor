"""
Self-checks for aws_checks.py with fake AWS clients (no boto3, no network): EC2 state,
status checks and CPU; RDS status and storage; backups (RDS snapshots and restore lag,
S3 versioning, EBS snapshots); SES sandbox, pause,
bounce / complaint, identities; S3 public-access block; a failing service and a missing
metric don't hide the rest; the hub alerts on changes.

    python test_aws_checks.py
"""

import asyncio
from datetime import datetime, timedelta, timezone

import aws_checks as A

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
GB = 1024 ** 3


class Fake:
    def __init__(self, **calls):
        self.calls = calls

    def __getattr__(self, name):
        def call(**kw):
            r = self.calls[name]
            r = r(**kw) if callable(r) else r
            if isinstance(r, Exception):
                raise r
            return r
        return call


def env(metrics=None, **over):
    m = {"cpu_0": 40.0, "cpu_1": 97.0, "free_0": 15 * GB, "cpu_rds_0": 20.0, "conn_0": 12.0,
         "ses_bounce": 0.02, "ses_complaint": 0.0, **(metrics or {})}
    svc = {
        "ec2": Fake(describe_instances={"Reservations": [{"Instances": [
            {"InstanceId": "i-1", "State": {"Name": "running"}, "InstanceType": "t3.small", "Tags": [{"Key": "Name", "Value": "prod-server"}],
             "BlockDeviceMappings": [{"DeviceName": "/dev/xvda", "Ebs": {"VolumeId": "vol-1"}}]},
            {"InstanceId": "i-2", "State": {"Name": "running"}, "InstanceType": "t3.small", "Tags": [{"Key": "Name", "Value": "prod-agent"}]},
            {"InstanceId": "i-3", "State": {"Name": "terminated"}}]}]},
                    describe_instance_status={"InstanceStatuses": [
            {"InstanceId": "i-1", "SystemStatus": {"Status": "ok"}, "InstanceStatus": {"Status": "ok"}},
            {"InstanceId": "i-2", "SystemStatus": {"Status": "ok"}, "InstanceStatus": {"Status": "impaired"},
             "Events": [{"Code": "system-reboot", "Description": "scheduled reboot"}]}]},
                    describe_snapshots=lambda OwnerIds, Filters: {"Snapshots": [
            {"VolumeId": "vol-1", "State": "completed", "StartTime": NOW - timedelta(hours=50)},
            {"VolumeId": "vol-1", "State": "completed", "StartTime": NOW - timedelta(hours=5)},
            {"VolumeId": "vol-1", "State": "pending", "StartTime": NOW}]} if Filters[0]["Values"] == ["vol-1"] and OwnerIds == ["self"] else {}),
        "rds": Fake(describe_db_instances=lambda DBInstanceIdentifier: {"DBInstances": [{
            "DBInstanceIdentifier": DBInstanceIdentifier, "DBInstanceStatus": "available", "AllocatedStorage": 20,
            "BackupRetentionPeriod": 7, "DeletionProtection": True, "Engine": "postgres", "EngineVersion": "16.4",
            "LatestRestorableTime": NOW - timedelta(minutes=4)}]},
                    describe_db_snapshots={"DBSnapshots": [{"Status": "available", "SnapshotCreateTime": NOW - timedelta(hours=10)},
                                                           {"Status": "creating", "SnapshotCreateTime": NOW}]}),
        "cloudwatch": Fake(get_metric_data=lambda **kw: {"MetricDataResults": [
            {"Id": q["Id"], "Values": [] if m.get(q["Id"]) is None else [m[q["Id"]]]} for q in kw["MetricDataQueries"]]}),
        "sesv2": Fake(get_account={"SendingEnabled": True, "ProductionAccessEnabled": False, "EnforcementStatus": "HEALTHY",
                                   "SendQuota": {"Max24HourSend": 200, "SentLast24Hours": 190}},
                      get_email_identity=lambda EmailIdentity: {"VerifiedForSendingStatus": True, "DkimAttributes": {"Status": "SUCCESS"}}),
        "s3": Fake(get_public_access_block={"PublicAccessBlockConfiguration": {"BlockPublicAcls": True, "IgnorePublicAcls": True,
                                                                                "BlockPublicPolicy": False, "RestrictPublicBuckets": True}},
                   get_bucket_versioning={"Status": "Suspended"},
                   get_bucket_encryption={"ServerSideEncryptionConfiguration": {"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]}}),
    }
    svc.update(over)
    return lambda name: svc[name]


CFG = {"region": "us-east-2", "ec2_tags": {"Environment": "prod"}, "rds": ["db-prod"], "s3": ["docs-prod"], "ses_identities": ["example.com"]}
r = A.check_env(CFG, env(), NOW)
by = {i["name"]: i for k, s in r["sections"].items() if k != "backups" for i in s["items"]}
assert set(by) == {"prod-server", "prod-agent", "db-prod", "sending", "example.com", "docs-prod"}, by.keys()   # terminated skipped
bk = {f'{i["kind"]}/{i["name"]}': i for i in r["sections"]["backups"]["items"]}
assert set(bk) == {"RDS backups/db-prod", "S3 versioning/docs-prod", "EBS snapshots/prod-server /dev/xvda"}, bk.keys()
assert bk["RDS backups/db-prod"]["health"] == "ok" and bk["RDS backups/db-prod"]["retention_days"] == 7, bk
assert bk["S3 versioning/docs-prod"]["health"] == "warn" and "suspended" in bk["S3 versioning/docs-prod"]["problems"][0]
e = bk["EBS snapshots/prod-server /dev/xvda"]
assert e["health"] == "ok" and e["latest"] == (NOW - timedelta(hours=5)).timestamp(), e      # newest completed, not pending
assert by["prod-server"]["health"] == "ok", by["prod-server"]
assert by["prod-agent"]["health"] == "bad" and by["prod-agent"]["problems"] == [
    "instance status check failing", "CPU at 97% (1 h peak)", "scheduled: scheduled reboot"], by["prod-agent"]
assert by["db-prod"]["health"] == "ok" and by["db-prod"]["free_gb"] == 15.0, by["db-prod"]
assert by["sending"]["health"] == "warn" and len(by["sending"]["problems"]) == 2, by["sending"]     # sandbox + 95 % quota
assert by["example.com"]["health"] == "ok"
assert by["docs-prod"]["health"] == "bad" and "BlockPublicPolicy" in by["docs-prod"]["problems"][0], by["docs-prod"]
assert by["docs-prod"]["encryption"] == "AES256"
assert r["summary"] == {"bad": 2, "warn": 2, "errors": 0}, r["summary"]

# RDS: low storage, backups off, stale snapshot, no deletion protection, not available
db = lambda **kw: {"DBInstanceIdentifier": "d", "DBInstanceStatus": "available", "AllocatedStorage": 20,
                   "BackupRetentionPeriod": 7, "DeletionProtection": True, **kw}
assert A.check_rds(db(), NOW, {"free_0": 0.5 * GB}, 0, NOW)["health"] == "bad"
assert A.check_rds(db(), NOW, {"free_0": 2 * GB}, 0, NOW)["health"] == "warn"
assert A.check_rds(db(BackupRetentionPeriod=0), None, {}, 0, NOW)["problems"] == []      # backups live in their own section
assert A.check_rds(db(DeletionProtection=False), NOW, {}, 0, NOW)["problems"] == ["deletion protection is off"]
assert A.check_rds(db(DBInstanceStatus="storage-full"), NOW, {}, 0, NOW)["health"] == "bad"
assert A.check_rds(db(DBInstanceStatus="backing-up"), NOW, {}, 0, NOW)["health"] == "warn"

# Backups: RDS off / missing / stale / restore lag; S3 versioning; EBS none / stale; custom max age
assert A.check_rds_backup(db(BackupRetentionPeriod=0), None, NOW)["health"] == "bad"
assert "retention 0" in A.check_rds_backup(db(BackupRetentionPeriod=0), None, NOW)["problems"][0]
assert A.check_rds_backup(db(), None, NOW)["problems"] == ["no automated snapshot found"]
assert A.check_rds_backup(db(), NOW - timedelta(hours=40), NOW)["problems"] == ["newest automated snapshot is 40 h old"]
assert A.check_rds_backup(db(), NOW - timedelta(hours=40), NOW, max_age_h=48)["health"] == "ok"
assert "lags 45 min" in A.check_rds_backup(db(LatestRestorableTime=NOW - timedelta(minutes=45)), NOW, NOW)["problems"][0]
assert A.check_rds_backup(db(LatestRestorableTime=NOW - timedelta(hours=8)), NOW, NOW)["health"] == "bad"
assert A.check_s3_versioning("b", {"Status": "Enabled"})["health"] == "ok"
assert A.check_s3_versioning("b", {})["problems"][0].startswith("versioning is off")
inst = [{"InstanceId": "i-9", "Tags": [], "BlockDeviceMappings": [{"DeviceName": "/dev/sda1", "Ebs": {"VolumeId": "v"}}, {"DeviceName": "/dev/sdb"}]}]
assert [x["problems"][0][:11] for x in A.check_ebs(inst, {}, NOW)] == ["no snapshot"]           # non-EBS device skipped
assert "4 days old" in A.check_ebs(inst, {"v": NOW - timedelta(days=4)}, NOW)[0]["problems"][0]
ec2_ok = env()("ec2").calls
r2 = A.check_env(CFG, env(ec2=Fake(describe_instances=ec2_ok["describe_instances"], describe_instance_status=ec2_ok["describe_instance_status"],
                                   describe_snapshots=Exception("UnauthorizedOperation"))), NOW)
assert "UnauthorizedOperation" in r2["sections"]["backups"]["error"] and len(r2["sections"]["backups"]["items"]) == 2, r2["sections"]["backups"]

# SES: paused account, high bounce / complaint, unverified identity
ses = A.check_ses({"SendingEnabled": False, "ProductionAccessEnabled": True, "SendQuota": {}},
                  {"a.com": {"VerifiedForSendingStatus": False, "DkimAttributes": {"Status": "PENDING"}}, "b.com": RuntimeError("denied")},
                  {"ses_bounce": 0.11, "ses_complaint": 0.002})
assert ses[0]["health"] == "bad" and len(ses[0]["problems"]) == 3, ses[0]
assert ses[1]["health"] == "bad" and len(ses[1]["problems"]) == 2 and ses[2]["health"] == "bad", ses[1:]

# S3 without any public-access block
assert "no public-access block" in A.check_s3("b", Exception("NoSuchPublicAccessBlockConfiguration"), [])["problems"][0]

# A service that fails (no permission) and CloudWatch down: the rest still reports
r = A.check_env(CFG, env(rds=Fake(describe_db_instances=Exception("AccessDenied")), cloudwatch=Fake(get_metric_data=Exception("Throttled"))), NOW)
assert "AccessDenied" in r["sections"]["rds"]["error"] and r["metrics_error"] and r["sections"]["ec2"]["items"], r
assert "AccessDenied" in r["sections"]["backups"]["error"] and r["summary"]["errors"] == 3, r["summary"]
# Only configured checks run
assert set(A.check_env({"region": "x", "s3": ["b"]}, env(), NOW)["sections"]) == {"s3", "backups"}

# ---- hub: cloud polling + alerts (aws provider) ----
import hub

sent = []
async def send(text, event):
    sent.append(text)
hub._send = send
c = hub.Cluster({"name": "prod", "url": "http://x", "cloud": {"provider": "aws", "region": "us-east-2", "s3": ["docs-prod"]}})
state = {"pab": {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True}}
c._cloud_client = env(s3=Fake(get_public_access_block=lambda **kw: {"PublicAccessBlockConfiguration": state["pab"]},
                            get_bucket_versioning={"Status": "Enabled"},
                            get_bucket_encryption={"ServerSideEncryptionConfiguration": {"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "aws:kms"}}]}}))
asyncio.run(hub.check_cloud(c))
assert sent == [] and c.cloud_levels == {"s3/S3 bucket/docs-prod": "ok", "backups/S3 versioning/docs-prod": "ok"}, (sent, c.cloud_levels)
state["pab"] = {**state["pab"], "RestrictPublicBuckets": False}
asyncio.run(hub.check_cloud(c))
assert sent == ["🚨 [prod] S3 bucket docs-prod - public access not fully blocked: RestrictPublicBuckets off"], sent

# Two nodes with one Name tag: each has its own level, so the first one stopping isn't hidden by the second.
node = lambda i, state: {"InstanceId": i, "State": {"Name": state}, "Tags": [{"Key": "Name", "Value": "node"}]}
nodes = [node("i-1", "running"), node("i-2", "running"), node("i-3", "shutting-down")]
def one_gone(DBInstanceIdentifier):
    if DBInstanceIdentifier in gone:
        raise Exception(gone[DBInstanceIdentifier])
    return {"DBInstances": [{"DBInstanceIdentifier": DBInstanceIdentifier, "DBInstanceStatus": "available", "DeletionProtection": True,
                             "BackupRetentionPeriod": 7}]}
gone = {}
sent.clear()
c = hub.Cluster({"name": "prod", "url": "http://x", "cloud": {"provider": "aws", "region": "r", "ec2_tags": {}, "rds": ["db1", "db2"]}})
c._cloud_client = env(ec2=Fake(describe_instances=lambda **_: {"Reservations": [{"Instances": nodes}]}, describe_instance_status={"InstanceStatuses": []}),
                      rds=Fake(describe_db_instances=one_gone, describe_db_snapshots={"DBSnapshots": [
                          {"Status": "available", "SnapshotCreateTime": datetime.now(timezone.utc)}]}))
asyncio.run(hub.check_cloud(c))
assert sent == [] and "ec2/EC2 instance/i-3" not in c.cloud_levels, (sent, c.cloud_levels)     # scaled in, not broken
nodes[0] = node("i-1", "stopped")
asyncio.run(hub.check_cloud(c))
assert sent == ["🚨 [prod] EC2 instance node (i-1) - instance is stopped"], sent
# A deleted database alerts; one that just can't be read right now doesn't, and the other is still checked.
sent.clear()
gone.update(db1="Throttling: Rate exceeded")
asyncio.run(hub.check_cloud(c))
assert sent == [] and c.cloud_levels["rds/RDS instance/db1"] == "ok" and "db2" in str(c.cloud["sections"]["rds"]["items"]), (sent, c.cloud)
gone.update(db1="DBInstanceNotFound: db1 not found")
asyncio.run(hub.check_cloud(c))
assert sent == ["🚨 [prod] RDS instance db1 - the database doesn't exist"], sent

for bad in [{"cloud": {"provider": "aws", "s3": ["b"]}},      # no region
            {"cloud": {"provider": "gcp", "region": "x"}},     # gcp needs a project
            {"cloud": {"provider": "azure", "resource_group": "rg"}},   # azure needs a subscription
            {"cloud": {"provider": "oracle", "region": "x"}},  # no such provider
            {"cloud": {"region": "us-east-2"}},                # no provider
            {"aws": {"region": "us-east-2"}}]:                 # old key: a clear error, not silently ignored
    try:
        hub.Cluster({"name": "x", "url": "http://x", **bad})
        raise AssertionError(f"accepted {bad}")
    except ValueError:
        pass

print("aws ok")
