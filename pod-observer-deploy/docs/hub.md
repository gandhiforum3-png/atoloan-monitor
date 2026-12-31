# One dashboard for several clusters (hub)

[Back to the README](../README.md)

- [Run it on your machine](#run-it-on-your-machine)
- [Run it in a cluster](#run-it-in-a-cluster)
- [Uptime and TLS checks](#uptime-and-tls-checks)
- [Cloud checks (read-only)](#cloud-checks-read-only): [AWS](#aws), [Google Cloud](#google-cloud), [Azure](#azure)

## Run it on your machine

Install Pod Observer in each cluster as usual, then run the hub on your machine:

```bash
cp hub-clusters.example.json hub-clusters.json   # one entry per cluster: kubeconfig/context, or url
./run-hub.sh                                     # http://localhost:8070/  (or: npm run hub)
```

A cluster picker appears in the header. Each cluster's Pod Observer still does its
own watching and fixing; the hub only forwards the dashboard's calls to the picked
cluster, through a `kubectl port-forward` it starts (and restarts) per cluster.
There's no login yet, so it listens on 127.0.0.1 only: whoever can reach it can
apply fixes in every listed cluster.

## Run it in a cluster

The hub has its own chart (same image). In a cluster, uptime checks and
alerts keep running when your laptop is off. Put the clusters in a values file, same
format as `hub-clusters.json`:

```bash
kubectl create ns pod-observer-hub
kubectl -n pod-observer-hub create secret generic hub-kubeconfigs \
  --from-file=dev=$HOME/.kube/config-dev          # one key per other cluster
helm upgrade --install pod-observer-hub helm/pod-observer-hub \
  -n pod-observer-hub -f myproject-hub.values.yaml
kubectl -n pod-observer-hub port-forward svc/pod-observer-hub 8070:80
```

- The cluster the hub runs in: `"url": "http://pod-observer.pod-observer.svc"`, and add
  `pod-observer-hub` to that Pod Observer's `networkPolicy.allowFromNamespaces`.
- Other clusters: `"kubeconfig": "/kubeconfigs/<key>"`, `kubeconfigs.existingSecret: hub-kubeconfigs`.
  The image has only kubectl, so kubeconfigs that log in through an exec plugin
  (`aws eks get-token`, `gcloud`) won't work: use a token or client certificate.
- Cloud checks: the pod's own identity (node role / service account / managed identity,
  or workload identity via `serviceAccount.annotations`, plus `podLabels` on AKS), or
  `cloudCredentials.existingSecret`, a Secret whose keys become env vars (AWS access keys,
  Azure service principal), or `cloudCredentials.gcpKeySecret` for a GCP key file.

Still no login: the chart has a ClusterIP Service and a NetworkPolicy that lets nothing
in the cluster reach the hub, so port-forward is the only way in. Uptime checks run
from that cluster, so a hub inside prod can't tell you prod's whole network is down.

## Uptime and TLS checks

List a cluster's public URLs under `endpoints` and the hub
checks them every 60s from your machine, like a user would: HTTP status (below
400 is up; redirects aren't followed), response time (over 3s is slow), and the
TLS certificate (must verify; under 14 days left warns). The **Uptime** tab shows
every cluster's endpoints with 24-hour uptime, and the cluster picker shows how
many are down. Set `HUB_NOTIFY_WEBHOOK_URL` (Slack incoming webhook, or any
endpoint taking JSON) to be told when an endpoint goes down, recovers, or its
certificate starts to expire. Tune with `HUB_CHECK_SECONDS`, `HUB_SLOW_MS`,
`HUB_CERT_WARN_DAYS`. Uptime history is kept in memory, so restarting the hub resets it.

## Cloud checks (read-only)

Give a cluster a `cloud` block and the hub's **Cloud** tab shows
that environment every 5 minutes (`HUB_CLOUD_SECONDS`), alerting on any change. Its
`provider` picks which cloud: `aws`, `gcp` or `azure`. Each is one module listed in
`CLOUD_PROVIDERS` in `scripts/hub.py` (the interface is at the top of
`scripts/aws_checks.py`), so another cloud is one more module. For every provider, a
newest backup older than 36 h warns (`"backup_max_age_hours"` changes it), and
`"disk_snapshots": false` stops expecting VM disk snapshots (e.g. when a backup service
covers the VMs). The hub needs the SDKs in `scripts/requirements-hub.txt` (`run-hub.sh`
installs them; the image has them).

### AWS

`"provider": "aws"` checks
EC2 instances matching `ec2_tags` (running, status checks, scheduled events, CPU),
RDS instances in `rds` (status, free storage, CPU, connections, deletion
protection), SES when `ses_identities` is set (sending enabled, sandbox, quota,
bounce / complaint rate, identities verified with DKIM), and S3 buckets in `s3`
(public access fully blocked, encryption). Their backups go to the **Backups**
tab: RDS automated backups on, newest snapshot and point-in-time-restore lag; S3
versioning; and the newest EBS snapshot of every disk of those EC2 instances (on
k3s that disk holds the cluster and any in-cluster database). It uses your normal AWS
credentials (`"profile"` picks one). Read-only IAM policy:

```json
{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Resource": "*", "Action": [
  "ec2:DescribeInstances", "ec2:DescribeInstanceStatus", "ec2:DescribeSnapshots",
  "rds:DescribeDBInstances", "rds:DescribeDBSnapshots",
  "cloudwatch:GetMetricData",
  "ses:GetAccount", "ses:GetEmailIdentity",
  "s3:GetBucketPublicAccessBlock", "s3:GetEncryptionConfiguration", "s3:GetBucketVersioning"]}]}
```

### Google Cloud

`"provider": "gcp"` (needs `project`) checks Compute Engine VMs matching
`instance_labels` (`{}` = all; running), Cloud SQL instances in `cloud_sql` (runnable, not
stopped, deletion protection) and Cloud Storage `buckets` (no `allUsers` /
`allAuthenticatedUsers` grant, public access prevention enforced). Backups: Cloud SQL
automated backups on, newest successful backup, point-in-time recovery on; bucket
versioning or soft delete; newest snapshot of every VM disk. Credentials: Application
Default Credentials (`gcloud auth application-default login`, GKE workload identity, the
VM's service account, or `GOOGLE_APPLICATION_CREDENTIALS`). Read-only roles: Compute
Viewer, Cloud SQL Viewer, Monitoring Viewer (CPU and disk use), and on the buckets
`storage.buckets.get` + `storage.buckets.getIamPolicy`.

### Azure

`"provider": "azure"` (needs `subscription_id`, `resource_group`) checks VMs in the group
matching `vm_tags` (`{}` = all; running, not deallocated, provisioned), PostgreSQL /
MySQL flexible servers in `postgres` / `mysql` (ready), and `storage_accounts` (anonymous
blob access off, HTTPS only, TLS 1.2+). Backups: each server's newest backup, retention
and earliest restore point; blob versioning or soft delete; newest snapshot of every VM
managed disk (Azure Backup vault recovery points aren't read). Credentials:
`DefaultAzureCredential` (`az login`, AKS workload identity, a managed identity, or a
service principal in `AZURE_TENANT_ID` / `AZURE_CLIENT_ID` / `AZURE_CLIENT_SECRET`). The
**Reader** role on the resource group (and wherever the disk snapshots live) is enough.

### CPU and disk use

CPU (1 h peak) is read for VMs and databases on all three. Database disk use is read on all
three; on GCP and Azure it only warns (85 % full) or goes bad (95 %) when storage auto-grow is
off. VM disk use isn't read on GCP or Azure: it needs the Ops Agent / Azure Monitor agent. If
the metrics calls fail, the tab shows one error and the other checks still run.
