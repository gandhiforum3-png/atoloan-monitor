# pod-observer

Watches the pods in a Kubernetes cluster, works out why they're failing, and
fixes the safe cases itself. Everything else lands on a dashboard with the
steps to fix it by hand.

It installs with one Helm command on any cluster (EKS, GKE, AKS, k3s, kind):

- It authenticates with the ServiceAccount token Kubernetes mounts into the
  pod, so there's no kubeconfig or credential baked into the image.
- The image is built for `amd64` and `arm64` in one `buildx` call, so it
  also runs on Graviton and other ARM nodes.
- Registry, namespace and RBAC scope are chart values (`--set`), so you
  never edit YAML by hand.

**Start here:** [try it on your machine](#run-locally-no-image-no-helm) ·
[what it needs and what it may do](#before-you-install) ·
[build the image](#1-build-and-push-the-image-once-per-registry) ·
[install](#2-install-on-any-cluster) ·
[safety limits](#auto-remediation-safety) ·
[several clusters](#one-dashboard-for-several-clusters-hub) ·
[security](SECURITY.md) · [contributing](CONTRIBUTING.md)

## Before you install

**What it needs**

| | |
|---|---|
| Kubernetes | A version within one minor of the image's kubectl (v1.36, so 1.35 to 1.37). For others, [build the image](#1-build-and-push-the-image-once-per-registry) with your version |
| Helm | 3.14 or newer |
| Rights | Cluster admin for the install: it creates a ClusterRole and a PriorityClass |
| Room | One pod, 100m CPU and 192Mi memory requested, 512Mi limit |
| Optional | metrics-server (CPU and memory use), a CNI that enforces NetworkPolicy, Prometheus Operator, a Claude API key |

**What it may do in your cluster**

The chart grants only what the settings you choose need:

| Setting | Access |
|---|---|
| Always | Reads pods and their logs, events, nodes, workloads, Jobs, volumes, Services, Ingresses and ConfigMaps in every namespace. Writes one ConfigMap in its own namespace |
| `dashboard.enableActions=true` (default), or `watcher.remediationMode=enforce` | Deletes pods; patches Deployments, StatefulSets and DaemonSets |
| Either of those (for enforce, with `autoRemediation.cordonBadNodes`, on by default) | Patches nodes, to cordon and uncordon |
| `enforce` | Patches ExternalSecrets and certificate status (`rbac.syncExternalSecrets` and `rbac.renewCertificates` turn these off) |
| `rbac.readSecrets`, `autoRemediation.growVolumes`, `autoRemediation.rerunJobNamespaces`, `opsJobs` (all off by default) | Reads Secrets; grows volumes; creates Jobs in the namespaces you list |

For an install that can't change anything, use `--set dashboard.enableActions=false` and
leave `watcher.remediationMode` at `shadow`. Pod Observer reads logs and ConfigMaps
everywhere and has no login, so treat access to it like read access to the whole
cluster. [SECURITY.md](SECURITY.md) has the details.

**What leaves the cluster:** nothing by default without a Claude key and a webhook. With
them, [masked](#data-sent-to-claude) incident details go to those two places only.

## Run locally (no image, no Helm)

```bash
kind create cluster --name pod-observer   # skip if kubectl already points at a cluster
./run-local.sh                            # http://localhost:8080/
```

It uses your current kube context, runs in shadow mode (no fixes applied;
`export REMEDIATION_MODE=enforce` to change that) and doesn't persist state.
The dashboard's fix buttons do work, with your own kubeconfig's rights;
`export DASHBOARD_ACTIONS_ENABLED=false` turns them off.
Set `ANTHROPIC_API_KEY` for "Ask Claude"; without it `/ready` reports `degraded`,
and everything else works.

## One dashboard for several clusters (hub)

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

**Or run the hub in a cluster** with its own chart (same image), so uptime checks and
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

**Uptime and TLS.** List a cluster's public URLs under `endpoints` and the hub
checks them every 60s from your machine, like a user would: HTTP status (below
400 is up; redirects aren't followed), response time (over 3s is slow), and the
TLS certificate (must verify; under 14 days left warns). The **Uptime** tab shows
every cluster's endpoints with 24-hour uptime, and the cluster picker shows how
many are down. Set `HUB_NOTIFY_WEBHOOK_URL` (Slack incoming webhook, or any
endpoint taking JSON) to be told when an endpoint goes down, recovers, or its
certificate starts to expire. Tune with `HUB_CHECK_SECONDS`, `HUB_SLOW_MS`,
`HUB_CERT_WARN_DAYS`. Uptime history is kept in memory, so restarting the hub resets it.

**Cloud (read-only).** Give a cluster a `cloud` block and the hub's **Cloud** tab shows
that environment every 5 minutes (`HUB_CLOUD_SECONDS`), alerting on any change. Its
`provider` picks which cloud: `aws`, `gcp` or `azure`. Each is one module listed in
`CLOUD_PROVIDERS` in `scripts/hub.py` (the interface is at the top of
`scripts/aws_checks.py`), so another cloud is one more module. For every provider, a
newest backup older than 36 h warns (`"backup_max_age_hours"` changes it), and
`"disk_snapshots": false` stops expecting VM disk snapshots (e.g. when a backup service
covers the VMs). The hub needs the SDKs in `scripts/requirements-hub.txt` (`run-hub.sh`
installs them; the image has them).

**`"provider": "aws"`:**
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

**`"provider": "gcp"`** (needs `project`): Compute Engine VMs matching
`instance_labels` (`{}` = all; running), Cloud SQL instances in `cloud_sql` (runnable, not
stopped, deletion protection) and Cloud Storage `buckets` (no `allUsers` /
`allAuthenticatedUsers` grant, public access prevention enforced). Backups: Cloud SQL
automated backups on, newest successful backup, point-in-time recovery on; bucket
versioning or soft delete; newest snapshot of every VM disk. Credentials: Application
Default Credentials (`gcloud auth application-default login`, GKE workload identity, the
VM's service account, or `GOOGLE_APPLICATION_CREDENTIALS`). Read-only roles: Compute
Viewer, Cloud SQL Viewer, Monitoring Viewer (CPU and disk use), and on the buckets
`storage.buckets.get` + `storage.buckets.getIamPolicy`.

**`"provider": "azure"`** (needs `subscription_id`, `resource_group`): VMs in the group
matching `vm_tags` (`{}` = all; running, not deallocated, provisioned), PostgreSQL /
MySQL flexible servers in `postgres` / `mysql` (ready), and `storage_accounts` (anonymous
blob access off, HTTPS only, TLS 1.2+). Backups: each server's newest backup, retention
and earliest restore point; blob versioning or soft delete; newest snapshot of every VM
managed disk (Azure Backup vault recovery points aren't read). Credentials:
`DefaultAzureCredential` (`az login`, AKS workload identity, a managed identity, or a
service principal in `AZURE_TENANT_ID` / `AZURE_CLIENT_ID` / `AZURE_CLIENT_SECRET`). The
**Reader** role on the resource group (and wherever the disk snapshots live) is enough.

CPU (1 h peak) is read for VMs and databases on all three. Database disk use is read on all
three; on GCP and Azure it only warns (85 % full) or goes bad (95 %) when storage auto-grow is
off. VM disk use isn't read on GCP or Azure: it needs the Ops Agent / Azure Monitor agent. If
the metrics calls fail, the tab shows one error and the other checks still run.

## 1. Build and push the image (once per registry)

You need somewhere to host the image. Your own registry, or a public one
like GitHub Container Registry (GHCR), which is free for public images and
needs no infra of its own.

```bash
# One-time: enable multi-platform builds
docker buildx create --use --name pod-observer-builder

# Build for both architectures and push in one step
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  -t ghcr.io/YOUR_GH_USERNAME/k8s-pod-observer:1.0.0 \
  --push .
```

(`docker buildx build` requires `--push`. It can't `--load` a multi-arch
manifest into local Docker, only push it to a registry.)

**Or let CI do it:** push a tag like `v1.2.0` and `.github/workflows/release.yml`
runs the unit checks, scans the image with Trivy (a fixable HIGH/CRITICAL CVE
fails the release), pushes `ghcr.io/<owner>/pod-observer:1.2.0` for amd64 and
arm64, and publishes the chart pointing at it:
`helm install pod-observer oci://ghcr.io/<owner>/charts/pod-observer --version 1.2.0`.

**kubectl version:** the image ships kubectl v1.36, which Kubernetes supports
against 1.35–1.37 clusters. For others, build with
`--build-arg KUBECTL_VERSION=v1.<your server minor>.x`. Pod Observer checks at
startup, logs a warning, and shows a dashboard banner when they're too far apart.

## 2. Install on any cluster

Point `kubectl` at the target cluster (`kubectl config use-context ...`),
then:

```bash
helm install pod-observer ./helm/pod-observer \
  -n pod-observer --create-namespace \
  --set image.repository=ghcr.io/YOUR_GH_USERNAME/k8s-pod-observer \
  --set image.tag=1.0.0 \
  --set anthropic.apiKey=$ANTHROPIC_API_KEY
```

That's the entire install: RBAC, Secret, Deployment and Service, in the
`pod-observer` namespace. It starts in shadow mode, so it diagnoses and proposes
but changes nothing. Helm prints next steps (port-forward command, readiness
check) after install.

**A Claude key is optional.** Watching, diagnosis and automatic fixes are plain
rules and don't use it; it adds "Ask Claude" and Claude's notes on escalations.
Without one, replace the last line with `--set anthropic.allowMissingKey=true`.

To give that namespace the "restricted" Pod Security profile, which Pod Observer
meets: `kubectl label ns pod-observer pod-security.kubernetes.io/enforce=restricted`.

## Common overrides

| What | Flag | Default |
|---|---|---|
| Only auto-fix some namespaces (all are still watched) | `--set 'scope.includeNamespaces={team-a,team-b}'` | every namespace |
| Use a Secret you manage separately (External Secrets, Sealed Secrets, etc.) | `--set anthropic.existingSecret=my-secret --set anthropic.existingSecretKey=my-key` | chart creates its own |
| Use less memory on a small cluster | `--set kubectlMaxConcurrent=2 --set resources.requests.memory=128Mi --set resources.limits.memory=256Mi` | 6 at once, 192Mi, 512Mi |
| Pull from a private registry | `--set 'imagePullSecrets[0].name=regcred'` (a Secret in the `pod-observer` namespace) | none |
| Pin the exact image | `--set image.digest=sha256:...` | by tag |
| Keep the webhook URL in a Secret you manage | `--set notifications.existingSecret=my-secret --set notifications.existingSecretKey=my-key` | `notifications.webhookUrl` |
| Install without a Claude API key | `--set anthropic.allowMissingKey=true` | a key is required |

Full list of overridable values: `helm/pod-observer/values.yaml`.

## Uninstall

```bash
helm uninstall pod-observer -n pod-observer
```

This leaves the namespace and the saved history (ConfigMap `pod-observer-state`) when
the namespace was made by `--create-namespace`: `kubectl delete ns pod-observer`
removes both. A namespace the chart created itself is deleted with the release.

"release: not found"? It was installed without `-n`, so Helm keeps the release in
another namespace. `helm list -A` shows which one: use it here and for upgrades.

## Upgrading to a new image version

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  -t ghcr.io/YOUR_GH_USERNAME/k8s-pod-observer:1.1.0 --push .

helm upgrade pod-observer ./helm/pod-observer \
  -n pod-observer --reset-then-reuse-values \
  --set image.tag=1.1.0
```

`--reset-then-reuse-values` (Helm 3.14+) keeps your settings and takes the new chart's
defaults for the rest. `--reuse-values` would keep the old chart's defaults.

**Argo CD or `helm template`, with `pod-observer` as the release namespace:** the chart no
longer renders the Namespace object there (Helm couldn't install it). Use `CreateNamespace=true`,
and keep Argo CD from pruning the old one: deleting it also deletes the saved history.

**Upgrading from chart 1.0.0 with Helm 4:** add `--server-side=false` to that
one upgrade. 1.0.0 let Kubernetes default the Deployment to RollingUpdate;
1.1.0 uses Recreate, and Helm 4's server-side apply won't clear the leftover
RollingUpdate settings (the upgrade fails with "rollingUpdate: Forbidden"). A
client-side upgrade clears them; later upgrades don't need the flag. Also:
`rbac.scope` is gone (the upgrade fails if it's set to `namespace`), and the
NetworkPolicy now blocks in-cluster access. Add your Ingress or Prometheus
namespace to `networkPolicy.allowFromNamespaces`.

## Dashboard

The service serves a built-in dashboard at `/` (same port as the API, no
extra install). Port-forward and open `http://localhost:8080/`. A namespace
filter in the header applies to every tab.

- **Overview**. Ready/total for nodes, workloads and pods, CPU and memory in
  use, and warnings, each with its last hour. Open issues, most urgent first,
  with Kubernetes reason, last exit, restarts, node and actions. Beside them, how
  much CPU and memory is left and the hours incidents start. Below: pods from
  namespace to node to health, containers closest to their memory limit, pods and
  load per node, and past incidents. The hourly shapes are sampled by this browser
  while the page is open.
- **Why it broke**: expand an open issue, or open a failing pod, to see the cause, the last
  deploy (old and new image) and config changes in the past hour, how many copies are up, the
  line the app died on, and the fix that evidence supports. No button is offered when
  none would help, e.g. an app that exits by itself. *Copy report* gives a redacted summary with
  the `kubectl` commands. After a workload fix the page says whether it recovered.

Every other tab opens with the same kind of strip: the counts that matter there,
then charts where they help (load per node, memory headroom and memory by
namespace, warnings over the last hour), then the tables.

- **Workloads**. Deployments, StatefulSets and DaemonSets with ready /
  up-to-date / available counts, restarts and stuck rollouts. Expand a row for its pods
  and `kubectl describe`; Deployments get Restart, Rollback and Scale.
- **Nodes**. Readiness, memory/disk/PID pressure, cordon state, taints, and
  CPU / memory vs allocatable. Expand a row for the pods on it and `describe`.
- **Deployed**. Every workload's image as written in its spec, the build
  (digest) each pod actually runs, and whether the tag means one build: a pinned
  digest, a version or commit tag, or a mutable tag like `:latest` / `:prod`.
  Pods running two builds of one tag (re-pushed, only some pods restarted) are
  flagged. Behind the hub, an **Across clusters** table shows the same workload
  in every cluster and whether they run the same build. Auto-rollback refuses when
  both revisions use the same mutable tag. It would re-pull the bad build.
- **Ops jobs**. One-off maintenance commands (migrations, admin resets) run as
  Kubernetes Jobs instead of `kubectl exec`. Only templates from the Helm values
  (`opsJobs`) can run; the dashboard fills their declared parameters (each checked
  against a pattern, passed as env vars, no shell) and needs a reason. Each run
  copies the app's pod template. So it has the app's image and Secrets. Server-side
  dry-runs first, asks to confirm, and lands in Activity. Runs, status and logs are
  listed for 7 days. Pod Observer can create Jobs only in the templates' namespaces.
- **Backups**. Backup CronJobs (named `*backup*` / `*dump*` / `*snapshot*` or
  labelled `pod-observer.io/backup=true`): when the last one succeeded, against an
  allowed age (36 h, or the `pod-observer.io/backup-max-age-hours` annotation),
  plus suspended jobs and failed latest runs. Every bound volume is checked for a
  backup job in its namespace or a recent VolumeSnapshot; one on a node's own disk
  (hostPath / local, e.g. k3s local-path) with neither is flagged. Annotate a volume
  `pod-observer.io/backup: none` when it needs none. Through the hub, the cloud's
  own backups (for AWS: RDS, S3 versioning, EBS snapshots) show here too.
- **Add-ons**. What the apps depend on: ingress controllers (pods ready, and a
  LoadBalancer Service with an external address. On plain EC2 / k3s that means
  `spec.externalIPs`), Ingresses (an address, every backend Service with ready
  pods), cert-manager Certificates (ready, days left, renewal overdue) and
  Issuers, External Secrets (synced?) and their stores (can they reach the
  provider?). Read-only; an add-on that isn't installed just says so. Behind the
  hub, any of these changing health sends an alert.
- **Containers**. Every container, health-sorted, with restarts, last exit and
  usage against limits, including Pending pods that haven't been scheduled yet.
- **Events**. Cluster events, newest first, filterable; the most frequent warning
  reasons are one click away.
- **Needs an engineer**. What automatic repair couldn't fix, as a queue: severity,
  reason, owner and waiting time. Expand a row for the steps, what was already
  tried, and notes.
- **Troubleshoot**. Open any pod by name, run a namespace health sweep, set
  the Anthropic API key (kept in the browser), and the audit log of actions
  taken from the dashboard.

Clicking any pod opens a drawer with everything about it: status, container
states and last termination (exit code, OOMKilled…), CPU / memory vs
requests and limits, owning Deployment and rollout state, namespace quota,
events, logs (current or previous container, with search), and raw
`kubectl describe`. Its **Diagnose & Fix** tab runs the L1 runbook, asks
Claude to propose a fix, and offers one-click restart pod, rollout restart,
roll back, raise memory limit, scale, and force-delete of a stuck
Terminating pod. Every action dry-runs first and asks for confirmation.
Drawer links (`/#pod=<namespace>/<pod>`) can be pasted into an incident
channel.

Set `dashboard.enableActions=false` for a read-only dashboard; the `/fix/*`
endpoints and pausing or resuming auto-fix then return 403, and *Run L1 runbook*
only diagnoses. Tickets can still be acknowledged and annotated. The watcher follows
its own setting (`watcher.remediationMode`).

## Access

There is no built-in authentication. The dashboard and API are meant for
internal use: anyone who can reach the Service can view the cluster and apply
fixes. Keep it on a ClusterIP Service and use `kubectl port-forward`, or put
it behind your own authenticating proxy. Set `dashboard.enableActions=false`
for a read-only dashboard.

What the API still enforces without auth:

- **Scope:** fixes (from the dashboard or `/l1/diagnose`) never touch a namespace
  outside `scope.*`. `kube-system` and Pod Observer's own namespace included.
  `/l1/diagnose` works out the owning workload and opt-outs itself, like the watcher.
  If `kubectl` can't read an opt-out or GitOps label, L1 only diagnoses.
- **Names:** pod, workload, namespace, container and node names must be valid
  Kubernetes names, so nothing can reach kubectl as a flag.
- **Browser protection:** requests whose `Host` isn't localhost, the in-cluster
  Service name or the `notifications.dashboardUrl` host get 403 (DNS rebinding),
  and so do writes with a cross-site `Origin` (CSRF). Behind an Ingress, add its
  host to `dashboard.allowedHosts`.

Write access is only granted when something can write: with
`dashboard.enableActions=false` and the watcher in shadow mode, the
ServiceAccount can't delete, patch or scale anything.

**Audit trail:** every real change to the cluster (by L1 or the dashboard) is
logged as one JSON line on stdout. `{"audit": "pod-observer", "action", "actor",
"request", "result", "at"}`. So your log pipeline keeps it permanently.
Dashboard entries include the caller's address (`127.0.0.1` = port-forward).

A NetworkPolicy (on by default) lets nothing else in the cluster reach it;
`kubectl port-forward` still works. To put it behind an Ingress, or let
Prometheus scrape it, allow those namespaces:
`--set 'networkPolicy.allowFromNamespaces={ingress-nginx,monitoring}'`.
It needs a CNI that enforces NetworkPolicy (Calico, Cilium and most managed
clusters do).

## Monitoring Pod Observer itself

- **`/health` fails** when the watcher is enabled but not watching (thread
  gone, or no successful pod watch for about 11 minutes), so Kubernetes
  restarts it. The notification channel gets one message when it stops
  watching and one when it recovers.
- **`GET /metrics`** (Prometheus): `pod_observer_watcher_up`,
  `pod_observer_incidents_total`, `pod_observer_fixes_total{result}`,
  `pod_observer_budget_exhausted_total`, `pod_observer_claude_requests_total`,
  `pod_observer_watch_errors_total`, `pod_observer_notify_errors_total`,
  `pod_observer_state_saved`, `pod_observer_l2_open_tickets` and a few more.
- With the Prometheus Operator: `--set metrics.serviceMonitor.enabled=true
  --set metrics.prometheusRule.enabled=true` adds scraping and four alerts:
  Pod Observer down, fixes failing, auto-fix budget spent, and state not saved.

## Auto-remediation scope

L1 only auto-fixes pods in scope. Out-of-scope pods are still diagnosed and
reported, and the runbook records why no fix was attempted.

- `scope.excludeNamespaces` (default `kube-system`, `kube-public`,
  `kube-node-lease`). Pod Observer's own namespace is always excluded.
- `scope.includeNamespaces`: when set, only these namespaces are fixed.
- Opt out anything with the label or annotation
  `pod-observer.io/auto-remediate: "false"` on the pod, its Deployment,
  StatefulSet or DaemonSet, or its namespace:

  ```bash
  kubectl label namespace payments pod-observer.io/auto-remediate=false
  ```

## Data sent to Claude

Claude receives pod status, events, exit codes and, by default, recent log
lines. The investigation loop and the L1 escalation
both pass through one redaction layer (`scripts/redact.py`) first.
It masks bearer/basic tokens, `password=` / `api_key:`-style values,
credentials in URLs (`postgres://user:…@host`), JWTs, private-key blocks,
common provider keys (Anthropic, OpenAI, GitHub, Slack, AWS, Google, Stripe),
email addresses and card numbers.

Set `anthropic.sendLogs=false` to withhold log content entirely. Log fields
are replaced with a marker, and log lines quoted elsewhere (e.g. in a summary)
are removed. Redaction is pattern-based and catches common formats, not every
possible secret, so turn logs off where they may carry sensitive data.

The same masking applies to what Pod Observer saves (incident summaries and tickets
quote log lines) and to its own log. The dashboard's live views (logs, `describe`)
show the cluster as it is.

The model is `anthropic.model` (default `claude-sonnet-5`). `anthropic.maxCallsPerHour`
(default 300, `0` = no cap) is a hard ceiling: past it, L1 escalates with built-in
next steps and "Ask Claude" asks you to try later, so a large outage can't become a
large bill. `pod_observer_claude_*` metrics show usage.

Behind a corporate proxy, set `proxy.httpsProxy`; the Claude API and the webhook
use it, and cluster addresses (`proxy.noProxy`, plus the API server) don't.

## State and replicas

Pod Observer runs as **exactly one replica**, and is replaced rather than
rolled on upgrade (`strategy: Recreate`). The watcher acts on the cluster, so
two copies must never run at once. There is no autoscaling.

It runs with its own PriorityClass (`priorityClass.*`), so it isn't evicted
before ordinary workloads when a node is under pressure. If its node dies it
moves after 30 seconds (`failoverSeconds`) instead of Kubernetes' default 5
minutes. Every `kubectl` call has a 60-second limit (`KUBECTL_TIMEOUT_SECONDS`),
so a slow API server can't wedge the watcher, and at most `kubectlMaxConcurrent`
(6) run at once, so it stays inside its 512Mi memory limit.

On shutdown (upgrade, eviction) it stops taking new incidents and finishes the
ones in progress, for up to `shutdownGraceSeconds` minus 20, so a rollback isn't
cut off before it's verified.

The cluster-wide views the dashboard polls (pods, containers, workloads, nodes,
events, escalations) are fetched once every 4 seconds and shared, however many
people have the dashboard open.

An incident in the history keeps the outcome it was recorded with. When its
workload (or node, or bare pod) has since been healthy for 2 minutes without a
break, however it got fixed, the row also says **recovered** and when. A pod that
was only deleted or replaced isn't proof of a fix, so that reads **no longer
exists** instead. `GET /watch/history` returns this as `recovery`.

`watcher.remediationMode` fails closed: only exactly `enforce` applies fixes.
Unset, or a typo, means shadow (and the chart's values schema rejects typos at
install).

Remediation budgets, incident history, the action log and incident /
notification dedupe are saved to the ConfigMap `pod-observer-state` in its own
namespace. They survive restarts and upgrades, so a crash-looping Pod Observer
can't hand L1 a fresh budget. The data is written only when it changes (at
most every 5 seconds), and the ServiceAccount may write only that one
ConfigMap. `GET /watch/status` -> `state` shows when it was last saved and any
error. If the saved state can't be read at startup, Pod Observer keeps running but
doesn't save, so it never overwrites what's stored; restart it to try again.
Delete the ConfigMap to reset everything.

## Auto-remediation safety

When the watcher has remediation enabled (`watcher.enableRemediation`), L1
fixes problems without a human, within these limits:

- **Shadow mode first (the chart default).** With `watcher.remediationMode:
  shadow`, L1 diagnoses every incident and records the fix it *would* apply,
  validated with a kubectl dry-run, as "proposed". It changes nothing. Review
  the proposals in the dashboard's incident history (or your notification
  channel), then set `remediationMode: enforce`.
- **GitOps-aware.** For workloads managed by Argo CD or Flux (detected from
  their labels/annotations), L1 never makes spec changes (memory patch,
  rollback, rollout restart), because the next sync would revert them. It
  escalates with the Git-side fix instead, e.g. revert the commit or
  `argocd app rollback`. Pod-level actions such as restarting a pod are still
  allowed. The dashboard turns off its spec-change buttons for these workloads
  and says why.

- **Bad deploys are rolled back first**, for Deployments, StatefulSets and
  DaemonSets. L1 runs `kubectl rollout undo` when all of these hold:
  - the newest revision is under `autoRemediation.rollbackWindowMinutes` old
    (default 30);
  - its pods are hard-failing (CrashLoopBackOff, image pull errors, config
    errors, repeated OOMKills), or the rollout hit `ProgressDeadlineExceeded`,
    or its pods can't even be created (quota, admission rejection);
  - the previous revision is a known-good target: it still has ready pods, or
    it was live at least 10 minutes.

  A pod that is merely not-ready or Pending during a normal rollout is left
  alone. For StatefulSets L1 also deletes the pod that ran the bad revision,
  which Kubernetes documents as required for a StatefulSet rollback.
- **Budgets:** at most `autoRemediation.budgetPerWorkloadPerHour` (default 3)
  automatic actions per workload per hour, and `budgetClusterPer10Min`
  (default 10) cluster-wide. Once spent, L1 stops acting and escalates.
- **Memory ceiling:** automatic memory increases are capped at 4× the
  container's *original* limit, which is recorded in the
  `pod-observer.io/original-memory-limits` annotation the first time. A
  container still OOMing at the ceiling is escalated as a likely leak.
- **Pre-flight checks and auto-revert:**
  - L1 never restarts a pod that is Ready.
  - Before raising a memory limit, it checks that the new limit fits the
    namespace's ResourceQuota for every replica and fits on at least one
    node.
  - If a memory patch still leaves new pods unable to be created or
    scheduled, L1 puts the old limit back and escalates.
- **What counts as fixed:** every replica of the workload is ready and its rollout
  has finished. If one replica is still failing, the incident is escalated.
- **Workloads covered:** pods owned by Deployments, StatefulSets and
  DaemonSets. Bare pods and Jobs are diagnose-only.
- **What the watcher reacts to:**
  - container failures: crash loops, image pull and config errors,
    OOMKills;
  - pods not-ready for 90+ seconds, unscheduled for 2+ minutes, stuck
    `ContainerCreating` for 5+ minutes, or stuck Terminating 5+ minutes past
    their deletion deadline;
  - Failed/Evicted pods.

  A sweep every minute also catches workloads whose pods can't be created,
  failed Jobs, and nodes NotReady for 5+ minutes. Pods shutting down or
  starting up normally are ignored. Pods that stay stuck are re-checked each
  time the watch stream reconnects (about every 5 minutes).
- **Hung pods:** a pod that *was* Ready and has stopped answering for 2+
  minutes is restarted. These are escalated instead of restarted:
  - a pod that never became Ready (a startup or probe problem);
  - one whose readiness endpoint answers HTTP 5xx (the app is up but
    reporting a dependency down);
  - one whose CPU is pegged at its limit. L1 proposes a scale-up for approval
    instead, because a restart would only buy minutes.
- **Dependencies:** a container, main or init, whose logs show it can't reach
  something ("connection refused", DNS failures, timeouts) is escalated
  without a pointless restart. A crash that started right after a
  ConfigMap/Secret it uses changed says so.
- **Image pulls:** a registry auth failure (401/403, "pull access denied") is
  escalated as P1, naming the pod's pull secrets and whether they exist. It
  isn't restarted, because the same credentials would fail again. If External
  Secrets manages the pull secret, L1 syncs it and restarts the pod first.
  A registry rate limit (429) isn't restarted or rolled back either, because both
  pull more: the incident shows as "waiting" and escalates after 15 minutes.
- **Evicted pods:** when a controller has already replaced the pod, L1 deletes
  the stale Failed pod object. This is cleanup rather than a fix, so it
  doesn't count against the budgets. An evicted bare pod is escalated.
  Other pods the node ended (node shutdown, refused at admission) are cleaned up
  the same way, but escalated if the replacement isn't healthy.
- **One bad replica:** if a pod never becomes Ready, or answers HTTP 5xx, while
  others of the same revision are Ready, L1 restarts it, once an hour per
  workload. It first allows three times as long as the slowest healthy one took to
  start. Never for StatefulSets: a replica may still be copying data.
- **StatefulSets:** Kubernetes doesn't replace a StatefulSet pod that never got
  Ready, so after a memory or probe fix L1 deletes it to apply the change.
- **Slow starters:** if a liveness probe keeps killing a pod that was never Ready,
  L1 adds a startup probe (up to 5 minutes to start). Without a readiness probe
  "never Ready" can't be told, so it asks for approval.
- **Waiting for a node:** a Pending pod isn't escalated for 10 minutes while
  cluster-autoscaler or Karpenter is adding a node for it.
- **External Secrets:** when a missing Secret, or one missing a key, is managed by
  an ExternalSecret, L1 forces a sync and checks the workload. This needs `patch`
  on ExternalSecrets, which can't be limited to the sync annotation: whoever
  controls Pod Observer could change which secret one fetches. Granted in enforce
  mode only; `rbac.syncExternalSecrets=false` removes it. An ExternalSecret that
  has failed for 5 minutes is synced once every 6 hours even before a pod needs it.
- **Certificates:** when cert-manager has failed to issue or renew a certificate for
  an hour and its issuer works, L1 triggers one new attempt, at most once a day
  (issuers limit how often you may ask). Still failing 15 minutes later: escalated.
  This needs `get` and `patch` on `certificates/status`; `rbac.renewCertificates=false` removes it.
- **A node that breaks pods:** when pods of 3 or more workloads have failed for 5
  minutes on one Ready node while the same workloads run on other nodes, L1 cordons
  it without asking and restarts the failing Deployment pods, so they start
  elsewhere. One node at a time, and never the last one with room. The incident stays
  open until someone checks the node and runs `kubectl uncordon`. This needs `patch`
  on nodes; `autoRemediation.cordonBadNodes=false` turns it off.
- **Lost node:** L1 cordons a node that has been NotReady for 5 minutes, if it's the
  only one. Several at once is more likely a network problem, so then it asks for
  approval. `autoRemediation.cordonBadNodes=false` makes it always ask.
- **Undoing cordons:** a node L1 or the dashboard cordoned while it was NotReady is
  uncordoned once it has been Ready for 10 minutes. A cordon you made yourself, or
  one on a healthy node, is left alone.
- **CreateContainerConfigError:** if every referenced ConfigMap/Secret exists
  now, it was a startup race and L1 restarts the pod. If an object or key is
  missing, it escalates naming exactly what's missing. CreateContainerError is
  always escalated with the kubelet's message.
- **Init containers:** a broken init image (exit 126/127) is escalated as P1.
  An init container blocked on a dependency ("connection refused", DNS
  failures, timeouts in its logs) is escalated without a pointless restart.
  Anything else gets one restart.
- **Lost nodes:**
  - A pod stuck Terminating on a node that's gone or NotReady for 5+ minutes
    is force-deleted so its controller can recreate it elsewhere. This is the
    documented fix, and a StatefulSet can't recover without it.
  - A volume `Multi-Attach` held by a pod on a lost node is freed the same
    way.
  - On a Ready node, or with finalizers present, it's escalated instead.
  - A node L1 can't read is treated as unknown, never as lost.
- **Stuck `ContainerCreating`:** a missing ConfigMap/Secret volume is named.
  A pod-network (CNI) failure gets one restart. Anything else is escalated
  with the kubelet's events.

Fixes you trigger yourself from the dashboard don't count against the budgets.

**Approval tier.** Some fixes change a workload or node in ways L1 shouldn't
decide alone:
- add a startup probe, when a liveness probe keeps killing a slow starter that L1
  can't tell was never Ready;
- scale up by one replica, when CPU is pegged (Deployments with no HPA and fewer
  than 10 replicas);
- cordon NotReady nodes when several are lost at once.

L1 proposes these and marks the incident "needs human". The dashboard's
Needs attention panel shows an **Approve** button, which runs the usual
dry-run -> confirm -> apply flow. Draining a node always stays with a human.

**Opt-in fixes.** These cost money, cause downtime or can repeat work, so L1 only
does them where an annotation allows it (on the Deployment, StatefulSet, Job or
CronJob itself, not the pod template). Without it, it escalates or asks.

| Annotation | L1 may | Also needs |
|---|---|---|
| `pod-observer.io/max-replicas: "6"` | add one replica when CPU is pegged, up to this many (never above 10; Deployments with no HPA). Goes back to the old count after CPU has been low for an hour, unless someone changed the replicas meanwhile | |
| `pod-observer.io/max-volume-size: "50Gi"` | grow a volume by half when it is 85% full, or full enough to crash the app, up to this size. A volume can't be shrunk again | `autoRemediation.growVolumes=true`; a storage class that allows expansion |
| `pod-observer.io/allow: "rerun-job"` | run a failed Job once more, within an hour of its failure. Only for Jobs that are safe to run twice | `autoRemediation.rerunJobNamespaces={ns}` |
| `pod-observer.io/allow: "recreate"` | switch a one-replica Deployment to the `Recreate` strategy when its old pod holds the volume the new one needs. Brief downtime, on this and later rollouts | |
| `pod-observer.io/allow: "restart-on-config-change"` | restart a healthy workload whose ConfigMap or Secret changed after its pods started, once per change. Skipped for workloads managed by GitOps | `rbac.readSecrets=true` to notice changed Secrets; ConfigMaps work without it |
| `pod-observer.io/allow: "force-delete"` | force-delete a pod that hangs while shutting down on a healthy node (Deployments without volumes). Its process may keep running there | |

Combine the `allow` values with commas. Without `growVolumes`, a full disk is
noticed only when it crashes the app and the log says "no space left on device".
With it, Pod Observer reads disk usage from each node's kubelet (port 10250, `get` on
`nodes/metrics`) and verifies the kubelet's certificate against the cluster's CA. Some
kubeadm clusters use self-signed kubelet certificates; there the log says "couldn't be
read" and only the crash check works. `hostPath`-based volumes don't report usage.

**Maintenance windows.** Automatic fixes pause (diagnosis and notifications
continue) when:
- someone clicks **Pause auto-fix** in the dashboard, or calls
  `POST /pause {"minutes": 60, "reason": "..."}` (`DELETE /pause` resumes);
- a pod, workload or namespace carries the annotation
  `pod-observer.io/pause-until: "2026-10-01T18:00:00Z"`.

**Reading Secrets.** By default Pod Observer can't read Secrets, so checks
like "does this imagePullSecret exist" report "can't check". Set
`rbac.readSecrets=true` to allow existence checks. This grants `get` on
Secrets, which many security teams forbid, so it's opt-in.

**Notifications.** Set `notifications.webhookUrl` (a Slack incoming webhook,
or any HTTPS endpoint that takes JSON) to get a message whenever L1 fixes
something, escalates, proposes a fix in shadow mode, or an incident it told you
about recovers, whoever fixed it. Set `notifications.dashboardUrl` to add an "Open" link to the pod.
An unchanged incident is repeated at most every `notifications.repeatMinutes`
(default 60). An escalated incident that stays the same isn't re-diagnosed for
30 minutes, so a stuck pod doesn't generate a Claude call every few minutes.
Messages go through the same redaction as Claude's input (`scripts/redact.py`),
because they can quote log lines.

**Throughput.** Incidents are handled in parallel (`watcher.maxConcurrent`,
default 4), one at a time per workload, so two failing pods of the same
Deployment never trigger two rollbacks. While L1 is changing a workload, a
dashboard fix on it returns 409 until L1 has verified its own fix, and L1 skips
a workload that an engineer is changing.

## Tests

- **Unit / logic checks** (no cluster): `npm test` runs all of them.
- **Dashboard in a real browser** (no cluster. A fake `kubectl` serves a small
  canned cluster): routing, the fix / approve / pause flows, modals, keyboard and
  focus handling, and axe-core accessibility in light, dark and at phone width.
  `cd e2e/ui && npm ci && npx playwright install chromium && ./run.sh`
- **End-to-end on a real cluster:** installs Pod Observer in enforce mode,
  breaks real workloads, and checks that L1 fixes them. The scenarios:
  - a bad deploy is rolled back;
  - an OOMKill gets a higher memory limit;
  - a hung pod is restarted;
  - a quota blocking pod creation is escalated;
  - a maintenance pause is honoured;
  - a crash caused by a down dependency isn't restarted;
  - a liveness-killed slow starter gets a startup probe through the approval
    flow;
  - a missing Secret volume is escalated;
  - an OOMKilled StatefulSet pod is replaced so it gets its new limit;
  - the one bad replica of a healthy revision is restarted;
  - a slow starter that was never Ready gets a startup probe without approval;
  - a pod its node ended is cleaned up;
  - an invalid image name is rolled back;
  - a failed Job is rerun only if it allows that;
  - a full volume is grown up to its cap, and a missing Secret is synced from
    External Secrets (the test plays the storage driver and External Secrets);
  - a stuck certificate is retried, and a failing ExternalSecret is synced before a
    pod needs it (the test plays cert-manager and External Secrets);
  - a workload is restarted after a config change only if it allows that;
  - a node that breaks pods is cordoned and its pods move;
  - a lost node is cordoned, and uncordoned once it's back;
  - a volume is grown before it's full;
  - an overloaded app gets a replica, and loses it once the load has passed;
  - Pod Observer's own cordon is undone, someone else's isn't;
  - an opted-out workload is left alone;
  - state survives a Pod Observer restart;
  - normal pod startups aren't reported as incidents.

  ```bash
  kind create cluster --name pod-observer-e2e --config e2e/kind.yaml   # or: minikube start -p pod-observer-e2e --nodes 3
  e2e/run.sh
  ```

  `e2e/run.sh` refuses to run on any other kube context, because it breaks
  workloads on purpose. It first installs the chart from the last commit
  (`UPGRADE_FROM=<git ref>`, empty to skip) and then upgrades to the current one,
  so every run also tests the upgrade path. `.github/workflows/e2e.yml` runs both suites on kind
  for every pull request.

## What's inside `scripts/`

- **`api.py`:** the FastAPI service and the dashboard's API.
- **`watcher.py`:** the pod watch stream and the workload/Job/node sweep,
  plus deduplication, notifications and maintenance windows.
- **`l1_runbook.py`:** the deterministic Observe -> Classify -> Remediate ->
  Verify -> Resolve/Escalate decision tree.
- **`recovery.py`:** what became of past incidents: recovered, or no longer there.
- **`remediators.py`:** every write to the cluster, with its pre-flight
  checks, budgets and audit log.
- **`pod_observer.py`:** read-only cluster queries.
- **`state.py`:** state kept in a ConfigMap (oldest history is trimmed if it
  outgrows the ConfigMap size limit).
- **`metrics.py`:** the Prometheus `/metrics` counters.
- **`redact.py`:** scrubs everything sent to Claude or to the notification webhook.
- **`web_guard.py`:** the `Host` / `Origin` checks shared by the dashboard and the hub.
- **`orchestrator.py` and `k8s_tools.py`:** Claude's read-only investigation
  behind "Ask Claude".
- **`models.py`:** shared types.
