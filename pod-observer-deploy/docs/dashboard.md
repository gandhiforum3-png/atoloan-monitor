# Dashboard

[Back to the README](../README.md)

## Tabs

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
- **Why it broke** (part of Overview). Expand an open issue, or open a failing pod, to see the cause, the last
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
  copies the app's pod template, so it has the app's image and Secrets. Server-side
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
  LoadBalancer Service with an external address; on plain EC2 / k3s that means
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
- **Activity**. Every fix applied to the cluster, by L1 or from the dashboard, and
  a health sweep of any namespace.
- **Cloud** and **Uptime**. Only behind the [hub](hub.md).

Press `/` or Ctrl/Cmd+K to find a pod, workload, node or namespace by name. **Settings**
takes an Anthropic API key, kept in that browser.

## The pod drawer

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

## Read-only mode

Set `dashboard.enableActions=false` for a read-only dashboard; the `/fix/*`
endpoints and pausing or resuming auto-fix then return 403, and *Run L1 runbook*
only diagnoses. Tickets can still be acknowledged and annotated. The watcher follows
its own setting (`watcher.remediationMode`).
