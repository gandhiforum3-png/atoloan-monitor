# What gets fixed automatically

[Back to the README](../README.md)

**L1** is the built-in rule-based runbook: it diagnoses each incident and applies the
safe fixes. What it can't fix goes to **L2**, the "Needs an engineer" queue.

- [Scope](#scope): which pods it may fix, and how to opt out
- [Safety limits](#safety-limits): shadow mode, rollbacks, budgets, pre-flight checks
- [What it does for each failure](#what-it-does-for-each-failure)
- [Fixes that need approval](#fixes-that-need-approval) and [opt-in fixes](#opt-in-fixes)
- [Maintenance windows](#maintenance-windows), [reading Secrets](#reading-secrets), [notifications](#notifications), [throughput](#throughput)

## Scope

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

## Safety limits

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
  DaemonSets. Bare pods and Jobs are diagnose-only, except Jobs that
  [opt in](#opt-in-fixes) to a rerun.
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

Fixes you trigger yourself from the dashboard don't count against the budgets.

## What it does for each failure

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

## Fixes that need approval

Some fixes change a workload or node in ways L1 shouldn't
decide alone:

- add a startup probe, when a liveness probe keeps killing a slow starter that L1
  can't tell was never Ready;
- scale up by one replica, when CPU is pegged (Deployments with no HPA and fewer
  than 10 replicas);
- cordon NotReady nodes when several are lost at once.

L1 proposes these and marks the incident "needs human". The dashboard
shows an **Approve** button on the open issue, which runs the usual
dry-run -> confirm -> apply flow. Draining a node always stays with a human.

## Opt-in fixes

These cost money, cause downtime or can repeat work, so L1 only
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

## Maintenance windows

Automatic fixes pause (diagnosis and notifications
continue) when:

- someone clicks **Pause auto-fix** in the dashboard, or calls
  `POST /pause {"minutes": 60, "reason": "..."}` (`DELETE /pause` resumes);
- a pod, workload or namespace carries the annotation
  `pod-observer.io/pause-until: "2026-10-01T18:00:00Z"`.

## Reading Secrets

By default Pod Observer can't read Secrets, so checks
like "does this imagePullSecret exist" report "can't check". Set
`rbac.readSecrets=true` to allow existence checks. This grants `get` on
Secrets, which many security teams forbid, so it's opt-in.

## Notifications

Set `notifications.webhookUrl` (a Slack incoming webhook,
or any HTTPS endpoint that takes JSON) to get a message whenever L1 fixes
something, escalates, proposes a fix in shadow mode, or an incident it told you
about recovers, whoever fixed it. Set `notifications.dashboardUrl` to add an "Open" link to the pod.
An unchanged incident is repeated at most every `notifications.repeatMinutes`
(default 60). An escalated incident that stays the same isn't re-diagnosed for
30 minutes, so a stuck pod doesn't generate a Claude call every few minutes.
Messages go through the same redaction as Claude's input (`scripts/redact.py`),
because they can quote log lines.

## Throughput

Incidents are handled in parallel (`watcher.maxConcurrent`,
default 4), one at a time per workload, so two failing pods of the same
Deployment never trigger two rollbacks. While L1 is changing a workload, a
dashboard fix on it returns 409 until L1 has verified its own fix, and L1 skips
a workload that an engineer is changing.
