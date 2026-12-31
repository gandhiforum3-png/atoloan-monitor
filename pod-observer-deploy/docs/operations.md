# Running Pod Observer

[Back to the README](../README.md)

- [Access](#access): who can reach it, and what the API enforces
- [Data sent to Claude](#data-sent-to-claude): masking, turning logs off, the call cap
- [Monitoring Pod Observer itself](#monitoring-pod-observer-itself)
- [State and replicas](#state-and-replicas)

## Access

There is no built-in authentication. The dashboard and API are meant for
internal use: anyone who can reach the Service can view the cluster and apply
fixes. Keep it on a ClusterIP Service and use `kubectl port-forward`, or put
it behind your own authenticating proxy. Set `dashboard.enableActions=false`
for a read-only dashboard.

What the API still enforces without auth:

- **Scope:** fixes (from the dashboard or `/l1/diagnose`) never touch a namespace
  outside `scope.*`, `kube-system` and Pod Observer's own namespace included.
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
logged as one JSON line on stdout, `{"audit": "pod-observer", "action", "actor",
"request", "result", "at"}`, so your log pipeline keeps it permanently.
Dashboard entries include the caller's address (`127.0.0.1` = port-forward).

A NetworkPolicy (on by default) lets nothing else in the cluster reach it;
`kubectl port-forward` still works. To put it behind an Ingress, or let
Prometheus scrape it, allow those namespaces:
`--set 'networkPolicy.allowFromNamespaces={ingress-nginx,monitoring}'`.
It needs a CNI that enforces NetworkPolicy (Calico, Cilium and most managed
clusters do).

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
