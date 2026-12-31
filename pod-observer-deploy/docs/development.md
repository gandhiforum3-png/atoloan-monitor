# Tests and code layout

[Back to the README](../README.md) · [Contributing](../CONTRIBUTING.md)

## Tests

- **Unit / logic checks** (no cluster): `npm test` runs all of them.
- **Dashboard in a real browser** (no cluster; a fake `kubectl` serves a small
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
  so every run also tests the upgrade path.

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
- **`explain.py`:** "Why it broke": the cause, what changed, and the fix the evidence supports.
- **`l2.py`:** the "Needs an engineer" queue.
- **`images.py`, `backups.py`, `addons.py`, `ops_jobs.py`:** the Deployed, Backups, Add-ons
  and Ops jobs tabs.
- **`hub.py`:** the hub, with one module per cloud: `aws_checks.py`, `gcp_checks.py`,
  `azure_checks.py`.
- **`models.py`:** shared types.
