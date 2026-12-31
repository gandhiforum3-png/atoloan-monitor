# Pod Observer

Watches the pods in a Kubernetes cluster, works out why they're failing, and
fixes the safe cases itself. Everything else lands on a dashboard with the
steps to fix it by hand.

- **Works on any cluster:** EKS, GKE, AKS, k3s or kind, on `amd64` and `arm64` nodes.
- **Fixes nothing on its own until you say so:** it starts in shadow mode, where it only
  proposes fixes.
- **Stays within limits:** rollbacks, restarts and memory increases have budgets,
  dry runs and checks afterwards.
- **Claude is optional:** watching, diagnosis and automatic fixes are plain rules. A key
  adds "Ask Claude" and Claude's notes on escalations.

## Try it on your machine

No image or Helm needed, just `kubectl`, Python 3.12 and a cluster:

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

## Before you install

**What it needs**

| | |
|---|---|
| Kubernetes | A version within one minor of the image's kubectl (v1.36, so 1.35 to 1.37). For others, [build the image](#1-build-and-push-the-image) with your version |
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
them, [masked](docs/operations.md#data-sent-to-claude) incident details go to those two places only.

## Install

### 1. Build and push the image

You need a registry to host the image: your own, or a public one like GitHub
Container Registry (GHCR), which is free for public images.

```bash
# One-time: enable multi-platform builds
docker buildx create --use --name pod-observer-builder

# Build for both architectures and push in one step
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  -t ghcr.io/YOUR_GH_USERNAME/k8s-pod-observer:1.1.0 \
  --push .
```

Cluster older or newer than Kubernetes 1.35 to 1.37? Add
`--build-arg KUBECTL_VERSION=v1.<your server minor>.x`. Pod Observer checks at startup,
logs a warning, and shows a dashboard banner when the versions are too far apart.

### 2. Install the chart

Point `kubectl` at the target cluster (`kubectl config use-context ...`), then:

```bash
helm install pod-observer ./helm/pod-observer \
  -n pod-observer --create-namespace \
  --set image.repository=ghcr.io/YOUR_GH_USERNAME/k8s-pod-observer \
  --set image.tag=1.1.0 \
  --set anthropic.apiKey=$ANTHROPIC_API_KEY
```

No Claude key? Replace the last line with `--set anthropic.allowMissingKey=true`.

To give the namespace the "restricted" Pod Security profile, which Pod Observer
meets: `kubectl label ns pod-observer pod-security.kubernetes.io/enforce=restricted`.

### 3. Open the dashboard

```bash
kubectl -n pod-observer port-forward svc/pod-observer 8080:80   # http://localhost:8080/
```

### 4. Turn on automatic fixes

Review what it proposes in shadow mode first. When you're happy with it:

```bash
helm upgrade pod-observer ./helm/pod-observer \
  -n pod-observer --reset-then-reuse-values \
  --set watcher.remediationMode=enforce
```

[What gets fixed automatically](docs/auto-remediation.md) lists every fix and its limits.
To keep it away from something, label the pod, workload or namespace:

```bash
kubectl label namespace payments pod-observer.io/auto-remediate=false
```

## Common settings

| What | Flag | Default |
|---|---|---|
| Only auto-fix some namespaces (all are still watched) | `--set 'scope.includeNamespaces={team-a,team-b}'` | every namespace |
| Use a Secret you manage separately (External Secrets, Sealed Secrets, etc.) | `--set anthropic.existingSecret=my-secret --set anthropic.existingSecretKey=my-key` | chart creates its own |
| Use less memory on a small cluster | `--set kubectlMaxConcurrent=2 --set resources.requests.memory=128Mi --set resources.limits.memory=256Mi` | 6 at once, 192Mi, 512Mi |
| Pull from a private registry | `--set 'imagePullSecrets[0].name=regcred'` (a Secret in the `pod-observer` namespace) | none |
| Pin the exact image | `--set image.digest=sha256:...` | by tag |
| Keep the webhook URL in a Secret you manage | `--set notifications.existingSecret=my-secret --set notifications.existingSecretKey=my-key` | `notifications.webhookUrl` |
| Install without a Claude API key | `--set anthropic.allowMissingKey=true` | a key is required |

Every setting, with comments: [values.yaml](helm/pod-observer/values.yaml).

## Documentation

| Page | What's in it |
|---|---|
| [What gets fixed automatically](docs/auto-remediation.md) | Scope, safety limits, each fix, approvals, opt-in fixes, maintenance windows, notifications |
| [Dashboard](docs/dashboard.md) | Every tab, the pod drawer, read-only mode |
| [Several clusters (hub)](docs/hub.md) | One dashboard for all clusters, uptime and TLS checks, AWS / Google Cloud / Azure checks |
| [Running Pod Observer](docs/operations.md) | Access, data sent to Claude, metrics and alerts, state |
| [Upgrading and uninstalling](docs/upgrading.md) | New versions, notes for chart 1.0.0, removal |
| [Tests and code layout](docs/development.md) | Test suites, what each module does |
| [Security](SECURITY.md) | Risks to know, reporting a vulnerability |
| [Contributing](CONTRIBUTING.md) | Setup, what to run before a pull request |
