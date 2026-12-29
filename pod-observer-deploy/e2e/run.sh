#!/usr/bin/env bash
# End-to-end test: install Pod Observer in ENFORCE mode on a throwaway cluster,
# break real workloads, and check that L1 actually fixes them.
#
#   kind:      kind create cluster --name pod-observer-e2e --config e2e/kind.yaml && e2e/run.sh
#   minikube:  minikube start -p pod-observer-e2e --nodes 3 --extra-config=kubelet.rotate-server-certificates=true && e2e/run.sh
#
# Refuses to run on any other kube context. The scenarios deliberately break things.
set -euo pipefail
cd "$(dirname "$0")/.."

CTX=$(kubectl config current-context)
case "$CTX" in
  kind-pod-observer-e2e|pod-observer-e2e) ;;      # exact names: this deletes the pod-observer namespace
  *) echo "Refusing to run on context '$CTX': e2e breaks workloads on purpose." >&2
     echo "Use a kind cluster or a minikube profile named pod-observer-e2e." >&2
     exit 2 ;;
esac

# Unique tag per run: with a fixed tag and pullPolicy=Never, helm sees no spec
# change and the OLD image keeps running.
TAG="e2e-$(date +%s)"
IMAGE="pod-observer:$TAG"

echo "==> kubelet certificates and metrics-server (disk and CPU usage)"
approve() { kubectl get csr -o json | python3 -c 'import json,sys
for c in json.load(sys.stdin)["items"]:
    if c["spec"]["signerName"] == "kubernetes.io/kubelet-serving" and not c["status"].get("conditions"): print(c["metadata"]["name"])' \
  | xargs -n1 kubectl certificate approve 2>/dev/null || true; }
for _ in 1 2 3 4 5 6; do approve; sleep 5; done      # each kubelet asks a little after it joins
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.8.0/components.yaml >/dev/null
kubectl -n kube-system rollout status deploy/metrics-server --timeout=240s

echo "==> starting clean (no previous release, state or scenario leftovers)"
helm uninstall pod-observer --wait >/dev/null 2>&1 || true
kubectl delete namespace pod-observer e2e e2e-quota --ignore-not-found --wait=true --timeout=180s
echo "==> building $IMAGE"
docker build -q -t "$IMAGE" .
echo "==> loading image into $CTX"
case "$CTX" in
  kind-*) kind load docker-image "$IMAGE" --name "${CTX#kind-}" ;;
  *)      minikube -p "$CTX" image load "$IMAGE" ;;
esac

SETS=(--set image.repository=pod-observer --set image.tag="$TAG" --set image.pullPolicy=Never
      --set anthropic.allowMissingKey=true --set watcher.remediationMode=enforce --set watcher.cooldownSeconds=20)
kubectl create namespace e2e >/dev/null      # the Job-rerun Role is created in it
FEATURES=(--set autoRemediation.growVolumes=true --set 'autoRemediation.rerunJobNamespaces={e2e}')

# Upgrade path: install the chart as of $UPGRADE_FROM (default: the last commit)
# first, so the install below is a real `helm upgrade`. UPGRADE_FROM= skips it.
UPGRADE_FROM=${UPGRADE_FROM-HEAD}
if [ -n "$UPGRADE_FROM" ]; then
  echo "==> upgrade check: installing the chart from $UPGRADE_FROM first"
  OLD=$(mktemp -d)
  git archive "$UPGRADE_FROM" helm/pod-observer | tar -x -C "$OLD"
  helm install pod-observer "$OLD/helm/pod-observer" --wait --timeout 4m "${SETS[@]}"
  # Charts before the Recreate strategy need the documented one-time client-side
  # upgrade (README -> Upgrading); later upgrades are tested with server-side apply.
  grep -q Recreate "$OLD/helm/pod-observer/templates/deployment.yaml" || SETS+=(--server-side=false)
fi

echo "==> installing this chart (remediationMode=enforce)"
helm upgrade --install pod-observer ./helm/pod-observer --wait --timeout 4m "${SETS[@]}" "${FEATURES[@]}"
# Shorter timings so each scenario takes seconds, not the production-safe minutes.
kubectl -n pod-observer set env deploy/pod-observer \
  WATCHER_RELIST_SECONDS=30 WATCHER_NOT_READY_SECONDS=40 WATCHER_CONTAINER_CREATING_SECONDS=45 \
  WATCHER_SWEEP_SECONDS=15 L1_HUNG_SECONDS=40 L1_UNCORDON_SECONDS=20 \
  L1_BAD_NODE_SECONDS=30 L1_ADDON_SECONDS=15 L1_CONFIG_SETTLE_SECONDS=5 \
  L1_NODE_LOST_SECONDS=20 L1_SCALE_DOWN_SECONDS=30 L1_VOLUME_FULL_PERCENT=1 \
  WATCHER_MAX_CONCURRENT=12 REMEDIATION_BUDGET_CLUSTER=100       # the scenarios run in parallel
kubectl -n pod-observer rollout status deploy/pod-observer --timeout=180s

python3 e2e/test_e2e.py
