# Upgrading and uninstalling

[Back to the README](../README.md)

## Upgrading to a new image version

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  -t ghcr.io/YOUR_GH_USERNAME/k8s-pod-observer:1.2.0 --push .

helm upgrade pod-observer ./helm/pod-observer \
  -n pod-observer --reset-then-reuse-values \
  --set image.tag=1.2.0
```

`--reset-then-reuse-values` (Helm 3.14+) keeps your settings and takes the new chart's
defaults for the rest. `--reuse-values` would keep the old chart's defaults.

## Argo CD or `helm template`

With `pod-observer` as the release namespace, the chart no
longer renders the Namespace object there (Helm couldn't install it). Use `CreateNamespace=true`,
and keep Argo CD from pruning the old one: deleting it also deletes the saved history.

## From chart 1.0.0

With Helm 4, add `--server-side=false` to that
one upgrade. 1.0.0 let Kubernetes default the Deployment to RollingUpdate;
1.1.0 uses Recreate, and Helm 4's server-side apply won't clear the leftover
RollingUpdate settings (the upgrade fails with "rollingUpdate: Forbidden"). A
client-side upgrade clears them; later upgrades don't need the flag.

With any Helm version, `rbac.scope` is gone (the upgrade fails if it's set to `namespace`), and the
NetworkPolicy now blocks in-cluster access. Add your Ingress or Prometheus
namespace to `networkPolicy.allowFromNamespaces`.

## Uninstall

```bash
helm uninstall pod-observer -n pod-observer
```

This leaves the namespace and the saved history (ConfigMap `pod-observer-state`) when
the namespace was made by `--create-namespace`: `kubectl delete ns pod-observer`
removes both. A namespace the chart created itself is deleted with the release.

"release: not found"? It was installed without `-n`, so Helm keeps the release in
another namespace. `helm list -A` shows which one: use it here and for upgrades.
