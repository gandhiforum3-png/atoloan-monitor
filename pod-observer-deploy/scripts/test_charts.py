"""
Renders both Helm charts the way someone outside this project would install them.
Needs `helm` on PATH and no cluster; without helm it says so and skips.

Run: python test_charts.py
"""
import os
import shutil
import subprocess
import sys

HELM = shutil.which("helm")
if not HELM:
    print("test_charts: skipped, helm isn't on PATH")
    sys.exit(0)

import yaml  # noqa: E402  (a dependency of the kubernetes tooling; only needed with helm)

CHARTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "helm")
IMAGE = ["image.repository=ghcr.io/acme/pod-observer"]
OBSERVER = IMAGE + ["anthropic.allowMissingKey=true"]
HUB = IMAGE + ["clusters[0].name=prod", "clusters[0].url=http://pod-observer.pod-observer.svc"]


def template(chart, sets, release_namespace="pod-observer"):
    cmd = [HELM, "template", "rel", os.path.join(CHARTS, chart), "-n", release_namespace]
    for s in sets:
        cmd += ["--set", s]
    return subprocess.run(cmd, capture_output=True, text=True)


def render(chart, sets, **kw):
    r = template(chart, sets, **kw)
    assert r.returncode == 0, r.stderr
    return [d for d in yaml.safe_load_all(r.stdout) if d]


def one(docs, kind):
    found = [d for d in docs if d["kind"] == kind]
    assert len(found) == 1, f"expected one {kind}, got {len(found)}"
    return found[0]


def pod(docs):
    return one(docs, "Deployment")["spec"]["template"]["spec"]


def env(docs, name):
    return next((e for e in pod(docs)["containers"][0]["env"] if e["name"] == name), None)


for chart, sets, webhook in (("pod-observer", OBSERVER, "NOTIFY_WEBHOOK_URL"),
                             ("pod-observer-hub", HUB, "HUB_NOTIFY_WEBHOOK_URL")):
    # The placeholder image must stop the install, not end in InvalidImageName on the cluster.
    r = template(chart, sets[1:])
    assert r.returncode != 0 and "image.repository" in r.stderr, r.stderr or "placeholder image was accepted"

    docs = render(chart, sets)
    assert "imagePullSecrets" not in pod(docs)
    assert pod(docs)["containers"][0]["image"].startswith("ghcr.io/acme/pod-observer:")
    assert env(docs, webhook) is None

    # A private registry, and an image pinned by digest.
    docs = render(chart, sets + ["imagePullSecrets[0].name=regcred", "image.digest=sha256:abc"])
    assert pod(docs)["imagePullSecrets"] == [{"name": "regcred"}]
    assert pod(docs)["containers"][0]["image"] == "ghcr.io/acme/pod-observer@sha256:abc"

    # The webhook URL is a credential: it can come from a Secret kept outside Helm.
    docs = render(chart, sets + ["notifications.existingSecret=my-hooks", "notifications.existingSecretKey=slack"])
    assert env(docs, webhook)["valueFrom"]["secretKeyRef"] == {"name": "my-hooks", "key": "slack"}
    assert not [d for d in docs if d["kind"] == "Secret" and "webhook-url" in d.get("stringData", {})]

    # ... or from the chart's own Secret, as before.
    docs = render(chart, sets + ["notifications.webhookUrl=https://hooks.example/x"])
    ref = env(docs, webhook)["valueFrom"]["secretKeyRef"]
    secret = next(d for d in docs if d["kind"] == "Secret" and d["metadata"]["name"] == ref["name"])
    assert secret["stringData"][ref["key"]] == "https://hooks.example/x"

    # Values saved by an older chart have none of the new keys (`helm upgrade --reuse-values`).
    docs = render(chart, sets + ["imagePullSecrets=null", "image.digest=null", "notifications.existingSecret=null",
                                 "notifications.existingSecretKey=null"])
    assert env(docs, webhook) is None

# `helm install -n pod-observer --create-namespace` makes the namespace itself: making it
# again fails the install. Installed from another namespace, the chart makes it.
namespaces = lambda docs: [d["metadata"]["name"] for d in docs if d["kind"] == "Namespace"]
assert namespaces(render("pod-observer", OBSERVER)) == []
assert namespaces(render("pod-observer", OBSERVER, release_namespace="default")) == ["pod-observer"]
assert namespaces(render("pod-observer", OBSERVER + ["namespace.create=false"], release_namespace="default")) == []

# The small-cluster example in the README has to be accepted by the API server: request <= limit.
readme = open(os.path.join(CHARTS, "..", "README.md")).read()
row = next(line for line in readme.splitlines() if "small cluster" in line)
flags = [f.split("`")[0].strip() for f in row.split("--set ")[1:]]
res = pod(render("pod-observer", OBSERVER + flags))["containers"][0]["resources"]
mi = lambda s: int(s.removesuffix("Mi"))
assert mi(res["requests"]["memory"]) <= mi(res["limits"]["memory"]), f"README example is invalid: {res}"

print("test_charts: ok")
