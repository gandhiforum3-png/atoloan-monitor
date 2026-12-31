"""
Self-checks for addons.py: certificate expiry / renewal, Ready conditions, Ingress backends
and address, ingress controllers (LoadBalancer pending vs externalIPs), and add-ons whose
CRDs aren't installed or can't be read. No cluster: kubectl is stubbed.

    python test_addons.py
"""

import asyncio
import time

import addons

NOW = time.time()
iso = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
ready = lambda ok: {"conditions": [{"type": "Ready", "status": "True" if ok else "False", "reason": "R", "message": "m"}]}


def cert(status):
    return addons.check_certificate({"metadata": {"namespace": "n", "name": "c"}, "spec": {}, "status": status}, NOW)


assert cert({**ready(True), "notAfter": iso(NOW + 60 * 86400)})["health"] == "ok"
assert cert({**ready(True), "notAfter": iso(NOW + 5 * 86400)})["health"] == "warn"
assert cert({**ready(True), "notAfter": iso(NOW - 60)})["health"] == "bad"                       # expired
assert cert({**ready(False), "notAfter": iso(NOW + 60 * 86400)})["health"] == "bad"
assert cert({})["health"] == "warn"                                                             # still issuing
c = cert({**ready(True), "notAfter": iso(NOW + 40 * 86400), "renewalTime": iso(NOW - 2 * 3600)})
assert c["health"] == "warn" and c["problems"] == ["renewal overdue"], c
assert addons.check_external_secret({"metadata": {"name": "e"}, "spec": {}, "status": {}})["health"] == "warn"
assert addons.check_ready_object({"metadata": {"name": "s"}, "status": ready(False)}, "SecretStore")["health"] == "bad"

# Ingress: backend with endpoints but none ready; defaultBackend counted; address present
ing = {"metadata": {"namespace": "n", "name": "i"},
       "spec": {"defaultBackend": {"service": {"name": "a"}},
                "rules": [{"host": "h", "http": {"paths": [{"backend": {"service": {"name": "b"}}}]}}]},
       "status": {"loadBalancer": {"ingress": [{"hostname": "lb.example"}]}}}
eps = addons._ready_endpoints([
    {"metadata": {"namespace": "n", "labels": {"kubernetes.io/service-name": "a"}}, "endpoints": [{"conditions": {"ready": True}}]},
    {"metadata": {"namespace": "n", "labels": {"kubernetes.io/service-name": "b"}}, "endpoints": [{"conditions": {"ready": False}}]}])
r = addons.check_ingress(ing, {("n", "a"), ("n", "b")}, eps)
assert r["health"] == "bad" and r["problems"] == ["backend Service b has no ready pods"] and r["address"] == ["lb.example"], r
assert addons.check_ingress(ing, {("n", "a"), ("n", "b")}, {("n", "a"): 1, ("n", "b"): 2})["health"] == "ok"

# Controllers: k3s externalIPs patch counts as an external address; DaemonSet counts
lbl = {"app.kubernetes.io/name": "ingress-nginx"}
dep = {"kind": "Deployment", "metadata": {"namespace": "x", "name": "c", "labels": lbl}, "spec": {"replicas": 2}, "status": {"readyReplicas": 2}}
svc = lambda **spec: {"metadata": {"namespace": "x", "name": "s", "labels": lbl}, "spec": {"type": "LoadBalancer", **spec}, "status": {}}
assert addons.check_controller(dep, [svc()])["health"] == "bad"
assert addons.check_controller(dep, [svc(externalIPs=["172.31.46.234"])])["health"] == "ok"
assert addons.check_controller({**dep, "status": {"readyReplicas": 1}}, [])["health"] == "warn"
ds = {"kind": "DaemonSet", "metadata": {"namespace": "x", "name": "d", "labels": lbl}, "status": {"desiredNumberScheduled": 2, "numberReady": 0}}
assert addons.check_controller(ds, [])["health"] == "bad"


# Whole report: cert-manager not installed, external-secrets forbidden, the rest empty
async def fake_kubectl_json(*args):
    if args[1].endswith("cert-manager.io"):
        return 1, {}, f'error: the server doesn\'t have a resource type "{args[1]}"'
    if args[1].endswith("external-secrets.io"):
        return 1, {}, "Error from server (Forbidden): externalsecrets.external-secrets.io is forbidden"
    return 0, {"items": []}, ""

addons._kubectl_json = fake_kubectl_json
d = asyncio.run(addons.get_addons())
assert d["certificates"]["installed"] is False and d["certificates"]["error"] is None, d["certificates"]
assert d["external_secrets"]["installed"] is True and "Forbidden" in d["external_secrets"]["error"], d["external_secrets"]
assert d["summary"] == {"bad": 0, "warn": 0, "errors": 2}, d["summary"]

# A backend that is an ExternalName Service has no pods to be ready.
async def external(*args):
    if args[1] == "services":
        return 0, {"items": [{"metadata": {"namespace": "n", "name": s}, "spec": {"type": t}} for s, t in (("a", "ExternalName"), ("b", "ClusterIP"))]}, ""
    return 0, {"items": [ing] if args[1].startswith("ingresses") else []}, ""
addons._kubectl_json = external
i = asyncio.run(addons.get_addons())["ingresses"]["items"][0]
assert i["problems"] == ["backend Service b has no ready pods"], i

print("addons ok")
