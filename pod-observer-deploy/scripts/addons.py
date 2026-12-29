"""
Health of the cluster add-ons the apps depend on, read-only:

  - cert-manager: Certificates (Ready, days left, renewal overdue) and (Cluster)Issuers
  - External Secrets: ExternalSecrets (synced?) and (Cluster)SecretStores (can they reach the provider?)
  - Ingresses: an address assigned, and every backend Service exists with ready endpoints
  - Ingress controllers (ingress-nginx, Traefik): replicas ready, and the LoadBalancer
    Service has an external address (on plain EC2 / k3s it needs spec.externalIPs)

An add-on whose CRDs aren't installed is reported as installed=False, not as an error.
Every item gets health ok / warn / bad and a plain-language problem list.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime
from typing import Optional

from pod_observer import _kubectl_json

CERT_WARN_DAYS = 14          # cert-manager renews 30 days out by default: under 14 left means renewal is failing
RENEWAL_GRACE_S = 3600       # renewalTime this far in the past and still not renewed -> overdue
CERT_RETRY_AFTER_S   = 3600  # cert-manager's own first retry comes after an hour; later ones back off up to 32 h
SECRET_RETRY_AFTER_S = 300   # let External Secrets' own quick retries go first
CONTROLLER_NAMES = ("ingress-nginx", "traefik")


def _ts(s: Optional[str]) -> Optional[float]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _ready(obj: dict) -> tuple[Optional[bool], str, str]:
    """(Ready condition as bool or None if absent, reason, message)."""
    for c in obj.get("status", {}).get("conditions") or []:
        if c.get("type") == "Ready":
            return c.get("status") == "True", c.get("reason") or "", c.get("message") or ""
    return None, "", ""


def _worst(*levels: str) -> str:
    return max(levels, key=["ok", "warn", "bad"].index)


async def failing() -> dict[str, dict[tuple[str, str], Optional[dict]]]:
    """
    For L1: {"Certificate" | "ExternalSecret": {(namespace, name): None if healthy, else what's wrong}}.
    A kind that isn't installed or couldn't be read is left out. "retry": a new attempt could help
    now (it has failed for a while, nothing is in progress, and its issuer / store works).
    """
    now = time.time()
    names = ("certificates.cert-manager.io", "issuers.cert-manager.io", "clusterissuers.cert-manager.io",
             "externalsecrets.external-secrets.io", "secretstores.external-secrets.io", "clustersecretstores.external-secrets.io")
    res = dict(zip(names, await asyncio.gather(*(_list(n) for n in names))))
    out: dict = {}
    for kind, resource, check, ref_key, default, parents, min_age in (
            ("Certificate", names[0], lambda o: check_certificate(o, now), "issuerRef", "Issuer", names[1:3], CERT_RETRY_AFTER_S),
            ("ExternalSecret", names[3], check_external_secret, "secretStoreRef", "SecretStore", names[4:6], SECRET_RETRY_AFTER_S)):
        installed, items, err = res[resource]
        if not installed or err:
            continue
        works = {(p.get("kind"), p["metadata"].get("namespace"), p["metadata"]["name"]) for n in parents for p in res[n][1] if _ready(p)[0]}
        out[kind] = found = {}
        for o in items:
            view, meta, st = check(o), o["metadata"], o.get("status", {})
            if not view["problems"]:
                found[meta["namespace"], meta["name"]] = None
                continue
            conds = {c.get("type"): c for c in st.get("conditions") or []}
            since = _ts(st.get("lastFailureTime")) or _ts((conds.get("Ready") or {}).get("lastTransitionTime"))
            if view["ready"] and view.get("renewal_time"):
                since = max(since or 0, view["renewal_time"])         # still valid, but its renewal is overdue
            ref = o.get("spec", {}).get(ref_key) or {}
            parent = ref.get("kind") or default
            found[meta["namespace"], meta["name"]] = {
                "why": "; ".join(view["problems"]),
                "retry": bool(since) and now - since >= min_age and (conds.get("Issuing") or {}).get("status") != "True"
                         and (parent, None if parent.startswith("Cluster") else meta["namespace"], ref.get("name")) in works}
    return out


async def _list(resource: str) -> tuple[bool, list, Optional[str]]:
    """(installed, items, error). A resource type the API server doesn't know = not installed."""
    rc, obj, err = await _kubectl_json("get", resource, "-A")
    if rc == 0:
        return True, obj.get("items", []), None
    if "doesn't have a resource type" in err or "the server could not find the requested resource" in err:
        return False, [], None
    return True, [], err.strip()[:300] or f"kubectl get {resource} failed"


def _meta(o: dict) -> dict:
    m = o.get("metadata", {})
    return {"namespace": m.get("namespace"), "name": m.get("name")}


# ---- cert-manager -------------------------------------------------------------

def check_certificate(o: dict, now: float) -> dict:
    ready, reason, msg = _ready(o)
    st, spec = o.get("status", {}), o.get("spec", {})
    not_after, renewal = _ts(st.get("notAfter")), _ts(st.get("renewalTime"))
    days = round((not_after - now) / 86400, 1) if not_after else None
    problems, level = [], "ok"
    if ready is False:
        problems.append(f"not ready: {reason}{f'. {msg}' if msg else ''}")
        level = "bad"
    elif ready is None:
        problems.append("no Ready condition yet (still being issued?)")
        level = "warn"
    if days is not None and days <= 0:
        problems.append("certificate has expired")
        level = "bad"
    elif days is not None and days < CERT_WARN_DAYS:
        problems.append(f"expires in {days:.0f} days. Renewal isn't happening")
        level = _worst(level, "warn")
    if renewal and now - renewal > RENEWAL_GRACE_S and (days is None or days >= CERT_WARN_DAYS):
        problems.append("renewal overdue")
        level = _worst(level, "warn")
    return {**_meta(o), "secret": spec.get("secretName"), "dns_names": spec.get("dnsNames") or [],
            "issuer": f"{(spec.get('issuerRef') or {}).get('kind', 'Issuer')}/{(spec.get('issuerRef') or {}).get('name', '')}",
            "ready": ready, "not_after": not_after, "renewal_time": renewal, "days_left": days,
            "health": level, "problems": problems}


def check_ready_object(o: dict, kind: str, extra: Optional[dict] = None) -> dict:
    """Issuers, ClusterIssuers, SecretStores, ClusterSecretStores: healthy == Ready condition True."""
    ready, reason, msg = _ready(o)
    level = "bad" if ready is False else "warn" if ready is None else "ok"
    problems = [] if ready else [f"not ready: {reason}{f'. {msg}' if msg else ''}" if ready is False else "no Ready condition yet"]
    return {"kind": kind, **_meta(o), **(extra or {}), "ready": ready, "health": level, "problems": problems}


# ---- External Secrets ----------------------------------------------------------

def check_external_secret(o: dict) -> dict:
    ready, reason, msg = _ready(o)
    spec, st = o.get("spec", {}), o.get("status", {})
    store = spec.get("secretStoreRef") or {}
    level = "bad" if ready is False else "warn" if ready is None else "ok"
    problems = [] if ready else [f"not synced: {reason}{f'. {msg}' if msg else ''}" if ready is False else "never synced yet"]
    return {**_meta(o), "store": f"{store.get('kind', 'SecretStore')}/{store.get('name', '')}",
            "target": (spec.get("target") or {}).get("name") or _meta(o)["name"],
            "refresh_interval": spec.get("refreshInterval"), "refreshed": _ts(st.get("refreshTime")),
            "ready": ready, "health": level, "problems": problems}


def _store_provider(o: dict) -> Optional[str]:
    return next(iter((o.get("spec") or {}).get("provider") or {}), None)


# ---- Ingresses ----------------------------------------------------------------

def _ready_endpoints(slices: list) -> dict[tuple[str, str], int]:
    """(namespace, service) -> number of ready endpoints, from EndpointSlices. None: an ExternalName Service, which has none."""
    out: dict[tuple[str, str], int] = {}
    for s in slices:
        svc = (s.get("metadata", {}).get("labels") or {}).get("kubernetes.io/service-name")
        if not svc:
            continue
        key = (s["metadata"].get("namespace"), svc)
        out[key] = out.get(key, 0) + sum(1 for e in s.get("endpoints") or []
                                         if (e.get("conditions") or {}).get("ready", True) is not False)
    return out


def check_ingress(o: dict, services: set, ready_eps: dict) -> dict:
    meta, spec = _meta(o), o.get("spec", {})
    ns = meta["namespace"]
    backends: dict[str, dict] = {}

    def add(b: Optional[dict]):
        svc = (b or {}).get("service") or {}
        if svc.get("name") and svc["name"] not in backends:
            backends[svc["name"]] = {"service": svc["name"], "exists": (ns, svc["name"]) in services,
                                     "ready_endpoints": ready_eps.get((ns, svc["name"]), 0)}

    add(spec.get("defaultBackend"))
    for rule in spec.get("rules") or []:
        for p in (rule.get("http") or {}).get("paths") or []:
            add(p.get("backend"))
    lb = (o.get("status", {}).get("loadBalancer") or {}).get("ingress") or []
    address = [x.get("ip") or x.get("hostname") for x in lb if x.get("ip") or x.get("hostname")]
    problems, level = [], "ok"
    for b in backends.values():
        if not b["exists"]:
            problems.append(f"backend Service {b['service']} doesn't exist")
            level = "bad"
        elif b["ready_endpoints"] == 0:
            problems.append(f"backend Service {b['service']} has no ready pods")
            level = "bad"
    if not address:
        problems.append("no address assigned by the ingress controller")
        level = _worst(level, "warn")
    return {**meta, "class": spec.get("ingressClassName"), "hosts": [r.get("host") for r in spec.get("rules") or [] if r.get("host")],
            "tls": bool(spec.get("tls")), "address": address, "backends": list(backends.values()),
            "health": level, "problems": problems}


# ---- Ingress controllers --------------------------------------------------------

def check_controller(w: dict, lb_services: list) -> dict:
    meta, st = _meta(w), w.get("status", {})
    kind = w.get("kind")
    if kind == "DaemonSet":
        desired, ready = st.get("desiredNumberScheduled", 0), st.get("numberReady", 0)
    else:
        desired, ready = (w.get("spec") or {}).get("replicas", 1), st.get("readyReplicas", 0)
    name_label = (w.get("metadata", {}).get("labels") or {}).get("app.kubernetes.io/name")
    svcs = [s for s in lb_services if s["metadata"].get("namespace") == meta["namespace"]
            and (s["metadata"].get("labels") or {}).get("app.kubernetes.io/name") == name_label]
    problems, level = [], "ok"
    if desired and not ready:
        problems.append("no controller pod is ready. Every Ingress behind it is down")
        level = "bad"
    elif ready < desired:
        problems.append(f"{ready}/{desired} controller pods ready")
        level = "warn"
    external = []
    for s in svcs:
        ips = [x.get("ip") or x.get("hostname") for x in (s.get("status", {}).get("loadBalancer") or {}).get("ingress") or []]
        ips += (s.get("spec") or {}).get("externalIPs") or []
        external += [i for i in ips if i]
        if not ips:
            problems.append(f"Service {s['metadata']['name']} (LoadBalancer) has no external address. Pending forever on "
                            "plain EC2 / k3s without a load-balancer controller; set spec.externalIPs")
            level = "bad"
    return {"kind": kind, **meta, "controller": name_label, "desired": desired, "ready": ready,
            "external": external, "health": level, "problems": problems}


# ---- everything ----------------------------------------------------------------

async def get_addons() -> dict:
    now = time.time()
    names = ["certificates.cert-manager.io", "issuers.cert-manager.io", "clusterissuers.cert-manager.io",
             "externalsecrets.external-secrets.io", "secretstores.external-secrets.io",
             "clustersecretstores.external-secrets.io", "ingresses.networking.k8s.io",
             "endpointslices.discovery.k8s.io", "services"]
    res = dict(zip(names, await asyncio.gather(*(_list(n) for n in names))))
    sel = f"app.kubernetes.io/name in ({','.join(CONTROLLER_NAMES)})"
    rc, ctl, ctl_err = await _kubectl_json("get", "deployments,daemonsets", "-A", "-l", sel)

    def section(installed: bool, items: list, *errors: Optional[str]) -> dict:
        return {"installed": installed, "error": next((e for e in errors if e), None), "items": items}

    ci, certs, ce = res["certificates.cert-manager.io"]
    _, iss, ie = res["issuers.cert-manager.io"]
    _, ciss, cie = res["clusterissuers.cert-manager.io"]
    ei, ess, ee = res["externalsecrets.external-secrets.io"]
    _, ss, se = res["secretstores.external-secrets.io"]
    _, css, cse = res["clustersecretstores.external-secrets.io"]
    _, ings, ge = res["ingresses.networking.k8s.io"]
    _, slices, sle = res["endpointslices.discovery.k8s.io"]
    _, svcs, sve = res["services"]

    services = {(s["metadata"].get("namespace"), s["metadata"].get("name")) for s in svcs}
    ready_eps = _ready_endpoints(slices) | {
        (s["metadata"].get("namespace"), s["metadata"].get("name")): None for s in svcs
        if (s.get("spec") or {}).get("type") == "ExternalName"}
    lb = [s for s in svcs if (s.get("spec") or {}).get("type") == "LoadBalancer"]

    out = {
        "certificates": section(ci, [check_certificate(o, now) for o in certs], ce),
        "issuers": section(ci, [check_ready_object(o, "ClusterIssuer") for o in ciss]
                           + [check_ready_object(o, "Issuer") for o in iss], ie, cie),
        "external_secrets": section(ei, [check_external_secret(o) for o in ess], ee),
        "secret_stores": section(ei, [check_ready_object(o, "ClusterSecretStore", {"provider": _store_provider(o)}) for o in css]
                                 + [check_ready_object(o, "SecretStore", {"provider": _store_provider(o)}) for o in ss], se, cse),
        "ingresses": section(True, [] if sle or sve else      # can't judge backends we couldn't read
                             [check_ingress(o, services, ready_eps) for o in ings], ge, sle, sve),
        "ingress_controllers": section(True, [check_controller(w, lb) for w in (ctl.get("items", []) if rc == 0 else [])],
                                       None if rc == 0 else ctl_err.strip()[:300]),
    }
    items = [i for s in out.values() for i in s["items"]]
    out["summary"] = {"bad": sum(i["health"] == "bad" for i in items), "warn": sum(i["health"] == "warn" for i in items),
                      "errors": sum(1 for s in out.values() if s["error"])}
    return out
