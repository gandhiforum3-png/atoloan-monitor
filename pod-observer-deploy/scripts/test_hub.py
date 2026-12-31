"""
Self-checks for hub.py: config validation, the cluster list, proxying (method, query,
body, status passthrough, Origin never forwarded), the Host / Origin guard, an
unreachable cluster, and the uptime / TLS checks with their change alerts.
No cluster or network: agents and sites are in-process fakes.

    python test_hub.py
"""

import asyncio
import time

import httpx
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

import hub

# ---- a fake Pod Observer agent -------------------------------------------------
agent = FastAPI()
seen = {}


@agent.get("/watch/status")
async def status():
    return {"running": True, "problem": None, "remediation_mode": "shadow"}


@agent.get("/watch/needs-attention")
async def needs():
    return {"count": 2, "items": [{}, {}]}


SAME_BUILD = [True]
TWO_TEAMS = [False]
ADDONS = {"certificates": {"items": [{"namespace": "web", "name": "tls", "health": "ok", "problems": []}]},
          "ingresses": {"items": []}}


@agent.get("/cluster/addons")
async def addons():
    return ADDONS


@agent.get("/cluster/images")
async def images_(request: Request):
    # agent-b runs a different build of reg/api:prod (the tag was re-pushed) unless SAME_BUILD
    b = request.url.hostname == "agent-b" and not SAME_BUILD[0]
    run = lambda d: [{"digest": "sha256:ccc" if b and d == "sha256:aaa" else d, "pods": 1}]
    other = {"kind": "Deployment", "namespace": "team-b", "name": "api", "containers": [
        {"name": "api", "image": "reg/other:1", "tag": "1", "ref": "version", "running": run("sha256:ddd")}]}
    return {"items": [
        {"kind": "Deployment", "namespace": "api-uat", "name": "api", "containers": [
            {"name": "api", "image": "reg/api:prod", "tag": "prod", "ref": "mutable", "running": run("sha256:aaa")}]},
        {"kind": "Deployment", "namespace": "web-uat", "name": "web", "containers": [
            {"name": "web", "image": "reg/web:2", "tag": "2", "ref": "version", "running": run("sha256:bbb")}]}] + [other] * TWO_TEAMS[0]}


@agent.api_route("/fix/{action}", methods=["POST"])
async def fix(action: str, request: Request):
    seen["origin"] = request.headers.get("origin")
    seen["query"] = dict(request.query_params)
    return {"action": action, "body": await request.json()}


class Router(httpx.AsyncBaseTransport):
    """agent-a -> the fake agent; anything else -> connection refused."""
    def __init__(self):
        self.asgi = httpx.ASGITransport(app=agent)

    async def handle_async_request(self, request):
        if request.url.host in ("agent-a", "agent-b"):
            return await self.asgi.handle_async_request(request)
        raise httpx.ConnectError("refused", request=request)


# ---- config validation ---------------------------------------------------------
for bad, why in [([{"name": "Prod!", "url": "http://x"}], "bad name"),
                 ([{"name": "a", "url": "http://x"}, {"name": "a", "url": "http://y"}], "duplicate"),
                 ([{"name": "a"}], "no target"),
                 ([], "empty"),
                 ([{"name": "a", "url": "http://x", "endpoints": ["ftp://x"]}], "non-http endpoint")]:
    try:
        hub.load_clusters(bad)
        raise AssertionError(f"accepted config with {why}")
    except ValueError:
        pass

pf = hub.Cluster({"name": "prod", "kubeconfig": "/k/prod", "context": "ctx"})
assert pf.kubectl_args() == ["kubectl", "--kubeconfig", "/k/prod", "--context", "ctx", "-n", "pod-observer",
                             "port-forward", "svc/pod-observer", ":80", "--address", "127.0.0.1"], pf.kubectl_args()

# ---- uptime / TLS checks ----------------------------------------------------------
def site(request):
    host = request.url.host
    if host == "refused.example":
        raise httpx.ConnectError("refused", request=request)
    return httpx.Response({"err.example": 503, "moved.example": 301, "gone.example": 404}.get(host, 200))


async def fake_tls(host, port):
    if host == "badcert.example":
        return {"tls_error": "certificate has expired"}
    return {"tls_expires": time.time() + 86400 * (5 if host == "soon.example" else 60),
            "tls_days_left": 5.0 if host == "soon.example" else 60.0}

hub._tls_cert = fake_tls
hub._check_client = httpx.AsyncClient(transport=httpx.MockTransport(site))


def check(url):
    return asyncio.run(hub.check_endpoint(hub.Endpoint("t", url)))

for url, status, level in [("https://ok.example", "up", "ok"), ("http://ok.example", "up", "ok"),
                           ("https://moved.example", "up", "ok"),          # redirect = site answers
                           ("https://err.example", "down", "bad"), ("https://gone.example", "down", "bad"),
                           ("https://refused.example", "down", "bad"),
                           ("https://soon.example", "up", "warn"),          # cert < HUB_CERT_WARN_DAYS
                           ("https://badcert.example", "up", "bad")]:       # answers, but the cert is broken
    r = check(url)
    assert (r["status"], r["level"]) == (status, level), (url, r)
assert "tls_days_left" not in check("http://ok.example")                   # no TLS check on plain http
assert hub._judge({"https": False, "code": 200, "error": None, "latency_ms": hub.SLOW_MS + 1})["level"] == "warn"

ep = hub.Endpoint("prod", "https://x.example")
base = {"https": True, "code": 200, "error": None, "latency_ms": 5, "tls_days_left": 60.0}
assert ep.record(hub._judge({**base, "checked_at": 1000})) is None                  # first check: no alert
assert ep.record(hub._judge({**base, "checked_at": 1060})) is None                  # unchanged
assert ep.record(hub._judge({**base, "code": 502, "checked_at": 1120})) == "ok"     # ok -> bad
assert ep.down_since == 1120 and ep.view()["uptime_24h"] == 66.67, ep.view()
assert "HTTP 502" in hub._alert_text(ep, "ok") and "[prod]" in hub._alert_text(ep, "ok")
assert ep.record(hub._judge({**base, "checked_at": 1180})) == "bad" and ep.down_since is None
assert "back to normal" in hub._alert_text(ep, "bad")
ep.record(hub._judge({**base, "checked_at": 1180 + hub.HISTORY_S}))                  # older samples age out
assert ep.view()["samples"] == 2, ep.view()

async def check_all():
    await hub.check_all_addons()
    await hub.check_all_endpoints()


# ---- the running hub -----------------------------------------------------------
hub.CHECK_INTERVAL_S = 0       # no background loop: the test runs the checks itself
hub.CLUSTERS.update(hub.load_clusters([
    {"name": "a", "url": "http://agent-a", "endpoints": ["https://ok.example", "https://err.example"]},
    {"name": "down", "url": "http://agent-down"}]))
with TestClient(hub.app, base_url="http://localhost") as c:
    hub._client = httpx.AsyncClient(transport=Router())

    r = c.get("/hub/clusters").json()["clusters"]
    a, down = {x["name"]: x for x in r}["a"], {x["name"]: x for x in r}["down"]
    assert a["ok"] and a["watcher"] == "running" and a["mode"] == "shadow" and a["needs_attention"] == 2, a
    assert not down["ok"] and down["error"], down

    r = c.post("/c/a/fix/restart_pod?dry_run=true", json={"pod": "p"}, headers={"Origin": "http://localhost"})
    assert r.status_code == 200 and r.json() == {"action": "restart_pod", "body": {"pod": "p"}}, r.text
    assert seen["origin"] is None and seen["query"] == {"dry_run": "true"}, seen    # Origin stays at the hub

    assert c.get("/c/a/nope").status_code == 404                 # agent's own status passes through
    assert c.get("/c/zzz/watch/status").status_code == 404       # unknown cluster
    assert c.get("/c/down/watch/status").status_code == 502      # unreachable cluster

    assert c.get("/hub/clusters", headers={"Host": "evil.example"}).status_code == 403
    assert c.get("/health", headers={"Host": "10.42.0.7:8070"}).status_code == 200    # kubelet probe
    assert c.post("/c/a/fix/restart_pod", json={}, headers={"Origin": "http://evil.example"}).status_code == 403
    assert c.get("/").status_code == 200 and "clusterPick" in c.get("/").text

    hub._check_client = httpx.AsyncClient(transport=httpx.MockTransport(site))
    alerts = []
    async def collect(ep, prev):
        alerts.append((ep.url, prev, ep.level))
    hub._notify = collect
    sent = []
    async def send(text, event):
        sent.append(text)
    hub._send = send
    asyncio.run(check_all())
    u = c.get("/hub/uptime").json()
    assert {e["url"]: e["level"] for e in u["endpoints"]} == {"https://ok.example": "ok", "https://err.example": "bad"}, u
    a = {x["name"]: x for x in c.get("/hub/clusters").json()["clusters"]}["a"]
    assert a["endpoints"] == 2 and a["endpoints_down"] == 1, a
    assert alerts == []                                          # first round sets the baseline
    hub.CLUSTERS["a"].endpoints[1].url = "https://ok.example"    # the site recovers
    asyncio.run(check_all())
    assert alerts == [("https://ok.example", "bad", "ok")], alerts

    # add-ons: first poll is the baseline; then a certificate breaks, a new broken Ingress appears, it all recovers
    assert sent == [] and hub.CLUSTERS["a"].addon_levels == {"certificates/web/tls": "ok"}, (sent, hub.CLUSTERS["a"].addon_levels)
    ADDONS["certificates"]["items"][0].update(health="bad", problems=["not ready: Failed"])
    ADDONS["ingresses"]["items"].append({"namespace": "web", "name": "admin", "health": "bad", "problems": ["no ready pods"]})
    asyncio.run(check_all())
    assert sent == ["🚨 [a] Certificate web/tls - not ready: Failed", "🚨 [a] Ingress web/admin - no ready pods"], sent
    assert {x["name"]: x for x in c.get("/hub/clusters").json()["clusters"]}["a"]["addons_bad"] == 2
    sent.clear()
    asyncio.run(check_all())
    assert sent == []                                            # unchanged: no repeat
    ADDONS["certificates"]["items"][0].update(health="ok", problems=[])
    asyncio.run(check_all())
    assert sent == ["✅ [a] Certificate web/tls - healthy again (was bad)"], sent
    assert hub.CLUSTERS["down"].addons_error                     # unreachable cluster: no alert, error kept

    # images across clusters: one reachable cluster, one down -> rows from "a", error for "down"
    im = c.get("/hub/images").json()
    assert im["clusters"] == ["a", "down"] and "down" in im["errors"] and "a" not in im["errors"], im
    api_row = next(r for r in im["rows"] if r["name"] == "api")
    assert api_row["cells"]["a"] == [{"namespace": "api-uat", "image": "reg/api:prod", "tag": "prod", "ref": "mutable",
                                      "running": ["sha256:aaa"]}] and api_row["same_build"] is None, api_row  # nothing to compare
    hub.CLUSTERS["b"] = hub.Cluster({"name": "b", "url": "http://agent-b"})
    rows = {r["name"]: r for r in c.get("/hub/images").json()["rows"]}
    assert rows["api"]["same_build"] is True and rows["web"]["same_build"] is True, rows
    SAME_BUILD[0] = False
    rows = {r["name"]: r for r in c.get("/hub/images").json()["rows"]}
    assert rows["api"]["same_build"] is False and rows["web"]["same_build"] is True, rows
    assert rows["api"]["cells"]["b"][0]["running"] == ["sha256:ccc"], rows["api"]
    # the same name in two namespaces of one cluster: both listed, and no "different builds" guess
    TWO_TEAMS[0] = True
    rows = {r["name"]: r for r in c.get("/hub/images").json()["rows"]}
    assert [x["namespace"] for x in rows["api"]["cells"]["a"]] == ["api-uat", "team-b"] and rows["api"]["same_build"] is None, rows["api"]
    TWO_TEAMS[0] = False
    del hub.CLUSTERS["b"]


# ---- a dead port-forward is rebuilt once, and a write is never sent twice ------------
async def forward_checks():
    c = hub.Cluster({"name": "pf", "kubeconfig": "/k"})
    starts, hits = [], []
    async def start():
        starts.append(1)
        c._forward_url = f"http://fwd-{len(starts)}"
    c._start_forward = start
    c.url_alive = lambda: bool(starts)

    def transport(error):
        def handle(request):
            hits.append((request.method, request.url.host))
            if request.url.host == "fwd-1":
                raise error("gone", request=request)
            return httpx.Response(200, json={})
        return httpx.AsyncClient(transport=httpx.MockTransport(handle))

    hub._client = transport(httpx.ConnectError)
    rs = await asyncio.gather(*(c.request("GET", "/x") for _ in range(5)))
    assert all(r.status_code == 200 for r in rs) and len(starts) == 2, starts      # 5 failures, one rebuild

    starts.clear(); hits.clear()
    assert (await c.request("POST", "/fix")).status_code == 200                     # never connected: safe to resend
    starts.clear(); hits.clear()
    hub._client = transport(httpx.ReadError)
    assert (await c.request("GET", "/x")).status_code == 200
    starts.clear(); hits.clear()
    try:
        await c.request("POST", "/fix")                                             # may have been applied
        raise AssertionError("resent a fix that may already have been applied")
    except httpx.ReadError:
        assert [m for m, _ in hits] == ["POST"], hits
asyncio.run(forward_checks())


# ---- a section that couldn't be read keeps its levels: no alert now, none when it's back ----
async def unread_checks():
    sent = []
    async def send(text, event):
        sent.append(text)
    hub._send = send
    item = {"ingresses/web/a": ("Ingress", {"namespace": "web", "name": "a", "health": "bad", "problems": ["x"]})}
    levels = await hub._alert_changes("a", "addon", {"ingresses/web/a": "bad", "issuers//b": "ok"}, {}, {"ingresses"})
    assert levels == {"ingresses/web/a": "bad"}, levels
    await hub._alert_changes("a", "addon", levels, item)
    assert sent == [], sent
asyncio.run(unread_checks())

print("hub ok")
