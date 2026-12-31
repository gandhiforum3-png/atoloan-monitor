"""
Pod Observer hub: one dashboard for several clusters.

Each cluster keeps its own Pod Observer (watching, fixing, state). The hub serves the
same dashboard and forwards /c/<cluster>/<path> to that cluster's Pod Observer API,
reached either through `kubectl port-forward` (kubeconfig per cluster) or a plain URL.

    HUB_CONFIG=hub-clusters.json uvicorn hub:app --port 8070

hub-clusters.json:
    [
      {"name": "dev",  "kubeconfig": "~/.kube/config-dev"},
      {"name": "prod", "kubeconfig": "~/.kube/config-prod", "context": "default",
       "endpoints": ["https://example.com", "https://admin.example.com/"]},
      {"name": "local", "url": "http://127.0.0.1:8080"}
    ]
Optional per cluster: "namespace" (default pod-observer), "service" (default pod-observer).
Every HUB_CHECK_SECONDS the hub also reads each cluster's /cluster/addons (ingress, certificates,
external secrets) and alerts when any of them changes health.
"cloud": read-only checks of the environment's cloud resources every HUB_CLOUD_SECONDS
(default 300) with your cloud credentials. "provider" picks the module (CLOUD_PROVIDERS);
"aws", "gcp" and "azure" so far. See aws_checks.py, gcp_checks.py, azure_checks.py for their keys.
"endpoints": public URLs the hub checks every HUB_CHECK_SECONDS (default 60) from outside the
cluster: HTTP status (< 400 is up, no redirects followed), response time, and the TLS certificate
(verified, days left). Level changes go to HUB_NOTIFY_WEBHOOK_URL.

No login yet: bind to 127.0.0.1 only. Anyone who can reach the hub can apply fixes in every cluster.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import ssl
import time
import urllib.request
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit

import certifi
import httpx
from fastapi import FastAPI, HTTPException, Request

import aws_checks
import azure_checks
import gcp_checks
import web_guard

# provider -> module (see aws_checks.py for the interface); another cloud is one more module here.
CLOUD_PROVIDERS = {"aws": aws_checks, "gcp": gcp_checks, "azure": azure_checks}
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, Response

logger = logging.getLogger("pod-observer.hub")
logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")

STATIC_DIR = Path(__file__).parent / "static"
PROXY_TIMEOUT_S = float(os.environ.get("HUB_PROXY_TIMEOUT_SECONDS", "300"))   # L2 diagnosis can take minutes
ALLOWED_HOSTS = {"localhost", "127.0.0.1", "::1"} | {
    h.strip().lower() for h in os.environ.get("ALLOWED_HOSTS", "").split(",") if h.strip()}
_NAME = re.compile(r"^[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?$")
_FORWARD_HEADERS = ("content-type", "accept")

# Uptime / TLS checks of each cluster's public endpoints, from outside the cluster like a user.
CHECK_INTERVAL_S = float(os.environ.get("HUB_CHECK_SECONDS", "60"))
CHECK_TIMEOUT_S  = float(os.environ.get("HUB_CHECK_TIMEOUT_SECONDS", "10"))
SLOW_MS          = float(os.environ.get("HUB_SLOW_MS", "3000"))
CERT_WARN_DAYS   = float(os.environ.get("HUB_CERT_WARN_DAYS", "14"))
NOTIFY_WEBHOOK_URL = os.environ.get("HUB_NOTIFY_WEBHOOK_URL", "")   # Slack incoming webhook, or any endpoint taking JSON
HISTORY_S        = 86400
CLOUD_INTERVAL_S = float(os.environ.get("HUB_CLOUD_SECONDS", "300"))    # AWS: Describe calls + one GetMetricData per environment


class Endpoint:
    """One public URL of a cluster: last check, 24 h of up/down samples, and when it went down."""

    def __init__(self, cluster: str, url: str):
        u = urlsplit(url)
        if u.scheme not in ("http", "https") or not u.hostname:
            raise ValueError(f"cluster {cluster}: endpoint {url!r} must be an http(s) URL")
        self.cluster, self.url = cluster, url
        self.last: Optional[dict] = None
        self.samples: deque = deque()          # (time, up). Shortcut: in memory, a hub restart forgets uptime; persist if 24 h history must survive restarts
        self.down_since: Optional[float] = None
        self.level: Optional[str] = None       # ok / warn / bad, for change notifications

    def record(self, result: dict) -> Optional[str]:
        """Store a check result; returns the previous level when the level changed (None on first check or no change)."""
        now = result["checked_at"]
        up = result["status"] != "down"
        self.samples.append((now, up))
        while self.samples and self.samples[0][0] < now - HISTORY_S:
            self.samples.popleft()
        self.down_since = None if up else (self.down_since or now)
        self.last = result
        prev, self.level = self.level, result["level"]
        return prev if prev is not None and prev != self.level else None

    def view(self) -> dict:
        up = [u for _, u in self.samples]
        return {"cluster": self.cluster, "url": self.url, **(self.last or {"status": "pending", "level": None}),
                "uptime_24h": round(100 * sum(up) / len(up), 2) if up else None,
                "samples": len(up), "down_since": self.down_since}


class Cluster:
    """One cluster's Pod Observer: a fixed URL, or a port-forward the hub starts and restarts."""

    def __init__(self, cfg: dict):
        self.name = cfg["name"]
        if not _NAME.match(self.name):
            raise ValueError(f"cluster name {self.name!r}: use lowercase letters, digits and '-'")
        self.url: Optional[str] = cfg.get("url", "").rstrip("/") or None
        self.kubeconfig = os.path.expanduser(cfg["kubeconfig"]) if cfg.get("kubeconfig") else None
        self.context = cfg.get("context")
        self.namespace = cfg.get("namespace", "pod-observer")
        self.service = cfg.get("service", "pod-observer")
        self.endpoints = [Endpoint(self.name, u) for u in cfg.get("endpoints", [])]
        self.addon_levels: Optional[dict[str, str]] = None   # "<section>/<namespace>/<name>" -> ok / warn / bad; None until first poll
        self.addons_error: Optional[str] = None
        if "aws" in cfg:
            raise ValueError(f'cluster {self.name}: "aws" is now "cloud": {{"provider": "aws", ...}}')
        self.cloud_cfg: Optional[dict] = cfg.get("cloud")
        if self.cloud_cfg is not None:
            prov = CLOUD_PROVIDERS.get(self.cloud_cfg.get("provider")) if isinstance(self.cloud_cfg, dict) else None
            if prov is None:
                raise ValueError(f'cluster {self.name}: "cloud" needs a provider, one of {sorted(CLOUD_PROVIDERS)}')
            missing = [k for k in prov.REQUIRED if not self.cloud_cfg.get(k)]
            if missing:
                raise ValueError(f'cluster {self.name}: "cloud" ({self.cloud_cfg["provider"]}) needs {", ".join(missing)}')
        self.cloud: Optional[dict] = None
        self.cloud_levels: Optional[dict[str, str]] = None    # "<section>/<kind>/<id or name>" -> ok / warn / bad
        self._cloud_client = None
        if not self.url and not self.kubeconfig and not self.context:
            raise ValueError(f"cluster {self.name}: give url, kubeconfig or context")
        self._proc: Optional[asyncio.subprocess.Process] = None
        self._forward_url = ""
        self._lock = asyncio.Lock()
        self.last_error: Optional[str] = None

    def kubectl_args(self) -> list[str]:
        args = ["kubectl"]
        if self.kubeconfig:
            args += ["--kubeconfig", self.kubeconfig]
        if self.context:
            args += ["--context", self.context]
        return args + ["-n", self.namespace, "port-forward", f"svc/{self.service}", ":80", "--address", "127.0.0.1"]

    async def base(self, failed: Optional[str] = None) -> str:
        """failed: the base URL that just didn't work. Rebuilt once, however many requests report it."""
        if self.url:
            return self.url
        async with self._lock:
            if not self.url_alive() or failed == self._forward_url:
                await self._start_forward()
            return self._forward_url

    async def request(self, method: str, path: str, **kw) -> httpx.Response:
        """
        One call to this cluster's Pod Observer. A dead port-forward (laptop slept, pod restarted)
        is rebuilt and the call retried once, but a write only if it never got through: a fix
        mustn't be applied twice.
        """
        base = await self.base()
        try:
            return await _client.request(method, f"{base}{path}", **kw)
        except (httpx.NetworkError, httpx.RemoteProtocolError) as e:
            if self.url:
                raise
            if method not in ("GET", "HEAD") and not isinstance(e, httpx.ConnectError):
                raise
            base = await self.base(failed=base)
            return await _client.request(method, f"{base}{path}", **kw)

    def url_alive(self) -> bool:
        return self._proc is not None and self._proc.returncode is None

    async def _start_forward(self) -> None:
        await self.stop()
        try:
            self._proc = await asyncio.create_subprocess_exec(
                *self.kubectl_args(), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        except OSError as e:
            self.last_error = f"can't run kubectl: {e}"
            raise ConnectionError(self.last_error)
        try:
            # kubectl prints "Forwarding from 127.0.0.1:54321 -> 8080" once the local port is open.
            line = await asyncio.wait_for(self._proc.stdout.readline(), timeout=30)
        except asyncio.TimeoutError:
            line = b""
        m = re.search(rb"127\.0\.0\.1:(\d+)", line)
        if not m:
            err = (await self._read_stderr()) or line.decode(errors="replace").strip() or "no output"
            await self.stop()
            self.last_error = f"port-forward failed: {err}"
            raise ConnectionError(self.last_error)
        self._forward_url = f"http://127.0.0.1:{int(m.group(1))}"
        # Drain kubectl's output so a full pipe never blocks the forward.
        asyncio.create_task(self._drain(self._proc))
        logger.info("hub: %s -> %s via port-forward", self.name, self._forward_url)

    async def _read_stderr(self) -> str:
        try:
            return (await asyncio.wait_for(self._proc.stderr.read(2000), timeout=2)).decode(errors="replace").strip()
        except Exception:
            return ""

    @staticmethod
    async def _drain(proc: asyncio.subprocess.Process) -> None:
        async def pump(stream):
            while stream and await stream.readline():
                pass
        await asyncio.gather(pump(proc.stdout), pump(proc.stderr), return_exceptions=True)

    async def stop(self) -> None:
        if self._proc and self._proc.returncode is None:
            self._proc.terminate()
            try:
                await asyncio.wait_for(self._proc.wait(), timeout=5)
            except asyncio.TimeoutError:
                self._proc.kill()
        self._proc = None


def load_clusters(raw: list) -> dict[str, Cluster]:
    clusters = [Cluster(c) for c in raw]
    names = [c.name for c in clusters]
    if len(set(names)) != len(names):
        raise ValueError(f"duplicate cluster names in hub config: {names}")
    if not clusters:
        raise ValueError("hub config lists no clusters")
    return {c.name: c for c in clusters}


CLUSTERS: dict[str, Cluster] = {}
_client: Optional[httpx.AsyncClient] = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _client, _check_client
    path = os.environ.get("HUB_CONFIG", "hub-clusters.json")
    if not CLUSTERS:     # tests fill CLUSTERS themselves
        CLUSTERS.update(load_clusters(json.loads(Path(path).read_text())))
    _client = httpx.AsyncClient(timeout=PROXY_TIMEOUT_S)
    _check_client = httpx.AsyncClient(follow_redirects=False, headers={"User-Agent": "pod-observer-hub-uptime"})
    # Two loops: a cluster that hangs on its add-ons mustn't hold up the uptime checks.
    loops = [asyncio.create_task(_check_loop(f)) for f in (check_all_endpoints, check_all_addons)] if CHECK_INTERVAL_S > 0 else []
    cloud_loop = asyncio.create_task(_cloud_loop()) if CLOUD_INTERVAL_S > 0 and any(c.cloud_cfg for c in CLUSTERS.values()) else None
    logger.info("hub: clusters %s", ", ".join(CLUSTERS))
    yield
    for task in (*loops, cloud_loop):
        if task:
            task.cancel()
    await _client.aclose()
    await _check_client.aclose()
    await asyncio.gather(*(c.stop() for c in CLUSTERS.values()))


app = FastAPI(title="Pod Observer hub", lifespan=lifespan)


# The agents never see the browser's Origin, so this check is the only one for requests that come through the hub.
# The dashboard page and its lists shrink ~5-10x, which is what a port-forward or VPN feels.
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=5)
web_guard.install(app, ALLOWED_HOSTS, open_paths={"/health"}, setting="ALLOWED_HOSTS")


@app.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    return HTMLResponse((STATIC_DIR / "dashboard.html").read_text())


@app.get("/health")
async def health():
    return {"status": "ok", "hub": True}


async def _status(c: Cluster) -> dict:
    out = {"name": c.name, "ok": False, "error": None, "watcher": None, "mode": None, "needs_attention": None,
           "endpoints": len(c.endpoints), "endpoints_down": sum(1 for ep in c.endpoints if ep.level == "bad"),
           "addons_bad": sum(1 for v in (c.addon_levels or {}).values() if v == "bad"),
           "cloud_bad": sum(1 for k, v in (c.cloud_levels or {}).items() if v == "bad" and not k.startswith("backups/")),
           "backups_bad": sum(1 for k, v in (c.cloud_levels or {}).items() if v == "bad" and k.startswith("backups/")),
           "cloud": (c.cloud_cfg or {}).get("provider")}
    try:
        r = await c.request("GET", "/watch/status", timeout=10)
        r.raise_for_status()
        s = r.json()
        out.update(ok=True, watcher="stalled" if s.get("problem") else "running" if s.get("running") else "stopped",
                   mode=s.get("remediation_mode"))
        r = await c.request("GET", "/watch/needs-attention", timeout=10)
        if r.is_success:
            out["needs_attention"] = r.json().get("count")
    except Exception as e:      # one unreachable cluster mustn't hide the others
        out["error"] = c.last_error if isinstance(e, ConnectionError) else f"{type(e).__name__}: {e}"
    return out


# ---------------------------------------------------------------------------
# Uptime and TLS checks
# ---------------------------------------------------------------------------

_check_client: Optional[httpx.AsyncClient] = None


async def _tls_cert(host: str, port: int) -> dict:
    """Days until the served certificate expires, after normal verification (chain + hostname)."""
    ctx = ssl.create_default_context(cafile=certifi.where())     # same CA bundle as the HTTP check (httpx)
    try:
        _, w = await asyncio.wait_for(asyncio.open_connection(host, port, ssl=ctx, server_hostname=host), CHECK_TIMEOUT_S)
    except ssl.SSLCertVerificationError as e:
        return {"tls_error": e.verify_message or str(e)}
    except (OSError, asyncio.TimeoutError) as e:
        return {"tls_error": f"{type(e).__name__}: {e}"}
    try:
        expires = ssl.cert_time_to_seconds(w.get_extra_info("peercert")["notAfter"])
        return {"tls_expires": expires, "tls_days_left": round((expires - time.time()) / 86400, 1)}
    finally:
        w.close()


def _judge(r: dict) -> dict:
    """status: up / slow / down; level: ok / warn / bad (worst of HTTP and certificate)."""
    if r.get("error") or r["code"] >= 400:
        r["status"] = "down"
    elif r["latency_ms"] > SLOW_MS:
        r["status"] = "slow"
    else:
        r["status"] = "up"
    days = r.get("tls_days_left")
    cert = None if not r.get("https") else "bad" if r.get("tls_error") or (days is not None and days <= 0) \
        else "warn" if days is not None and days < CERT_WARN_DAYS else "ok"
    http = {"up": "ok", "slow": "warn", "down": "bad"}[r["status"]]
    r["level"] = max(http, cert or "ok", key=["ok", "warn", "bad"].index)
    return r


async def check_endpoint(ep: Endpoint) -> dict:
    u = urlsplit(ep.url)
    https = u.scheme == "https"
    started = time.monotonic()
    r: dict = {"checked_at": time.time(), "https": https, "code": None, "error": None}

    async def http():
        try:
            # No redirect following: a 301 to the login page still means the site answers.
            resp = await _check_client.get(ep.url, timeout=CHECK_TIMEOUT_S)
            r["code"] = resp.status_code
        except httpx.HTTPError as e:
            r["error"] = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
        r["latency_ms"] = round((time.monotonic() - started) * 1000)

    async def tls():
        r.update(await _tls_cert(u.hostname, u.port or 443))

    await asyncio.gather(http(), *([tls()] if https else []))
    return _judge(r)


def _alert_text(ep: Endpoint, prev: str) -> str:
    r = ep.last
    icon = {"ok": "✅", "warn": "⚠️", "bad": "🚨"}[r["level"]]
    what = []
    if r["status"] != "up":
        what.append((r["error"] or f"HTTP {r['code']}") if r["status"] == "down" else f"slow: {r['latency_ms']} ms")
    if r.get("tls_error"):
        what.append(f"certificate: {r['tls_error']}")
    elif r.get("tls_days_left") is not None and r["tls_days_left"] < CERT_WARN_DAYS:
        what.append(f"certificate expires in {r['tls_days_left']:.0f} days")
    detail = "; ".join(what) or f"back to normal (was {prev})"
    return f"{icon} [{ep.cluster}] {ep.url} - {detail}"


def _post(payload: dict) -> None:
    req = urllib.request.Request(NOTIFY_WEBHOOK_URL, data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5):
        pass


async def _send(text: str, event: dict) -> None:
    logger.warning("hub alert: %s", text)
    if not NOTIFY_WEBHOOK_URL:
        return
    payload = {"text": text} if "hooks.slack.com" in NOTIFY_WEBHOOK_URL else {"text": text, "event": event}
    try:
        await asyncio.to_thread(_post, payload)
    except Exception:
        logger.exception("hub: webhook failed")


async def _notify(ep: Endpoint, prev: str) -> None:
    await _send(_alert_text(ep, prev), {"type": "uptime", **ep.view(), "previous_level": prev})


_ADDON_KIND = {"certificates": "Certificate", "issuers": None, "external_secrets": "ExternalSecret",
               "secret_stores": None, "ingresses": "Ingress", "ingress_controllers": None}


async def check_addons(c: Cluster) -> None:
    """Poll a cluster's /cluster/addons; alert on every item whose health changed since the last poll."""
    try:
        r = await c.request("GET", "/cluster/addons", timeout=60)
        r.raise_for_status()
        report = r.json()
        c.addons_error = None
    except Exception as e:        # unreachable cluster: shown in the picker, not an add-on alert
        c.addons_error = f"{type(e).__name__}: {e}"
        return
    items, unread = {}, set()
    for section, kind in _ADDON_KIND.items():
        if (report.get(section) or {}).get("error"):
            unread.add(section)
            continue
        for i in (report.get(section) or {}).get("items", []):
            items[f"{section}/{i.get('namespace') or ''}/{i['name']}"] = (kind or i.get("kind") or section, i)
    c.addon_levels = await _alert_changes(c.name, "addon", c.addon_levels, items, unread)


async def _alert_changes(cluster: str, typ: str, old: Optional[dict], items: dict[str, tuple[str, dict]],
                         unread: set = frozenset()) -> dict:
    """
    items: key -> (kind, item with health / problems). Alerts on every item whose health changed
    since `old` (key -> level); returns the new levels. The first poll (old None) is the baseline,
    and a new object that is healthy is not news. Sections in `unread` couldn't be read this time:
    their old levels stand, or the next good read would alert on everything in them again.
    """
    levels = {k: i["health"] for k, (_, i) in items.items()}
    for key, level in levels.items():
        prev = (old or {}).get(key)
        if old is None or prev == level or (prev is None and level == "ok"):
            continue
        kind, i = items[key]
        icon = {"ok": "✅", "warn": "⚠️", "bad": "🚨"}[level]
        where = f"{i['namespace']}/{i['name']}" if i.get("namespace") else f"{i['name']} ({i['id']})" if i.get("id") else i["name"]
        detail = "; ".join(i.get("problems") or []) or f"healthy again (was {prev})"
        await _send(f"{icon} [{cluster}] {kind} {where} - {detail}",
                    {"type": typ, "cluster": cluster, **i, "kind": kind, "previous_level": prev})
    return {**{k: v for k, v in (old or {}).items() if k.split("/", 1)[0] in unread}, **levels}


# ---------------------------------------------------------------------------
# Cloud (read-only), every HUB_CLOUD_SECONDS, for clusters with a "cloud" block
# ---------------------------------------------------------------------------

async def check_cloud(c: Cluster) -> None:
    if not c.cloud_cfg:
        return
    prov = CLOUD_PROVIDERS[c.cloud_cfg["provider"]]
    try:
        if c._cloud_client is None:
            c._cloud_client = prov.clients(c.cloud_cfg)
        report = await asyncio.to_thread(prov.check_env, c.cloud_cfg, c._cloud_client)
    except ImportError:
        c.cloud = {"error": prov.INSTALL_HINT}
        return
    except Exception as e:          # bad profile / no credentials: shown on the tab, not alerted on every round
        c.cloud = {"error": f"{type(e).__name__}: {e}"[:300]}
        return
    c.cloud = report
    # By id where there is one: the nodes of an autoscaling group all share one Name tag.
    items = {f"{s}/{i['kind']}/{i.get('id') or i['name']}": (i["kind"], i) for s, sec in report["sections"].items() for i in sec["items"]}
    c.cloud_levels = await _alert_changes(c.name, "cloud", c.cloud_levels, items,
                                           {s for s, sec in report["sections"].items() if sec.get("error")})


async def _cloud_loop() -> None:
    while True:
        for res in await asyncio.gather(*(check_cloud(c) for c in CLUSTERS.values()), return_exceptions=True):
            if isinstance(res, Exception):
                logger.error("hub: cloud check crashed", exc_info=res)
        await asyncio.sleep(CLOUD_INTERVAL_S)


@app.get("/hub/cloud")
async def cloud_status(cluster: str):
    c = CLUSTERS.get(cluster)
    if not c:
        raise HTTPException(404, f"unknown cluster {cluster!r}")
    if not c.cloud_cfg:
        return {"configured": False}
    return {"configured": True, "provider": c.cloud_cfg["provider"], "where": CLOUD_PROVIDERS[c.cloud_cfg["provider"]].where(c.cloud_cfg),
            "interval_s": CLOUD_INTERVAL_S, **(c.cloud or {"pending": True})}


async def check_all_addons() -> None:
    await asyncio.gather(*(check_addons(c) for c in CLUSTERS.values()), return_exceptions=True)


async def check_all_endpoints() -> None:
    eps = [ep for c in CLUSTERS.values() for ep in c.endpoints]
    results = await asyncio.gather(*(check_endpoint(ep) for ep in eps), return_exceptions=True)
    for ep, res in zip(eps, results):
        if isinstance(res, Exception):      # a bug in one check mustn't stop the others
            logger.exception("hub uptime: check of %s crashed", ep.url, exc_info=res)
            continue
        prev = ep.record(res)
        if prev:
            await _notify(ep, prev)


async def _check_loop(check) -> None:
    while True:
        try:
            await check()
        except Exception:
            logger.exception("hub: %s failed", check.__name__)
        await asyncio.sleep(CHECK_INTERVAL_S)


@app.get("/hub/uptime")
async def uptime():
    """Every cluster's endpoints: HTTP status, response time, certificate, 24 h uptime."""
    return {"interval_s": CHECK_INTERVAL_S, "slow_ms": SLOW_MS, "cert_warn_days": CERT_WARN_DAYS,
            "notifications": bool(NOTIFY_WEBHOOK_URL),
            "endpoints": [ep.view() for c in CLUSTERS.values() for ep in c.endpoints]}


async def _cluster_images(c: Cluster) -> tuple[str, Optional[dict], Optional[str]]:
    try:
        r = await c.request("GET", "/cluster/images", timeout=60)
        r.raise_for_status()
        return c.name, r.json(), None
    except httpx.HTTPStatusError as e:
        return c.name, None, ("this cluster's Pod Observer is older than the hub (no /cluster/images): upgrade it"
                              if e.response.status_code == 404 else f"HTTP {e.response.status_code} from /cluster/images")
    except Exception as e:
        return c.name, None, c.last_error if isinstance(e, ConnectionError) else f"{type(e).__name__}: {e}"


@app.get("/hub/images")
async def images_across_clusters():
    """
    The same workload in every cluster, matched by kind / name / container (namespaces differ
    per environment): which image and which build (digest) each cluster runs. A cell lists every
    namespace of that cluster that has the workload.
    """
    results = await asyncio.gather(*(_cluster_images(c) for c in CLUSTERS.values()))
    rows: dict[tuple, dict] = {}
    for name, report, _ in results:
        for w in (report or {}).get("items", []):
            for ctr in w["containers"]:
                row = rows.setdefault((w["kind"], w["name"], ctr["name"]),
                                      {"kind": w["kind"], "name": w["name"], "container": ctr["name"], "cells": {}})
                row["cells"].setdefault(name, []).append(
                    {"namespace": w["namespace"], "image": ctr["image"], "tag": ctr["tag"], "ref": ctr["ref"],
                     "running": [b["digest"] for b in ctr["running"]]})
    for row in rows.values():
        builds = {tuple(sorted(r["running"])) for cell in row["cells"].values() for r in cell if r["running"]}
        # Same name in two namespaces of one cluster: they may be different apps, so a difference proves nothing.
        unclear = len(builds) > 1 and any(len(cell) > 1 for cell in row["cells"].values())
        row["same_build"] = None if len(row["cells"]) < 2 or not builds or unclear else len(builds) == 1
    return {"clusters": [n for n, _, _ in results], "errors": {n: e for n, _, e in results if e},
            "rows": sorted(rows.values(), key=lambda r: (r["name"], r["container"]))}


@app.get("/hub/clusters")
async def clusters():
    """Every cluster's reachability and headline status, for the dashboard's cluster picker."""
    return {"clusters": await asyncio.gather(*(_status(c) for c in CLUSTERS.values()))}


@app.api_route("/c/{name}/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
async def proxy(name: str, path: str, request: Request) -> Response:
    c = CLUSTERS.get(name)
    if not c:
        raise HTTPException(404, f"unknown cluster {name!r}")
    body = await request.body()
    headers = {k: v for k in _FORWARD_HEADERS if (v := request.headers.get(k))}
    try:
        r = await c.request(request.method, f"/{path}", params=request.query_params, content=body, headers=headers)
    except ConnectionError as e:
        raise HTTPException(502, f"{name}: {e}")
    except httpx.TimeoutException:
        raise HTTPException(504, f"{name}: Pod Observer didn't answer in time")
    except httpx.TransportError as e:
        maybe = "" if request.method in ("GET", "HEAD") or isinstance(e, httpx.ConnectError) else \
            ". The connection dropped mid-request, so it may have been applied: check Activity before retrying"
        raise HTTPException(502, f"{name}: Pod Observer unreachable ({e or type(e).__name__}){maybe}")
    return Response(r.content, status_code=r.status_code, media_type=r.headers.get("content-type"))
