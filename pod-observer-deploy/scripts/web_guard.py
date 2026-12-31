"""
web_guard.py. Browser protection shared by Pod Observer (api.py) and the hub (hub.py).

  - Host allowlist stops DNS rebinding (evil.example resolving to 127.0.0.1).
  - A cross-site Origin on a write stops CSRF (FastAPI parses a body with no
    Content-Type as JSON, so a no-cors fetch would otherwise reach /fix).
"""

from __future__ import annotations

from typing import Optional
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

# Sent on every response: the dashboard has "Fix it" buttons, so no other site may frame it (clickjacking).
SECURITY_HEADERS = {
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": "frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}


def _hostname(value: str) -> Optional[str]:
    try:
        return urlsplit(value if "//" in value else f"//{value}").hostname
    except ValueError:
        return None


def install(app: FastAPI, allowed_hosts: set[str], open_paths: set[str], setting: str) -> None:
    """open_paths skip the check: the kubelet and Prometheus send the pod IP as Host. setting: named in the 403."""
    @app.middleware("http")
    async def _same_origin_only(request: Request, call_next):
        # Not request.url.path: that is rebuilt from the Host header, so "evil/health?" would pass as /health (CVE-2026-48710).
        if request.scope["path"] not in open_paths:
            if _hostname(request.headers.get("host", "")) not in allowed_hosts:
                return JSONResponse({"detail": f"Host not allowed (set {setting})."}, status_code=403)
            origin = request.headers.get("origin")
            if request.method not in ("GET", "HEAD", "OPTIONS") and origin is not None and _hostname(origin) not in allowed_hosts:
                return JSONResponse({"detail": "Cross-origin request refused."}, status_code=403)
        response = await call_next(request)
        response.headers.update(SECURITY_HEADERS)
        return response
