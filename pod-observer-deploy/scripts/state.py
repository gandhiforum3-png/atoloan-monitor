"""
state.py. Persist in-process state in a ConfigMap so a restart doesn't reset
remediation budgets, incident history, the action log, or incident/notification
dedupe.

Each module registers the state it owns:

    state.register("budget", dump=lambda: list(_auto_actions), load=_load_budget)

On startup load_all() restores every section; run() then saves every
FLUSH_INTERVAL_S, but only when the combined JSON actually changed. Writes use
`kubectl apply --server-side`, which creates or updates the ConfigMap without
the client-side "last-applied" copy that would double its size.

Assumes a single writer. The chart runs one replica with the Recreate
strategy. Disabled (in-memory only) when POD_NAMESPACE isn't set, e.g. local dev.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import deque
from typing import Any, Callable, Optional

from pod_observer import _kubectl_json

logger = logging.getLogger("pod-observer.state")

NAMESPACE        = os.environ.get("POD_NAMESPACE", "")            # set via the downward API in the chart
CONFIGMAP        = os.environ.get("STATE_CONFIGMAP", "pod-observer-state")
FLUSH_INTERVAL_S = float(os.environ.get("STATE_FLUSH_SECONDS", "5"))
# ConfigMaps are capped at 1 MiB. ponytail: sections are already bounded (200-entry
# history/log); switch to a PVC-backed store if state ever needs to grow past this.
MAX_BYTES = 900_000

_sections: dict[str, tuple[Callable[[], Any], Callable[[Any], None], Optional[Callable[[], bool]]]] = {}
_last_saved: str = ""
_status: dict = {"last_saved_at": None, "last_error": None}
_load_failed = False        # the saved state exists but couldn't be read: saving now would wipe it
LOAD_RETRY_S = 3.0


def register(name: str, dump: Callable[[], Any], load: Callable[[Any], None],
             trim: Optional[Callable[[], bool]] = None) -> None:
    """
    dump() -> JSON-serialisable snapshot; load(snapshot) restores it on startup.
    trim() drops the oldest part of a section when the ConfigMap would overflow
    (returns False when there's nothing left to drop). Sections without one:
    budgets, dedupe, pause. Are never trimmed.
    """
    _sections[name] = (dump, load, trim)


def trim_oldest(d: deque) -> Callable[[], bool]:
    """trim() for a newest-first deque: drop its oldest quarter."""
    def trim() -> bool:
        for _ in range(max(1, len(d) // 4)):
            if d:
                d.pop()
        return bool(d)
    return trim


def status() -> dict:
    return {"persisted": bool(NAMESPACE), "configmap": f"{NAMESPACE}/{CONFIGMAP}" if NAMESPACE else None, **_status}


def _snapshot() -> dict[str, str]:
    return {name: json.dumps(dump(), default=str, sort_keys=True) for name, (dump, _, _) in _sections.items()}


async def load_all() -> None:
    """Restore every registered section from the ConfigMap. Missing ConfigMap = first start."""
    global _last_saved, _load_failed
    if not NAMESPACE:
        return
    for attempt in range(5):        # the API server may still be coming back (node reboot, upgrade)
        rc, cm, err = await _kubectl_json("get", "configmap", CONFIGMAP, "-n", NAMESPACE)
        if rc == 0 or "NotFound" in err:
            break
        logger.error("state: could not load %s/%s: %s", NAMESPACE, CONFIGMAP, err)
        await asyncio.sleep(LOAD_RETRY_S if attempt < 4 else 0)
    _load_failed = rc != 0 and "NotFound" not in err
    if rc != 0:
        if _load_failed:
            _status["last_error"] = f"load failed: {err}. Not saving, so the stored state isn't overwritten; restart to retry"
        return
    data = cm.get("data") or {}
    for name, (_, load, _) in _sections.items():
        if name in data:
            try:
                load(json.loads(data[name]))
            except Exception:
                logger.exception("state: section %r is unreadable. Starting it empty", name)
    _last_saved = json.dumps(data, sort_keys=True)
    logger.info("state: restored %s from %s/%s", ", ".join(sorted(data)), NAMESPACE, CONFIGMAP)


async def _apply(data: dict[str, str]) -> tuple[int, str]:
    manifest = json.dumps({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": CONFIGMAP, "namespace": NAMESPACE,
                     "labels": {"app.kubernetes.io/name": "pod-observer", "app.kubernetes.io/component": "state"}},
        "data": data,
    })
    proc = await asyncio.create_subprocess_exec(
        "kubectl", "apply", "--server-side", "--force-conflicts", "--field-manager=pod-observer", "-f", "-",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, err = await asyncio.wait_for(proc.communicate(manifest.encode()), 60)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return 124, "kubectl apply timed out after 60s"
    return proc.returncode, err.decode().strip()


async def flush() -> None:
    """Save now if anything changed since the last save."""
    global _last_saved
    if not NAMESPACE or _load_failed:
        return
    data = _snapshot()
    encoded = json.dumps(data, sort_keys=True)
    # Too big for a ConfigMap: drop the oldest history from the biggest trimmable
    # section until it fits, rather than stop saving (and lose budgets on restart).
    exhausted: set[str] = set()         # trim() had nothing left to drop
    while len(encoded) > MAX_BYTES:
        trimmable = [n for n, (_, _, trim) in _sections.items() if trim and n not in exhausted]
        if not trimmable:
            _status["last_error"] = f"state is {len(encoded)} bytes, over the {MAX_BYTES}-byte ConfigMap budget. Not saved"
            logger.error("state: %s", _status["last_error"])
            return
        name = max(trimmable, key=lambda n: len(data[n]))
        dump, _, trim = _sections[name]
        if not trim():
            exhausted.add(name)
        data[name] = json.dumps(dump(), default=str, sort_keys=True)
        encoded = json.dumps(data, sort_keys=True)
        logger.warning("state: trimmed the oldest %s entries to stay under the ConfigMap size limit", name)
    if encoded == _last_saved:
        return
    rc, err = await _apply(data)
    if rc != 0:
        _status["last_error"] = f"save failed: {err}"
        logger.error("state: could not save %s/%s: %s", NAMESPACE, CONFIGMAP, err)
        return
    _last_saved = encoded
    _status.update(last_saved_at=time.time(), last_error=None)


async def run() -> None:
    """Background saver. Cancel it on shutdown, then call flush() once more."""
    while True:
        await asyncio.sleep(FLUSH_INTERVAL_S)
        try:
            await flush()
        except Exception:
            logger.exception("state: flush crashed")
