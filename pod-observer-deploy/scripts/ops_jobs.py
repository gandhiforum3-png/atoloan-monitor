"""
Ops jobs: one-off maintenance commands (migrations, admin resets…) run as Kubernetes Jobs
from the dashboard, instead of `kubectl exec` into a live pod.

Templates come only from the Helm values (OPS_JOBS, JSON). The dashboard can pick a
template and fill its declared parameters, never supply a command or an image:

  {"name": "reset-admin-2fa", "description": "Clear an admin's two-factor",
   "namespace": "myapp-prod",
   "from": {"kind": "Deployment", "name": "myapp-api"}, "container": "api",
   "command": ["python", "-m", "scripts.create_admin_user"],
   "args": ["--reset-2fa", "--email", "$(EMAIL)"],
   "params": [{"name": "EMAIL", "description": "admin's email", "pattern": "[^@\\\\s]+@[^@\\\\s]+"}],
   "timeoutSeconds": 600}

A run copies the source workload's pod template. Image, env and envFrom (so the app's
Secrets), volumes, service account. Keeps only `container` (a container or init container
of the source), swaps in the template's command / args, and adds each parameter as an env
var. Args refer to them as $(NAME): Kubernetes substitutes them, no shell is involved, and
each value must fully match its pattern. The Job's pods get their own labels, never the
app's, so no Service sends them traffic. Finished Jobs are kept 7 days, then deleted by
Kubernetes (ttlSecondsAfterFinished).
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import re
import time
from datetime import datetime, timezone
from typing import Optional

from pod_observer import NAME_PATTERN, _kubectl, _kubectl_json

LABEL = "pod-observer.io/ops-job"
KEEP_FINISHED_S = 7 * 86400
_DNS = re.compile(r"^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$")
_ENV = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_KINDS = {"Deployment": "deployment", "StatefulSet": "statefulset", "DaemonSet": "daemonset"}
MAX_PARAM_LEN = 256
MAX_REASON_LEN = 500


class OpsError(ValueError):
    pass


def load_templates(raw: Optional[str]) -> dict[str, dict]:
    """Parse and validate OPS_JOBS. A bad template is a startup error, not a runtime surprise."""
    out: dict[str, dict] = {}
    for t in json.loads(raw) if raw and raw.strip() else []:
        name = t.get("name", "")
        where = f"ops job {name!r}"
        if not _DNS.match(name):
            raise OpsError(f"{where}: name must be lowercase letters, digits and '-', at most 40 characters")
        if name in out:
            raise OpsError(f"{where}: defined twice")
        if not re.match(rf"^(?:{NAME_PATTERN})$", t.get("namespace", "")):
            raise OpsError(f"{where}: namespace missing or invalid")
        src = t.get("from") or {}
        if src.get("kind") not in _KINDS or not re.match(rf"^(?:{NAME_PATTERN})$", src.get("name", "")):
            raise OpsError(f"{where}: from needs kind (Deployment / StatefulSet / DaemonSet) and name")
        if not t.get("container") or not isinstance(t.get("command"), list) or not t["command"]:
            raise OpsError(f"{where}: container and command (a list) are required")
        if not all(isinstance(a, str) for a in t["command"] + t.get("args", [])):
            raise OpsError(f"{where}: command and args must be lists of strings")
        params = t.get("params") or []
        for p in params:
            if not _ENV.match(p.get("name", "")):
                raise OpsError(f"{where}: param name {p.get('name')!r} must look like an env var (EMAIL, DRY_RUN)")
            try:
                re.compile(p.get("pattern") or "")
            except re.error as e:
                raise OpsError(f"{where}: param {p['name']} pattern: {e}")
            if not p.get("pattern"):
                raise OpsError(f"{where}: param {p['name']} needs a pattern (what values are allowed)")
        out[name] = {**t, "params": params, "timeoutSeconds": int(t.get("timeoutSeconds", 1800))}
    return out


TEMPLATES: dict[str, dict] = load_templates(os.environ.get("OPS_JOBS"))


def public(t: dict) -> dict:
    """What the dashboard shows: everything needed to know exactly what will run."""
    return {k: t.get(k) for k in ("name", "description", "namespace", "from", "container", "command", "args", "params", "timeoutSeconds")}


def check_params(t: dict, params: dict[str, str]) -> dict[str, str]:
    declared = {p["name"]: p for p in t["params"]}
    extra = set(params) - set(declared)
    if extra:
        raise OpsError(f"unknown parameter(s): {', '.join(sorted(extra))}")
    out = {}
    for name, p in declared.items():
        v = params.get(name)
        if v is None or v == "":
            if p.get("default") is None:
                raise OpsError(f"{name} is required")
            v = str(p["default"])
        if len(v) > MAX_PARAM_LEN or "\n" in v or not re.fullmatch(p["pattern"], v):
            raise OpsError(f"{name}: {v!r} isn't allowed (must match {p['pattern']})")
        out[name] = v
    return out


def build_job(t: dict, source: dict, params: dict[str, str], reason: str, now: Optional[float] = None) -> dict:
    """The Job manifest for one run. Pure: everything it needs is passed in."""
    now = now or time.time()
    pod = copy.deepcopy(((source.get("spec") or {}).get("template") or {}).get("spec") or {})
    every = (pod.get("containers") or []) + (pod.get("initContainers") or [])
    ctr = next((c for c in every if c.get("name") == t["container"]), None)
    if ctr is None:
        raise OpsError(f"{t['from']['kind']}/{t['from']['name']} has no container {t['container']!r} "
                       f"(it has: {', '.join(c.get('name', '?') for c in every)})")
    for k in ("livenessProbe", "readinessProbe", "startupProbe", "lifecycle", "ports", "restartPolicy"):
        ctr.pop(k, None)
    ctr["command"], ctr["args"] = list(t["command"]), list(t.get("args", []))
    env = [e for e in ctr.get("env") or [] if e.get("name") not in params]
    ctr["env"] = env + [{"name": k, "value": v} for k, v in params.items()]
    ctr["name"] = "job"
    pod["containers"] = [ctr]
    pod.pop("initContainers", None)      # the app's init steps (migrations!) must not run again for every job
    pod.pop("nodeName", None)
    pod["restartPolicy"] = "Never"

    stamp = datetime.fromtimestamp(now, timezone.utc).strftime("%Y%m%d-%H%M%S")
    name = f"ops-{t['name']}-{stamp}"[:63].rstrip("-")
    labels = {"app.kubernetes.io/managed-by": "pod-observer", LABEL: t["name"]}
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": t["namespace"], "labels": labels,
                     "annotations": {"pod-observer.io/reason": reason,
                                     "pod-observer.io/params": json.dumps(params, sort_keys=True),
                                     "pod-observer.io/source": f"{t['from']['kind']}/{t['from']['name']}"}},
        "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": KEEP_FINISHED_S,
                 "activeDeadlineSeconds": t["timeoutSeconds"],
                 # Pod labels are ours only: copying the app's labels would put the job behind the app's Service.
                 "template": {"metadata": {"labels": labels}, "spec": pod}},
    }


async def _create(manifest: dict, dry_run: bool) -> tuple[int, str]:
    args = ["kubectl", "create", "-f", "-", "-o", "name"] + (["--dry-run=server"] if dry_run else [])
    proc = await asyncio.create_subprocess_exec(*args, stdin=asyncio.subprocess.PIPE,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        out, err = await asyncio.wait_for(proc.communicate(json.dumps(manifest).encode()), 60)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return 124, "kubectl create timed out after 60s"
    return proc.returncode, (out if proc.returncode == 0 else err).decode().strip()


async def run(name: str, params: dict[str, str], reason: str, dry_run: bool) -> dict:
    t = TEMPLATES.get(name)
    if not t:
        raise OpsError(f"no ops job {name!r}")
    reason = (reason or "").strip()
    if not reason:
        raise OpsError("say why you're running it (recorded with the run)")
    if len(reason) > MAX_REASON_LEN:
        raise OpsError(f"reason is longer than {MAX_REASON_LEN} characters")
    params = check_params(t, params)
    rc, src, err = await _kubectl_json("get", _KINDS[t["from"]["kind"]], t["from"]["name"], "-n", t["namespace"])
    if rc != 0:
        raise OpsError(f"can't read {t['from']['kind']}/{t['from']['name']} in {t['namespace']}: {err.strip()[:300]}")
    job = build_job(t, src, params, reason)
    rc, msg = await _create(job, dry_run=True)        # server-side dry run first: RBAC, quotas, admission webhooks
    if rc != 0 or dry_run:
        return {"ok": rc == 0, "dry_run": True, "job": job["metadata"]["name"], "namespace": t["namespace"],
                "message": msg if rc else "Dry run OK: the cluster accepted this Job.", "manifest": job}
    rc, msg = await _create(job, dry_run=False)
    return {"ok": rc == 0, "dry_run": False, "job": job["metadata"]["name"], "namespace": t["namespace"],
            "message": f"Started {msg}" if rc == 0 else msg}


def _run_view(j: dict) -> dict:
    meta, st = j["metadata"], j.get("status") or {}
    conds = {c["type"]: c for c in st.get("conditions") or [] if c.get("status") == "True"}
    state = ("succeeded" if "Complete" in conds or st.get("succeeded") else
             "failed" if "Failed" in conds or st.get("failed") else "running")
    ann = meta.get("annotations") or {}

    def ts(s):
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None
    return {"job": meta["name"], "namespace": meta["namespace"], "template": (meta.get("labels") or {}).get(LABEL),
            "state": state, "reason": ann.get("pod-observer.io/reason"),
            "params": json.loads(ann.get("pod-observer.io/params") or "{}"), "source": ann.get("pod-observer.io/source"),
            "started": ts(st.get("startTime") or meta.get("creationTimestamp")), "finished": ts(st.get("completionTime")),
            "failure": (conds.get("Failed") or {}).get("message")}


async def runs() -> dict:
    namespaces = sorted({t["namespace"] for t in TEMPLATES.values()})
    results = await asyncio.gather(*(_kubectl_json("get", "jobs", "-n", ns, "-l", LABEL) for ns in namespaces))
    items, errors = [], []
    for ns, (rc, obj, err) in zip(namespaces, results):
        if rc != 0:
            errors.append(f"{ns}: {err.strip()[:200]}")
            continue
        items += [_run_view(j) for j in obj.get("items", [])]
    items.sort(key=lambda r: -(r["started"] or 0))
    return {"items": items, "error": "; ".join(errors) or None}


async def logs(namespace: str, job: str) -> str:
    """Logs of one of OUR jobs (label checked, so this can't read any Job in the cluster)."""
    if namespace not in {t["namespace"] for t in TEMPLATES.values()}:
        raise OpsError("not an ops job namespace")
    rc, obj, err = await _kubectl_json("get", "job", job, "-n", namespace)
    if rc != 0 or LABEL not in (obj.get("metadata", {}).get("labels") or {}):
        raise OpsError(f"no ops job {job} in {namespace}")
    rc, out, err = await _kubectl("logs", f"job/{job}", "-n", namespace, "--tail=2000", "--all-containers")
    return out if rc == 0 else f"(no logs yet: {err.strip()[:300]})"
