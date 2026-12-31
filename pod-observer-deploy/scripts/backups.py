"""
Backup ages inside the cluster, for the Backups tab (read-only):

  Backup CronJobs   CronJobs named *backup* / *dump* / *snapshot*, or labelled
                    pod-observer.io/backup=true: last successful run within the
                    allowed age, not suspended, latest run didn't fail
  Volumes           every bound PVC: covered by a backup CronJob in its namespace or
                    by a recent VolumeSnapshot. Otherwise flagged, louder when the data
                    sits on one node's own disk (hostPath / local PVs, e.g. k3s local-path)

Allowed age: annotation pod-observer.io/backup-max-age-hours on the CronJob (default 36:
a daily backup that missed a day). A PVC that needs no backup (a cache): annotate it
pod-observer.io/backup=none. AWS-side backups (RDS, S3 versioning, EBS) are in aws_checks.
"""

from __future__ import annotations

import asyncio
import re
import time
from typing import Optional

from addons import _list, _meta, _ts, _worst

LABEL = "pod-observer.io/backup"
MAX_AGE_ANN = "pod-observer.io/backup-max-age-hours"
DEFAULT_MAX_AGE_H = 36
_NAME = re.compile(r"backup|dump|snapshot", re.I)


def _ago(now: float, t: float) -> str:
    h = (now - t) / 3600
    return f"{h * 60:.0f} min" if h < 1 else f"{h:.0f} h" if h < 72 else f"{h / 24:.0f} days"


def is_backup_cronjob(cj: dict) -> bool:
    m = cj.get("metadata", {})
    return (m.get("labels") or {}).get(LABEL) == "true" or bool(_NAME.search(m.get("name", "")))


def check_cronjob(cj: dict, jobs: list, now: float) -> dict:
    m, spec, st = cj.get("metadata", {}), cj.get("spec") or {}, cj.get("status") or {}
    try:
        max_age_h = float((m.get("annotations") or {}).get(MAX_AGE_ANN) or DEFAULT_MAX_AGE_H)
    except ValueError:
        max_age_h = DEFAULT_MAX_AGE_H
    ok_at, created = _ts(st.get("lastSuccessfulTime")), _ts(m.get("creationTimestamp")) or now
    mine = [j for j in jobs if any(o.get("kind") == "CronJob" and o.get("name") == m.get("name")
                                   for o in j["metadata"].get("ownerReferences") or [])
            and j["metadata"].get("namespace") == m.get("namespace")]
    latest = max(mine, key=lambda j: _ts(j["metadata"].get("creationTimestamp")) or 0, default=None)
    failed = latest and any(c.get("type") == "Failed" and c.get("status") == "True" for c in (latest.get("status") or {}).get("conditions") or [])
    p = []
    if spec.get("suspend"):
        p.append(("bad", "suspended: no new backups are being made"))
    if ok_at is None:
        p.append(("warn", "hasn't completed a run yet") if now - created < max_age_h * 3600 else ("bad", "has never completed a run"))
    elif now - ok_at > max_age_h * 3600:
        p.append(("bad", f"last good backup was {_ago(now, ok_at)} ago (allowed: {max_age_h:g} h)"))
    if failed:
        msg = next((c.get("message") for c in latest["status"]["conditions"] if c.get("type") == "Failed"), "") or ""
        p.append(("warn", f"latest run {latest['metadata']['name']} failed{': ' + msg if msg else ''}"))
    return {"kind": "Backup CronJob", **_meta(cj), "health": _worst("ok", *(l for l, _ in p)), "problems": [t for _, t in p],
            "schedule": spec.get("schedule"), "suspended": bool(spec.get("suspend")), "last_success": ok_at,
            "last_run": _ts(st.get("lastScheduleTime")), "max_age_h": max_age_h, "running": len(st.get("active") or [])}


def _node_local(pv: Optional[dict]) -> Optional[str]:
    """The node a hostPath / local PV lives on ('' if unknown), None if the volume isn't node-local."""
    if not pv:
        return None
    spec = pv.get("spec") or {}
    if not (spec.get("hostPath") or spec.get("local")):
        return None
    terms = ((spec.get("nodeAffinity") or {}).get("required") or {}).get("nodeSelectorTerms") or []
    vals = [v for t in terms for e in t.get("matchExpressions") or [] for v in e.get("values") or []]
    return vals[0] if vals else ""


def check_volume(pvc: dict, pv: Optional[dict], backup_ns: set, snapshot_at: Optional[float], now: float) -> dict:
    m, spec = pvc.get("metadata", {}), pvc.get("spec") or {}
    node = _node_local(pv)
    p = []
    opted_out = (m.get("annotations") or {}).get(LABEL) == "none"
    covered = m.get("namespace") in backup_ns or (snapshot_at is not None and now - snapshot_at < DEFAULT_MAX_AGE_H * 3600)
    if not opted_out and not covered:
        where = f" on {node or 'one node'}'s own disk" if node is not None else ""
        p.append(("warn", f"nothing backs this up{where}: no backup job in {m.get('namespace')} and no recent VolumeSnapshot"
                  + (". If that node's disk goes, so does this data" if node is not None else "")))
    return {"kind": "Volume", **_meta(pvc), "health": _worst("ok", *(l for l, _ in p)), "problems": [t for _, t in p],
            "size": ((spec.get("resources") or {}).get("requests") or {}).get("storage"), "storage_class": spec.get("storageClassName"),
            "node_local": node is not None, "node": node or None, "snapshot_at": snapshot_at,
            "covered_by": "marked: no backup needed" if opted_out else "backup job in namespace" if m.get("namespace") in backup_ns
            else "VolumeSnapshot" if covered else None}


async def get_backups() -> dict:
    now = time.time()
    names = ["cronjobs.batch", "jobs.batch", "persistentvolumeclaims", "persistentvolumes", "volumesnapshots.snapshot.storage.k8s.io"]
    res = dict(zip(names, await asyncio.gather(*(_list(n) for n in names))))
    _, cjs, cje = res["cronjobs.batch"]
    _, jobs, je = res["jobs.batch"]
    _, pvcs, pce = res["persistentvolumeclaims"]
    _, pvs, pve = res["persistentvolumes"]
    snap_installed, snaps, sne = res["volumesnapshots.snapshot.storage.k8s.io"]

    backup_cjs = [c for c in cjs if is_backup_cronjob(c)]
    backup_ns = {c["metadata"].get("namespace") for c in backup_cjs if not (c.get("spec") or {}).get("suspend")}
    pv_by_name = {pv["metadata"]["name"]: pv for pv in pvs}
    newest: dict[tuple, float] = {}
    for s in snaps:
        st, src = s.get("status") or {}, (s.get("spec") or {}).get("source") or {}
        t = _ts(st.get("creationTime"))
        if st.get("readyToUse") and t and src.get("persistentVolumeClaimName"):
            k = (s["metadata"].get("namespace"), src["persistentVolumeClaimName"])
            newest[k] = max(t, newest.get(k, 0))
    bound = [c for c in pvcs if (c.get("status") or {}).get("phase") == "Bound"]
    out = {
        "cronjobs": {"error": cje or je, "items": [check_cronjob(c, jobs, now) for c in backup_cjs]},
        "volumes": {"error": pce or pve or sne, "snapshots_installed": snap_installed,
                    "items": [check_volume(c, pv_by_name.get((c.get("spec") or {}).get("volumeName")), backup_ns,
                                           newest.get((c["metadata"].get("namespace"), c["metadata"].get("name"))), now) for c in bound]},
    }
    items = [i for s in out.values() for i in s["items"]]
    out["summary"] = {"bad": sum(i["health"] == "bad" for i in items), "warn": sum(i["health"] == "warn" for i in items),
                      "errors": sum(1 for s in out.values() if s["error"])}
    return out
