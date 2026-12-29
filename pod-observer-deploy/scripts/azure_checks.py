"""
The "azure" cloud provider: read-only health of one environment's Azure resources, for
the hub's Cloud tab (interface: see aws_checks.py). Plain Azure Resource Manager GETs.

  VMs        in the resource group, matching tags: running (not stopped / deallocated), provisioned,
             CPU (1 h peak)
  Databases  PostgreSQL / MySQL flexible servers by name: ready (not stopped), CPU (1 h peak),
             storage use (when storage auto-grow is off)
  Storage    storage accounts by name: anonymous blob access off, HTTPS only, TLS 1.2+

  Backups (own section, for the Backups tab):
        Databases  newest automated backup, retention, earliest restore point
        Storage    blob versioning or soft delete (deleted / overwritten blobs recoverable)
        Disks      newest snapshot of each managed disk of the VMs above

Config (one cluster's "cloud" block in hub-clusters.json):
  {"provider": "azure", "subscription_id": "00000000-…", "resource_group": "myapp-prod",
   "vm_tags": {"env": "prod"},                      # {} = every VM in the group; omit to skip VMs
   "postgres": ["myapp-pg"], "mysql": [],           # flexible servers in the resource group
   "storage_accounts": ["myappuploadsprod"],
   "backup_max_age_hours": 36,                      # optional
   "disk_snapshots": false}                         # optional: e.g. VMs are backed up by an Azure Backup vault

Credentials: DefaultAzureCredential. AKS workload identity, a managed identity, or a service
principal in AZURE_TENANT_ID / AZURE_CLIENT_ID / AZURE_CLIENT_SECRET. The Reader role on the
resource group is enough (plus Reader where the disk snapshots live); it covers the Azure
Monitor metrics too. VM disk use isn't read (Azure reports it only through the Azure Monitor
agent); Azure Backup vault recovery points aren't checked.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

from aws_checks import (CPU_BAD, CPU_TEXT, CPU_WARN, DISK_BAD, DISK_TEXT, DISK_WARN, SNAPSHOT_MAX_AGE_H,  # shared item / health helpers
                        _age_h, _item, _over, _try)

REQUIRED = ("subscription_id", "resource_group")
INSTALL_HINT = "azure-identity isn't installed: pip install -r scripts/requirements-hub.txt"
ARM = "https://management.azure.com"
API = {"vm": "2024-07-01", "snap": "2024-03-02", "pg": "2024-08-01", "mysql": "2023-12-30", "storage": "2023-05-01", "metrics": "2023-10-01"}
DB_KINDS = {"postgres": ("Microsoft.DBforPostgreSQL", API["pg"], "PostgreSQL"),
            "mysql": ("Microsoft.DBforMySQL", API["mysql"], "MySQL")}

Get = Callable[..., dict]       # get(url, params=None) -> JSON; raises on HTTP errors


def where(cfg: dict) -> str:
    return cfg["resource_group"]


def clients(cfg: dict) -> Get:
    from azure.identity import DefaultAzureCredential     # hub-only dependency (requirements-hub.txt)
    import httpx
    import logging
    logging.getLogger("azure.identity").setLevel(logging.ERROR)    # else every failed round logs each credential it tried
    cred = DefaultAzureCredential()
    token = {"value": None, "expires": 0.0}
    try:        # log in now: no credentials is one error on the tab, not every resource turning "bad"
        t = cred.get_token(f"{ARM}/.default")
    except Exception as e:
        raise RuntimeError("no Azure credentials found (workload identity, managed identity, or AZURE_TENANT_ID / "
                           f"AZURE_CLIENT_ID / AZURE_CLIENT_SECRET): {str(e).splitlines()[0]}") from None
    token.update(value=t.token, expires=t.expires_on)

    def get(url: str, params: Optional[dict] = None) -> dict:
        if time.time() > token["expires"] - 300:
            t = cred.get_token(f"{ARM}/.default")
            token.update(value=t.token, expires=t.expires_on)
        r = httpx.get(url if url.startswith("http") else ARM + url, params=params,
                      headers={"Authorization": f"Bearer {token['value']}"}, timeout=30)
        if r.status_code >= 400:
            try:
                msg = r.json()["error"]["message"]
            except Exception:
                msg = r.text[:200]
            raise RuntimeError(f"HTTP {r.status_code}: {msg}")
        return r.json()
    return get


def _list(get: Get, path: str, api: str) -> list[dict]:
    out, url, params = [], path, {"api-version": api}
    while url:
        page = get(url, params)
        out += page.get("value", [])
        url, params = page.get("nextLink"), None        # nextLink carries its own api-version
    return out


def _ts(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    s = s.replace("Z", "+00:00")
    if "." in s:        # Azure sends 7 fractional digits; fromisoformat wants at most 6
        head, rest = s.split(".", 1)
        frac, tz = (rest.split("+", 1) + [""])[:2]
        s = f"{head}.{frac[:6]}" + (f"+{tz}" if tz else "")
    t = datetime.fromisoformat(s)
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _metrics(get: Get, resource_id: str, names: list[str], now: datetime) -> dict[str, Optional[float]]:
    """Azure Monitor, last hour in 5 min maxima: metric -> the worst 5 min for CPU, else the newest value."""
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    page = get(f"{resource_id}/providers/Microsoft.Insights/metrics",
               {"api-version": API["metrics"], "metricnames": ",".join(names), "interval": "PT5M", "aggregation": "Maximum",
                "timespan": f"{(now - timedelta(hours=1)).strftime(fmt)}/{now.strftime(fmt)}"})
    out = {}
    for m in page.get("value", []):
        name = (m.get("name") or {}).get("value")
        vals = [d["maximum"] for ts in m.get("timeseries", []) for d in ts.get("data", []) if d.get("maximum") is not None]
        out[name] = (max(vals) if "cpu" in name.lower() else vals[-1]) if vals else None      # data come oldest first
    return out


def _rg(cfg: dict) -> str:
    return f"/subscriptions/{cfg['subscription_id']}/resourceGroups/{cfg['resource_group']}"


def _power(view: dict) -> tuple[Optional[str], Optional[str]]:
    codes = [s.get("code", "") for s in view.get("statuses", [])]
    pick = lambda prefix: next((c.split("/", 1)[1] for c in codes if c.startswith(prefix)), None)
    return pick("PowerState/"), pick("ProvisioningState/")


def check_vms(vms: list[dict], views: dict, cpu: Optional[dict] = None) -> list[dict]:
    """cpu: VM id -> 1 h peak %."""
    items = []
    for vm in vms:
        view = views.get(vm["id"])
        if isinstance(view, Exception):
            items.append(_item("Azure VM", vm["name"], [("warn", f"can't read instance view: {view}")]))
            continue
        power, prov = _power(view or {})
        p = []
        if power in ("deallocated", "stopped"):
            p.append(("bad", f"VM is {power}"))
        elif power != "running":
            p.append(("warn", f"VM is {power or 'in an unknown state'}"))
        if prov and prov.startswith("failed"):
            p.append(("bad", "provisioning failed"))
        peak = (cpu or {}).get(vm["id"])
        p += _over(peak, CPU_WARN, CPU_BAD, CPU_TEXT)
        size = (vm.get("properties", {}).get("hardwareProfile") or {}).get("vmSize")
        items.append(_item("Azure VM", vm["name"], p, state=power, sub=f"{vm.get('location')}, {size}",
                           details=f"provisioning {prov or '–'}" + (f", CPU {peak:.0f}% (1 h peak)" if peak is not None else ""),
                           cpu_peak=peak))
    return items


def check_db(kind: str, db: dict, cpu: Optional[float] = None, disk: Optional[float] = None) -> dict:
    """cpu: 1 h peak %, disk: % of storage used (None: no data)."""
    pr = db.get("properties") or {}
    st = pr.get("state")
    storage = pr.get("storage") or {}
    grow = storage.get("autoGrow") == "Enabled"
    p = []
    if st != "Ready":
        p.append(("bad" if st in ("Stopped", "Disabled", "Dropping") else "warn", f"state is {(st or 'unknown').lower()}"))
    p += _over(cpu, CPU_WARN, CPU_BAD, CPU_TEXT)
    if not grow:        # auto-grow on: Azure adds storage before it fills
        p += _over(disk, DISK_WARN, DISK_BAD, DISK_TEXT)
    ha = (pr.get("highAvailability") or {}).get("mode") or "Disabled"
    return _item(f"{DB_KINDS[kind][2]} server", db["name"], p, state=st,
                 sub=f"{DB_KINDS[kind][2]} {pr.get('version')}, {(db.get('sku') or {}).get('name')}, "
                     + ("single zone" if ha == "Disabled" else f"HA {ha}"),
                 details=f"{storage.get('storageSizeGB', '–')} GB storage" + (f", {disk:.0f}% used" if disk is not None else "")
                         + f", auto-grow {'on' if grow else 'off'}" + (f", CPU {cpu:.0f}% (1 h peak)" if cpu is not None else ""),
                 cpu_peak=cpu, disk_used=disk)


def check_db_backup(kind: str, db: dict, latest: Optional[datetime], now: datetime, max_age_h: float) -> dict:
    b = (db.get("properties") or {}).get("backup") or {}
    p = []
    if latest is None:
        p.append(("bad", "no completed backup found"))
    elif now - latest > timedelta(hours=max_age_h):
        p.append(("warn", f"newest backup is {_age_h(now, latest)} old"))
    earliest = _ts(b.get("earliestRestoreDate"))
    return _item(f"{DB_KINDS[kind][2]} backups", db["name"], p, latest=latest.timestamp() if latest else None,
                 details=f"{b.get('backupRetentionDays', '–')} days kept, geo-redundant {(b.get('geoRedundantBackup') or '–').lower()}"
                         + (f", restore back to {earliest:%Y-%m-%d %H:%M} UTC" if earliest else ""))


def check_storage(name: str, acc: Any) -> dict:
    if isinstance(acc, Exception):
        return _item("Storage account", name, [("bad", f"can't read: {acc}")])
    pr = acc.get("properties") or {}
    p = []
    if pr.get("allowBlobPublicAccess"):
        p.append(("bad", "anonymous blob access is allowed: a container can be made public"))
    if pr.get("supportsHttpsTrafficOnly") is False:
        p.append(("warn", "plain HTTP is allowed"))
    if pr.get("minimumTlsVersion") not in (None, "TLS1_2", "TLS1_3"):
        p.append(("warn", f"minimum TLS is {pr['minimumTlsVersion']}"))
    key = "customer-managed key" if (pr.get("encryption") or {}).get("keySource") == "Microsoft.Keyvault" else "Microsoft-managed key"
    return _item("Storage account", name, p, sub=f"{acc.get('location')}, {(acc.get('sku') or {}).get('name')}",
                 details=f"public network {(pr.get('publicNetworkAccess') or 'Enabled').lower()}, {key}")


def check_blob_recovery(name: str, svc: Any) -> dict:
    if isinstance(svc, Exception):
        return _item("Blob versioning", name, [("warn", f"can't read blob service: {svc}")])
    pr = svc.get("properties") or {}
    ver = bool(pr.get("isVersioningEnabled"))
    soft = pr.get("deleteRetentionPolicy") or {}
    days = soft.get("days") if soft.get("enabled") else None
    p = [] if ver or days else [("warn", "versioning and soft delete are off: a deleted or overwritten blob can't be recovered")]
    return _item("Blob versioning", name, p, details=f"versioning {'on' if ver else 'off'}, soft delete "
                 + (f"{days} days" if days else "off"))


def _disks(vm: dict) -> list[tuple[str, str]]:
    sp = (vm.get("properties") or {}).get("storageProfile") or {}
    disks = [sp.get("osDisk") or {}] + list(sp.get("dataDisks") or [])
    return [(d.get("name", ""), (d.get("managedDisk") or {}).get("id", "").lower()) for d in disks if (d.get("managedDisk") or {}).get("id")]


def check_disks(vms: list[dict], snaps: dict, now: datetime, max_age_h: float) -> list[dict]:
    """snaps: lower-cased disk id -> newest succeeded snapshot time (absent: none)."""
    items = []
    for vm in vms:
        for name, disk_id in _disks(vm):
            t = snaps.get(disk_id)
            p = ([("warn", 'no snapshot: if this disk is lost, so is everything on it (backed up by an Azure Backup vault? set "disk_snapshots": false)')]
                 if t is None else [("warn", f"newest snapshot is {_age_h(now, t)} old")] if now - t > timedelta(hours=max_age_h) else [])
            items.append(_item("Disk snapshots", f"{vm['name']} {name}", p, latest=t.timestamp() if t else None, details=name))
    return items


def check_env(cfg: dict, get: Get, now: Optional[datetime] = None) -> dict:
    """Blocking: call through asyncio.to_thread."""
    now = now or datetime.now(timezone.utc)
    max_age = float(cfg.get("backup_max_age_hours") or SNAPSHOT_MAX_AGE_H)
    rg = _rg(cfg)
    sections: dict[str, dict] = {}

    def section(name, title, fn):
        try:
            sections[name] = {"title": title, "items": fn(), "error": None}
        except Exception as e:
            sections[name] = {"title": title, "items": [], "error": f"{type(e).__name__}: {e}"[:300]}

    metric_errors = []

    def metrics(name, resource_id, names):
        found = _try(_metrics, get, resource_id, names, now)
        if isinstance(found, Exception):
            metric_errors.append(f"{name}: {found}"[:200])
            return {}
        return found

    vms = None
    if "vm_tags" in cfg:
        want = cfg["vm_tags"] or {}
        found = _try(lambda: [v for v in _list(get, f"{rg}/providers/Microsoft.Compute/virtualMachines", API["vm"])
                              if all((v.get("tags") or {}).get(k) == val for k, val in want.items())])
        vms = None if isinstance(found, Exception) else found

        def vm_items():
            if vms is None:
                raise found
            return check_vms(vms, {v["id"]: _try(get, f"{v['id']}/instanceView", {"api-version": API["vm"]}) for v in vms},
                             {v["id"]: metrics(v["name"], v["id"], ["Percentage CPU"]).get("Percentage CPU") for v in vms})
        section("vms", "Virtual machines", vm_items)

    dbs = [(kind, n, _try(get, f"{rg}/providers/{DB_KINDS[kind][0]}/flexibleServers/{n}", {"api-version": DB_KINDS[kind][1]}))
           for kind in DB_KINDS for n in cfg.get(kind) or []]
    if dbs:
        def db_item(k, n, d):
            if isinstance(d, Exception):
                return _item(f"{DB_KINDS[k][2]} server", n, [("bad", f"can't read: {d}")])
            m = metrics(n, d["id"], ["cpu_percent", "storage_percent"])     # same names on PostgreSQL and MySQL
            return check_db(k, d, m.get("cpu_percent"), m.get("storage_percent"))
        section("databases", "Databases (flexible servers)", lambda: [db_item(k, n, d) for k, n, d in dbs])
    accounts = [(n, _try(get, f"{rg}/providers/Microsoft.Storage/storageAccounts/{n}", {"api-version": API["storage"]}))
                for n in cfg.get("storage_accounts") or []]
    if accounts:
        section("storage", "Storage accounts", lambda: [check_storage(n, a) for n, a in accounts])

    def backup_items():
        out, errors = [], []
        for kind, n, d in dbs:
            if isinstance(d, Exception):
                continue
            runs = _try(_list, get, f"{d['id']}/backups", DB_KINDS[kind][1])
            if isinstance(runs, Exception):
                errors.append(f"{n} backups: {runs}"[:300])
                continue
            done = [t for r in runs if (t := _ts((r.get("properties") or {}).get("completedTime")))]
            out.append(check_db_backup(kind, d, max(done) if done else None, now, max_age))
        for n, a in accounts:
            out.append(check_blob_recovery(n, a if isinstance(a, Exception) else
                                           _try(get, f"{a['id']}/blobServices/default", {"api-version": API["storage"]})))
        if vms and cfg.get("disk_snapshots", True):
            try:
                newest: dict[str, datetime] = {}
                for sn in _list(get, f"/subscriptions/{cfg['subscription_id']}/providers/Microsoft.Compute/snapshots", API["snap"]):
                    pr = sn.get("properties") or {}
                    k, t = (pr.get("creationData") or {}).get("sourceResourceId", "").lower(), _ts(pr.get("timeCreated"))
                    if pr.get("provisioningState") == "Succeeded" and t and t > newest.get(k, datetime.min.replace(tzinfo=timezone.utc)):
                        newest[k] = t
                out += check_disks(vms, newest, now, max_age)
            except Exception as e:
                errors.append(f"Disk snapshots: {type(e).__name__}: {e}"[:300])
        return {"title": "Backups", "items": out, "error": "; ".join(errors) or None}
    if dbs or accounts or vms:
        try:
            sections["backups"] = backup_items()
        except Exception as e:
            sections["backups"] = {"title": "Backups", "items": [], "error": f"{type(e).__name__}: {e}"[:300]}

    items = [i for s in sections.values() for i in s["items"]]
    return {"checked_at": time.time(), "metrics_error": "; ".join(metric_errors) or None, "sections": sections,
            "summary": {"bad": sum(i["health"] == "bad" for i in items), "warn": sum(i["health"] == "warn" for i in items),
                        "errors": sum(1 for s in sections.values() if s["error"])}}
