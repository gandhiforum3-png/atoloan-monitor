"""
What's deployed: every workload's images as written in its spec, the build (digest) each
pod is actually running, and whether the reference can be trusted to mean one build:

  digest   reg/api@sha256:…           Always the same build
  version  reg/api:1.4.2, reg/api:3f9c2ab, reg/api:main-3f9c2ab, reg/api:build-20240601
          . A release, commit or build-stamped tag (by convention never re-pushed)
  mutable  reg/api:latest, reg/api:prod, reg/api. The tag can be re-pushed: the spec doesn't say
           which build runs, and a rollback re-pulls whatever the tag points to now

Pods of one workload running different digests of the same reference (the tag was re-pushed
and only some pods restarted) are flagged: the workload is running two builds at once.
"""

from __future__ import annotations

import asyncio
import re
from typing import Optional

from pod_observer import _kubectl_json

_VERSION = re.compile(r"^v?\d+(\.\d+)*([-+._][0-9A-Za-z.-]+)?$")    # 1.4.2, v2, 1.4.2-rc1, 2024.06.01
_GIT_SHA = re.compile(r"^(sha-|git-)?[0-9a-f]{7,40}$")


def parse_image(image: str) -> dict:
    """reg.io:5000/team/api:1.2@sha256:… -> repo, tag, digest, and ref kind (digest / version / mutable)."""
    rest, _, digest = image.partition("@")
    last = rest.rsplit("/", 1)[-1]
    tag = last.rsplit(":", 1)[1] if ":" in last else None
    repo = rest[: len(rest) - len(tag) - 1] if tag else rest
    if digest:
        ref = "digest"
    elif tag and (_VERSION.match(tag) or _GIT_SHA.match(tag) or any(
            _GIT_SHA.match(p) or (p.isdigit() and len(p) >= 6) for p in re.split(r"[-_.+]", tag))):   # main-3f9c2ab, build-20240601
        ref = "version"
    else:
        ref = "mutable"
    return {"repo": repo, "tag": tag or "latest", "digest": digest or None, "ref": ref}


def is_mutable(image: str) -> bool:
    return parse_image(image)["ref"] == "mutable"


def short_digest(image_id: str) -> Optional[str]:
    """docker.io/library/nginx@sha256:abcdef… -> sha256:abcdef123456"""
    m = re.search(r"sha256:([0-9a-f]{12})", image_id or "")
    return f"sha256:{m.group(1)}" if m else None


def _owner(pod: dict) -> Optional[tuple[str, str]]:
    """The workload a pod belongs to: (kind, name). ReplicaSet -> its Deployment, by stripping the template hash."""
    for ref in pod["metadata"].get("ownerReferences") or []:
        if not ref.get("controller", True):
            continue
        if ref["kind"] == "ReplicaSet":
            h = (pod["metadata"].get("labels") or {}).get("pod-template-hash")
            name = ref["name"][: -len(h) - 1] if h and ref["name"].endswith(f"-{h}") else ref["name"].rsplit("-", 1)[0]
            return "Deployment", name
        if ref["kind"] in ("StatefulSet", "DaemonSet"):
            return ref["kind"], ref["name"]
    return None


def build_report(workloads: list, pods: list) -> dict:
    running: dict[tuple, dict[str, dict[str, int]]] = {}     # (ns, kind, name) -> container -> digest -> pod count
    same_ref: dict[tuple, set[str]] = {}                     # (ns, kind, name, container, image as written) -> digests
    for p in pods:
        owner = _owner(p)
        if not owner:
            continue
        key = (p["metadata"].get("namespace"), *owner)
        written = {c["name"]: c.get("image") for c in (p.get("spec") or {}).get("containers") or []}
        for cs in (p.get("status") or {}).get("containerStatuses") or []:
            d = short_digest(cs.get("imageID", ""))
            if d:
                per = running.setdefault(key, {}).setdefault(cs["name"], {})
                per[d] = per.get(d, 0) + 1
                same_ref.setdefault((*key, cs["name"], written.get(cs["name"])), set()).add(d)

    items = []
    for w in workloads:
        meta = w["metadata"]
        key = (meta.get("namespace"), w["kind"], meta["name"])
        spec = ((w.get("spec") or {}).get("template") or {}).get("spec") or {}
        containers, problems = [], []
        for c in spec.get("containers") or []:
            p = parse_image(c.get("image", ""))
            builds = running.get(key, {}).get(c.get("name", ""), {})
            containers.append({"name": c.get("name", ""), "image": c.get("image"), **p,
                               "pull_policy": c.get("imagePullPolicy") or ("Always" if p["tag"] == "latest" and not p["digest"] else "IfNotPresent"),
                               "running": [{"digest": d, "pods": n} for d, n in sorted(builds.items(), key=lambda x: -x[1])]})
            same = same_ref.get((*key, c.get("name", ""), c.get("image")), ())      # mid-rollout, old pods run another tag
            if len(same) > 1:
                problems.append(f"{c.get('name', '')}: pods run {len(same)} different builds of {c.get('image')}. "
                                "the tag was re-pushed and only some pods restarted")
        mutable = [c["image"] for c in containers if c["ref"] == "mutable"]
        items.append({"kind": w["kind"], "namespace": meta.get("namespace"), "name": meta["name"],
                      "containers": containers, "mutable": mutable,
                      "health": "warn" if problems else "ok", "problems": problems})
    items.sort(key=lambda i: (i["namespace"] or "", i["name"]))
    return {"items": items, "summary": {"workloads": len(items), "mutable": sum(1 for i in items if i["mutable"]),
                                        "mixed_builds": sum(1 for i in items if i["problems"])}}


async def get_images() -> dict:
    (rc_w, w, err_w), (rc_p, p, err_p) = await asyncio.gather(
        _kubectl_json("get", "deployments,statefulsets,daemonsets", "-A"),
        _kubectl_json("get", "pods", "-A"))
    if rc_w != 0:
        return {"items": [], "summary": {}, "error": err_w.strip()[:300]}
    report = build_report(w.get("items", []), p.get("items", []) if rc_p == 0 else [])
    report["error"] = None if rc_p == 0 else f"running builds unknown: {err_p.strip()[:200]}"
    return report
