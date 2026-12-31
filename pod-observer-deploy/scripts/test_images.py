"""
Self-checks for images.py: image reference parsing (digest / version / mutable), pod -> workload
mapping, and mixed builds of one tag. No cluster.

    python test_images.py
"""

import images

P = images.parse_image
assert P("reg.io:5000/team/api:1.4.2") == {"repo": "reg.io:5000/team/api", "tag": "1.4.2", "digest": None, "ref": "version"}
assert P("reg.io:5000/team/api")["tag"] == "latest" and P("reg.io:5000/team/api")["ref"] == "mutable"   # port isn't a tag
assert P("nginx@sha256:" + "a" * 64)["ref"] == "digest"
assert P("nginx:1.27@sha256:" + "a" * 64)["ref"] == "digest" and P("nginx:1.27@sha256:" + "a" * 64)["tag"] == "1.27"
for tag in ["v2", "1.4.2-rc1", "2024.06.01", "3f9c2ab", "sha-3f9c2ab1", "main-3f9c2ab", "e2e-1797142349"]:
    assert P(f"api:{tag}")["ref"] == "version", tag
for tag in ["latest", "prod", "main", "stable", "uat", "node-22"]:
    assert P(f"acme/myapp-api:{tag}")["ref"] == "mutable", tag
assert images.short_digest("docker.io/library/nginx@sha256:" + "0123456789ab" + "c" * 52) == "sha256:0123456789ab"
assert images.short_digest("") is None


def pod(owner_kind, owner, digest, h=None, ns="prod", image="reg/api:prod"):
    return {"metadata": {"namespace": ns, "labels": {"pod-template-hash": h} if h else {},
                         "ownerReferences": [{"kind": owner_kind, "name": owner, "controller": True}]},
            "spec": {"containers": [{"name": "api", "image": image}]},
            "status": {"containerStatuses": [{"name": "api", "imageID": f"reg/api@sha256:{digest * 64}"}]}}

wl = lambda kind, name, image: {"kind": kind, "metadata": {"namespace": "prod", "name": name},
                                "spec": {"template": {"spec": {"containers": [{"name": "api", "image": image}]}}}}
r = images.build_report(
    [wl("Deployment", "api-server", "reg/api:prod"), wl("StatefulSet", "db", "reg/api:1.0")],
    [pod("ReplicaSet", "api-server-5d8f9c", "a", h="5d8f9c"), pod("ReplicaSet", "api-server-5d8f9c", "a", h="5d8f9c"),
     pod("ReplicaSet", "api-server-77aa11", "b", h="77aa11"),          # restarted after the tag was re-pushed
     pod("StatefulSet", "db", "c"), pod("StatefulSet", "db", "c", ns="other")])
api, db = {i["name"]: i for i in r["items"]}["api-server"], {i["name"]: i for i in r["items"]}["db"]
assert api["health"] == "warn" and api["mutable"] == ["reg/api:prod"], api
assert api["containers"][0]["running"] == [{"digest": "sha256:" + "a" * 12, "pods": 2}, {"digest": "sha256:" + "b" * 12, "pods": 1}], api
assert api["containers"][0]["pull_policy"] == "IfNotPresent"
assert db["health"] == "ok" and db["containers"][0]["running"] == [{"digest": "sha256:" + "c" * 12, "pods": 1}], db   # other ns not counted
assert r["summary"] == {"workloads": 2, "mutable": 1, "mixed_builds": 1}, r["summary"]

# Mid-rollout the old pods run another tag: two builds, but nobody re-pushed anything.
r = images.build_report([wl("Deployment", "api", "reg/api:1.3")], [pod("ReplicaSet", "api-1", "a", h="1", image="reg/api:1.2"),
                                                                 pod("ReplicaSet", "api-2", "b", h="2", image="reg/api:1.3")])["items"][0]
assert r["problems"] == [] and len(r["containers"][0]["running"]) == 2, r

print("images ok")
