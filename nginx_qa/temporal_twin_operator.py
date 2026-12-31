"""Namespace-scoped Kubernetes reconciler for the opt-in temporal twin CRD.

Only a trusted image catalog can determine a workload. CRs and observation
payloads never carry executable Pod specs or credentials. Pod input is a
pinned node/snapshot reference; the API enforces node-scoped reads.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import time
from urllib.parse import quote, urlencode

from .temporal_twin import TwinError, decode, exact, name, require, sha
from .temporal_twin_client import Client

GROUP = "twins.nginxqa.io"
VERSION = "v1alpha1"
API = GROUP + "/" + VERSION
PLURAL = "temporaltwins"
OWNER = "twins.nginxqa.io/owner"
NODE = "twins.nginxqa.io/node"
PART = "temporal-twin"
SA = "temporal-twin-module"
TOKEN_MOUNT = "/twin-credential"
NAMESPACE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
IMAGE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@-]{0,511}\Z")


def namespace(value):
    require(isinstance(value, str) and NAMESPACE.fullmatch(value), "INVALID_NAMESPACE")
    return value


def image(value):
    require(isinstance(value, str) and IMAGE.fullmatch(value) and
            (":" in value.rsplit("/", 1)[-1] or "@sha256:" in value) and not value.endswith(":latest"),
            "UNREVIEWED_IMAGE")
    return value


def tag(*parts):
    return hashlib.sha256("\0".join(parts).encode()).hexdigest()[:24]


def credential_name(twin, node):
    return "tw-node-" + tag(name(twin), name(node))


def catalog(document):
    require(isinstance(document, dict) and 1 <= len(document) <= 128, "INVALID_CATALOG")
    for alias, spec in document.items():
        name(alias)
        exact(spec, ("image", "health_port"), ("command", "args", "pull_policy"))
        image(spec["image"])
        require(type(spec["health_port"]) is int and 1024 <= spec["health_port"] <= 65535,
                "INVALID_CATALOG")
        require(spec.get("pull_policy", "IfNotPresent") in ("Always", "IfNotPresent", "Never"),
                "INVALID_CATALOG")
        for field in ("command", "args"):
            if field in spec:
                require(isinstance(spec[field], list) and 1 <= len(spec[field]) <= 32
                        and all(isinstance(x, str) and 0 < len(x) <= 512 for x in spec[field]),
                        "INVALID_CATALOG")
    return document


def validate_spec(spec):
    exact(spec, ("twinId", "branch"), ("snapshot", "suspend", "followGame"))
    twin, branch = name(spec["twinId"]), name(spec["branch"])
    if "snapshot" in spec:
        sha(spec["snapshot"])
    require(type(spec.get("suspend", False)) is bool, "INVALID_SPEC")
    require(type(spec.get("followGame", False)) is bool and
            (not spec.get("followGame") or (branch == "game" and "snapshot" not in spec)), "INVALID_SPEC")
    return twin, branch


def labels(uid, node=None):
    result = {"app.kubernetes.io/part-of": PART,
              "app.kubernetes.io/component": "module", OWNER: tag(uid)}
    if node is not None:
        result[NODE] = tag(node)
    return result


def security():
    return {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
            "allowPrivilegeEscalation": False, "privileged": False,
            "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]},
            "seccompProfile": {"type": "RuntimeDefault"}}


def deployment(cr, twin, node, snapshot, entry, endpoint, ns):
    """Pure workload compiler. No data values or token values are in manifests."""
    meta = cr["metadata"]
    uid, cr_name = meta["uid"], meta["name"]
    label = labels(uid, node)
    ident = "tw-" + tag(uid, node)
    env = {"TWIN_ENDPOINT": endpoint, "TWIN_ID": twin, "TWIN_NODE": node,
           "TWIN_SNAPSHOT": snapshot, "TWIN_NODE_TOKEN_FILE": TOKEN_MOUNT + "/token"}
    container = {"name": "module", "image": entry["image"],
                 "imagePullPolicy": entry.get("pull_policy", "IfNotPresent"),
                 "env": [{"name": k, "value": v} for k, v in sorted(env.items())],
                 "securityContext": security(),
                 "resources": {"requests": {"cpu": "25m", "memory": "32Mi", "ephemeral-storage": "32Mi"},
                               "limits": {"cpu": "1", "memory": "512Mi", "ephemeral-storage": "256Mi"}},
                 "volumeMounts": [{"name": "tmp", "mountPath": "/tmp"},
                                  {"name": "credential", "mountPath": TOKEN_MOUNT, "readOnly": True}],
                 "ports": [{"name": "health", "containerPort": entry["health_port"]}],
                 "readinessProbe": {"httpGet": {"path": "/healthz", "port": "health"},
                                    "periodSeconds": 5, "timeoutSeconds": 3}}
    for field in ("command", "args"):
        if field in entry:
            container[field] = entry[field]
    return {"apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": ident, "namespace": ns, "labels": label,
                         "ownerReferences": [{"apiVersion": API, "kind": "TemporalTwin",
                                              "name": cr_name, "uid": uid, "controller": True}]},
            "spec": {"replicas": 1, "selector": {"matchLabels": label}, "strategy": {"type": "Recreate"},
                     "revisionHistoryLimit": 1, "progressDeadlineSeconds": 300,
                     "template": {"metadata": {"labels": label, "annotations": {
                         "twins.nginxqa.io/snapshot": snapshot}},
                         "spec": {"serviceAccountName": SA, "automountServiceAccountToken": False,
                                  "enableServiceLinks": False, "hostNetwork": False, "hostPID": False,
                                  "hostIPC": False, "nodeSelector": {"kubernetes.io/os": "linux"},
                                  "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                                                      "seccompProfile": {"type": "RuntimeDefault"}},
                                  "containers": [container],
                                  "volumes": [{"name": "tmp", "emptyDir": {"sizeLimit": "128Mi"}},
                                              {"name": "credential", "secret": {
                                                  "secretName": credential_name(twin, node), "defaultMode": 0o444}}]}}}}


def subset(expected, actual):
    """API defaulting may add fields; array membership/order cannot change."""
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all((k in actual and subset(v, actual[k])) or (k not in actual and v is False) for k, v in expected.items())
    if isinstance(expected, list):
        return isinstance(actual, list) and len(expected) == len(actual) and all(
            subset(a, b) for a, b in zip(expected, actual))
    return expected == actual


def owned(resource, cr):
    refs = resource.get("metadata", {}).get("ownerReferences", [])
    return any(r.get("apiVersion") == API and r.get("kind") == "TemporalTwin"
               and r.get("uid") == cr["metadata"]["uid"] and r.get("controller") is True for r in refs)


def ready(dep):
    status = dep.get("status", {})
    return (status.get("observedGeneration") == dep["metadata"].get("generation")
            and all(status.get(k) == 1 for k in ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas")))


class Operator:
    def __init__(self, kube, engine, ns, modules, endpoint):
        self.kube, self.engine, self.ns = kube, engine, namespace(ns)
        self.modules, self.endpoint = catalog(modules), endpoint
        self.cr_root = "/apis/" + API + "/namespaces/" + ns + "/" + PLURAL
        self.dep_root = "/apis/apps/v1/namespaces/" + ns + "/deployments"

    def _status(self, cr, phase, code, target=None, active=None):
        old = cr.get("status", {})
        desired = {"observedGeneration": cr["metadata"]["generation"], "phase": phase, "reason": code}
        if target:
            desired["targetSnapshot"] = target
        if active:
            desired["activeSnapshot"] = active
        elif old.get("activeSnapshot") and phase != "Suspended":
            desired["activeSnapshot"] = old["activeSnapshot"]
        if old == desired:
            return
        # ResourceVersion precondition prevents a stale generation claiming Ready.
        self.kube.call("PATCH", self.cr_root + "/" + quote(cr["metadata"]["name"], safe="") + "/status",
                       {"metadata": {"resourceVersion": cr["metadata"]["resourceVersion"]},
                        "status": {**{k: None for k in ("targetSnapshot", "activeSnapshot") if k not in desired}, **desired}},
                       content_type="application/merge-patch+json")

    def _get(self, path):
        try:
            return self.kube.call("GET", path)
        except TwinError as exc:
            if exc.status == 404:
                return None
            raise

    def _apply(self, cr, wanted):
        path = self.dep_root + "/" + wanted["metadata"]["name"]
        existing = self._get(path)
        if existing is None:
            # POST (not apply) fails on a name race and never adopts foreign objects.
            return self.kube.call("POST", self.dep_root, wanted)
        require(owned(existing, cr), "WORKLOAD_OWNERSHIP_CONFLICT", 409)
        if (not subset(wanted["spec"], existing.get("spec")) or
                not subset(wanted["metadata"]["labels"], existing["metadata"]["labels"])):
            # Replace the entire owned spec; no arbitrary sidecars or mounts
            # survive a change. The resourceVersion test fences stale mutation.
            ops = [{"op": "test", "path": "/metadata/resourceVersion",
                    "value": existing["metadata"]["resourceVersion"]},
                   {"op": "replace", "path": "/spec", "value": wanted["spec"]},
                   {"op": "replace", "path": "/metadata/labels", "value": wanted["metadata"]["labels"]}]
            return self.kube.call("PATCH", path, ops, content_type="application/json-patch+json")
        return existing

    def _owned(self, cr):
        result = self.kube.call("GET", self.dep_root + "?" + urlencode({
            "labelSelector": OWNER + "=" + tag(cr["metadata"]["uid"])}))
        require(isinstance(result.get("items"), list) and not result.get("metadata", {}).get("continue"),
                "INCOMPLETE_WORKLOAD_LIST", 503)
        resources = result["items"]
        require(all(owned(r, cr) for r in resources), "WORKLOAD_OWNERSHIP_CONFLICT", 409)
        return resources

    def _retire(self, item):
        if not item["metadata"].get("deletionTimestamp"):
            self.kube.call("DELETE", self.dep_root + "/" + quote(item["metadata"]["name"], safe=""),
                           {"apiVersion": "v1", "kind": "DeleteOptions",
                            "preconditions": {"uid": item["metadata"]["uid"]},
                            "propagationPolicy": "Foreground"})

    def reconcile(self, cr):
        try:
            if cr["metadata"].get("deletionTimestamp"):
                return  # namespaced owner-reference garbage collection
            twin, branch = validate_spec(cr["spec"])
            if cr["spec"].get("suspend"):
                remaining = self._owned(cr)
                for old in remaining:
                    self._retire(old)
                self._status(cr, "Applying" if remaining else "Suspended", "Suspending" if remaining else "Suspended")
                return
            path = (f"/v1/twins/{twin}/game/plan" if cr["spec"].get("followGame")
                    else f"/v1/twins/{twin}/branches/{branch}/plan")
            if "snapshot" in cr["spec"]:
                path += "?" + urlencode({"snapshot": cr["spec"]["snapshot"]})
            plan = self.engine.call("GET", path)
            require(plan["twin"] == twin and plan["branch"] == branch
                    and plan["mode"] in ("observed", "simulation", "forecast"), "PLAN_IDENTITY_MISMATCH")
            require(not cr["spec"].get("followGame") or plan["mode"] == "simulation", "PLAN_IDENTITY_MISMATCH")
            snap = sha(plan["snapshot"])
            require("snapshot" not in cr["spec"] or snap == cr["spec"]["snapshot"], "PLAN_IDENTITY_MISMATCH")
            nodes = plan["nodes"]
            require(isinstance(nodes, list) and len(nodes) <= 128, "GRAPH_LIMIT")
            wanted = []
            seen = set()
            # Validate ALL aliases before any cluster mutation.
            for node in nodes:
                exact(node, ("id", "module"))
                ident, alias = name(node["id"]), name(node["module"])
                require(alias in self.modules, "MODULE_NOT_APPROVED", 409)
                require(ident not in seen, "DUPLICATE_NODE")
                seen.add(ident)
                wanted.append(deployment(cr, twin, ident, snap, self.modules[alias], self.endpoint, self.ns))
            previous = self._owned(cr)
            active = [self._apply(cr, obj) for obj in wanted]
            names = {obj["metadata"]["name"] for obj in wanted}
            stale = [obj for obj in previous if obj["metadata"]["name"] not in names]
            if not all(ready(a) for a in active):
                self._status(cr, "Applying", "WaitingForModules", snap)
                return
            for obj in stale:
                self._retire(obj)
            if stale:
                self._status(cr, "Applying", "RetiringModules", snap)
            else:
                self._status(cr, "Ready", "SnapshotReady", snap, snap)
        except (TwinError, KeyError, TypeError, ValueError) as exc:
            code = exc.code if isinstance(exc, TwinError) else "INVALID_OBJECT"
            try:
                self._status(cr, "Blocked", code)
            except TwinError:
                pass  # API temporarily unavailable or newer generation; retry

    def once(self):
        result = self.kube.call("GET", self.cr_root)
        require(isinstance(result.get("items"), list) and not result.get("metadata", {}).get("continue"),
                "INCOMPLETE_TWIN_LIST", 503)
        for cr in result["items"]:
            self.reconcile(cr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    api_token = "/var/run/secrets/kubernetes.io/serviceaccount/token"
    ca = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
    try:
        host = os.environ["KUBERNETES_SERVICE_HOST"]
        if ":" in host:
            host = "[" + host + "]"
        kube = Client("https://" + host + ":" + os.environ["KUBERNETES_SERVICE_PORT"],
                      api_token, ca_file=ca)
        endpoint = os.environ["TWIN_ENDPOINT"]
        engine = Client(endpoint, os.environ["TWIN_OPERATOR_TOKEN_FILE"], allow_plaintext=True)
        path = Path(os.environ["TWIN_CATALOG_FILE"])
        with path.open("rb") as file:
            modules = decode(file.read(262145))
        operator = Operator(kube, engine, os.environ["TWIN_NAMESPACE"], modules, endpoint)
    except (TwinError, OSError, KeyError, ValueError):
        parser.exit(1, "temporal operator configuration unavailable\n")
    while True:
        try:
            operator.once()
        except TwinError:
            if args.once:
                raise SystemExit(1) from None
        if args.once:
            return
        time.sleep(3)


if __name__ == "__main__":
    main()
