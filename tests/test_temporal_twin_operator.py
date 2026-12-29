"""Pure reconciliation contract, ownership fences and deployment security."""
import copy
import json
from pathlib import Path
import unittest

from nginx_qa.temporal_twin import TwinError
from nginx_qa.temporal_twin_operator import (Operator, API, credential_name, deployment, labels, ready)
from tools.render_temporal_twin import render

CATALOG = {"reference": {"image": "nginxqa-server:local", "health_port": 8080,
                         "command": ["python", "-m", "nginx_qa.temporal_twin_worker"]}}
NS = "temporal-twin"
ENDPOINT = "http://temporal-twin-api.temporal-twin.svc:8085"
SPEC = {"apiVersion": API, "kind": "TemporalTwin", "metadata": {
    "name": "demo", "uid": "aabbccdd-1", "generation": 1, "resourceVersion": "1"},
    "spec": {"twinId": "demo-001", "branch": "actual"}}
CONFIG = {"authority_id": "1d916297-0a94-43e1-8ecd-984e184bd393",
          "database_cidrs": ["192.0.2.10/32"], "kube_api_cidrs": ["192.0.2.20/32"]}


class Engine:
    def __init__(self):
        self.plan = {"snapshot": "a" * 64, "twin": "demo-001", "branch": "actual", "mode": "observed",
                     "time": "2020-01-01T00:00:00Z", "nodes": [{"id": "a", "module": "reference"}]}
    def call(self, method, path):
        return copy.deepcopy(self.plan)


class Kube:
    def __init__(self):
        self.cr = copy.deepcopy(SPEC)
        self.deps = {}
        self.mutations = []
    def call(self, method, path, body=None, **kw):
        if path.endswith("/status"):
            self.cr["status"] = {k: v for k, v in body["status"].items() if v is not None}
            return self.cr
        if "temporaltwins" in path:
            return {"items": [copy.deepcopy(self.cr)]}
        ident = path.rsplit("/", 1)[-1]
        if method == "GET":
            if "?" in path:
                return {"items": list(copy.deepcopy(self.deps).values())}
            if ident not in self.deps:
                raise TwinError("NOT_FOUND", 404)
            return copy.deepcopy(self.deps[ident])
        self.mutations.append((method, path))
        if method == "POST":
            dep = copy.deepcopy(body)
            ident = dep["metadata"]["name"]
            dep["metadata"].update({"uid": "dep-" + ident, "generation": 1, "resourceVersion": "1"})
            dep["status"] = {}
            self.deps[ident] = dep
        elif method == "PATCH":
            dep = self.deps[ident]
            dep["spec"] = copy.deepcopy(body[1]["value"])
            dep["metadata"]["labels"] = copy.deepcopy(body[2]["value"])
            dep["metadata"]["generation"] += 1
            dep["status"] = {}
        elif method == "DELETE":
            assert body["preconditions"]["uid"] == self.deps[ident]["metadata"]["uid"]
            return self.deps.pop(ident)
        return copy.deepcopy(self.deps[ident])
    def make_ready(self):
        for dep in self.deps.values():
            dep["status"] = {"observedGeneration": dep["metadata"]["generation"], **{
                k: 1 for k in ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas")}}


class OperatorTests(unittest.TestCase):
    def setUp(self):
        self.kube, self.engine = Kube(), Engine()
        self.op = Operator(self.kube, self.engine, NS, CATALOG, ENDPOINT)

    def test_create_ready_update_retire_and_suspend(self):
        self.op.once()
        self.assertEqual(self.kube.cr["status"]["phase"], "Applying")
        self.kube.make_ready()
        self.op.once()
        self.assertEqual(self.kube.cr["status"]["activeSnapshot"], "a" * 64)
        self.engine.plan.update(snapshot="b" * 64, nodes=[{"id": "b", "module": "reference"}])
        self.op.once()
        self.assertEqual(len(self.kube.deps), 2)
        self.assertEqual(self.kube.cr["status"]["activeSnapshot"], "a" * 64)
        self.kube.make_ready()
        self.op.once()
        self.assertEqual(len(self.kube.deps), 1)
        self.op.once()
        self.assertEqual(self.kube.cr["status"]["activeSnapshot"], "b" * 64)
        self.kube.cr["spec"]["suspend"] = True
        self.op.once(); self.op.once()
        self.assertEqual(self.kube.cr["status"]["phase"], "Suspended")
        self.assertFalse(self.kube.deps)

    def test_same_node_new_snapshot_requires_rollout(self):
        self.op.once()
        self.kube.make_ready()
        self.op.once()
        self.engine.plan["snapshot"] = "c" * 64
        self.op.once()
        self.assertEqual(len(self.kube.deps), 1)
        self.assertEqual(self.kube.cr["status"]["phase"], "Applying")
        self.assertFalse(ready(next(iter(self.kube.deps.values()))))
        self.kube.make_ready()
        self.op.once()
        self.assertEqual(self.kube.cr["status"]["activeSnapshot"], "c" * 64)

    def test_unapproved_module_and_foreign_workload_fail_closed(self):
        self.engine.plan["nodes"].append({"id": "evil", "module": "unknown"})
        self.op.once()
        self.assertEqual(self.kube.cr["status"]["reason"], "MODULE_NOT_APPROVED")
        self.assertFalse(self.kube.mutations)
        self.engine.plan["nodes"].pop()
        self.op.once()
        dep = next(iter(self.kube.deps.values()))
        dep["metadata"]["ownerReferences"][0]["uid"] = "different"
        self.kube.mutations.clear()
        self.op.once()
        self.assertEqual(self.kube.cr["status"]["reason"], "WORKLOAD_OWNERSHIP_CONFLICT")
        self.assertFalse(self.kube.mutations)

    def test_wrong_pinned_snapshot_rejected(self):
        self.kube.cr["spec"]["snapshot"] = "b" * 64
        self.op.once()
        self.assertEqual(self.kube.cr["status"]["reason"], "PLAN_IDENTITY_MISMATCH")
        self.assertFalse(self.kube.mutations)

    def test_compiler_no_medical_data_no_privileges(self):
        dep = deployment(SPEC, "demo-001", "a", "a"*64, CATALOG["reference"], ENDPOINT, NS)
        pod = dep["spec"]["template"]["spec"]
        c = pod["containers"][0]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertFalse(c["securityContext"]["allowPrivilegeEscalation"])
        self.assertTrue(c["securityContext"]["readOnlyRootFilesystem"])
        self.assertEqual(c["securityContext"]["capabilities"]["drop"], ["ALL"])
        self.assertEqual(pod["volumes"][1]["secret"]["secretName"], credential_name("demo-001", "a"))
        self.assertEqual({v["name"] for v in c["env"]}, {"TWIN_ENDPOINT", "TWIN_ID", "TWIN_NODE", "TWIN_SNAPSHOT", "TWIN_NODE_TOKEN_FILE"})
        self.assertNotIn("hostPath", json.dumps(pod))

    def test_renderer_namespace_rbac_and_no_secret_values(self):
        items = render(CONFIG)["items"]
        role = next(r for r in items if r["kind"] == "Role")
        self.assertFalse(any(r["kind"] in {"Secret", "ClusterRole", "ClusterRoleBinding", "PersistentVolumeClaim", "Ingress"}
                             for r in items))
        self.assertEqual({s for r in role["rules"] for s in r["resources"]},
                         {"temporaltwins", "temporaltwins/status", "deployments"})
        self.assertTrue(any(r["kind"] == "CustomResourceDefinition" for r in items))
        self.assertTrue(all(r["spec"]["type"] == "ClusterIP" for r in items if r["kind"] == "Service"))
        ns = next(r for r in items if r["kind"] == "Namespace")
        self.assertEqual(ns["metadata"]["labels"]["pod-security.kubernetes.io/enforce"], "restricted")
        self.assertEqual([r["kind"] for r in render(CONFIG, "namespace")["items"]], ["Namespace"])
        self.assertFalse(any(r["kind"] == "Deployment" for r in render(CONFIG, "bootstrap")["items"]))
        for config in ({}, {**CONFIG, "namespace": "default"}, {**CONFIG, "kube_api_cidrs": ["0.0.0.0/0"]}):
            with self.assertRaises(ValueError):
                render(config)
