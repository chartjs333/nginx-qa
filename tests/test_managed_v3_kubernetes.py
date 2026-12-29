"""Deployment contracts and non-root projected-input preparation."""
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from contextlib import nullcontext
from unittest.mock import Mock
from types import SimpleNamespace

from nginx_qa.managed_v3_kube import check_artifact_root, prepare, MAX_FILE, pinned_ready
from tools.render_managed_kubernetes import render, validate, LABEL, PART, COMPONENT

BASE = {"database_cidrs": ["192.0.2.1/32"]}
GATEWAY = (Path(__file__).resolve().parents[1] / "deploy/cluster/nginx.conf").read_text(encoding="utf-8")


def items(**options):
    return render({**BASE, **options}, GATEWAY)["items"]


def objects(kind, **options):
    return {r["metadata"]["name"]: r for r in items(**options) if r["kind"] == kind}


class DeploymentTests(unittest.TestCase):
    def test_default_is_opt_in_and_deterministic(self):
        self.assertEqual(items(), items())
        self.assertEqual(set(objects("Deployment")), {"qa-v3-agent", "qa-v3-controller"})
        self.assertEqual(set(objects("Service")), {"qa-v3-agent"})
        self.assertEqual(objects("ConfigMap")["qa-v3-gateway-config"]["data"]["nginx.conf"], GATEWAY)
        self.assertFalse(set(r["kind"] for r in items()) & {"PersistentVolume", "PersistentVolumeClaim", "Secret", "Role", "RoleBinding", "Job", "Ingress"})

    def test_all_pods_are_restricted(self):
        enabled = dict(intake_secret="intake", publisher_secret="publication")
        ns = objects("Namespace")["nginx-qa"]
        self.assertEqual(ns["metadata"]["labels"]["pod-security.kubernetes.io/enforce"], "restricted")
        self.assertFalse(objects("ServiceAccount")["qa-v3-control"]["automountServiceAccountToken"])
        for dep in objects("Deployment", **enabled).values():
            pod = dep["spec"]["template"]["spec"]
            self.assertFalse(pod["automountServiceAccountToken"])
            self.assertFalse(pod["enableServiceLinks"])
            self.assertNotIn("fsGroup", pod["securityContext"])
            self.assertFalse(any("hostPath" in v for v in pod["volumes"]))
            self.assertFalse(any(pod.get(k) for k in ("hostPID", "hostIPC", "hostNetwork")))
            for c in pod["initContainers"] + pod["containers"]:
                ctx = c["securityContext"]
                self.assertEqual(ctx["runAsUser"], 10001)
                self.assertEqual(ctx["capabilities"], {"drop": ["ALL"]})
                self.assertFalse(ctx["allowPrivilegeEscalation"])
                self.assertTrue(ctx["readOnlyRootFilesystem"])
                self.assertEqual(ctx["seccompProfile"]["type"], "RuntimeDefault")
                self.assertIn("ephemeral-storage", c["resources"]["limits"])

    def test_secrets_socket_and_artifacts_are_segregated(self):
        pod = objects("Deployment")["qa-v3-agent"]["spec"]["template"]["spec"]
        agent, gateway = pod["containers"]
        self.assertEqual({m["mountPath"] for m in gateway["volumeMounts"]}, {"/tmp", "/agent-control", "/etc/nginx/nginx.conf"})
        self.assertTrue(next(m for m in gateway["volumeMounts"] if m["mountPath"] == "/agent-control")["readOnly"])
        self.assertEqual(gateway["readinessProbe"]["httpGet"]["path"], "/healthz")
        self.assertIn("/cluster-config", {m["mountPath"] for m in agent["volumeMounts"]})
        for c in pod["containers"]:
            self.assertFalse(any(m["name"] in {"authority", "agent-auth", "workflow"} for m in c["volumeMounts"]))
        init = pod["initContainers"][0]
        self.assertIn("--check-artifacts", init["args"])
        self.assertTrue(next(m for m in init["volumeMounts"] if m["name"] == "artifacts")["readOnly"])

    def test_explicit_bootstrap_is_single_job(self):
        boot = render(BASE, GATEWAY, phase="bootstrap")["items"]
        jobs = [r for r in boot if r["kind"] == "Job"]
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["spec"]["backoffLimit"], 0)
        self.assertEqual(jobs[0]["spec"]["template"]["spec"]["containers"][0]["args"], ["cluster-init"])
        self.assertNotIn("Deployment", {r["kind"] for r in boot})
        self.assertEqual([r["kind"] for r in render(BASE, GATEWAY, phase="namespace")["items"]], ["Namespace"])

    def test_optional_services_and_credential_references(self):
        deps = objects("Deployment", intake_secret="intake", publisher_secret="publisher",
                       intake_files=["known_hosts"], publisher_files=["token"],
                       intake_env={"QA_GIT_MAIN": {"secret": "credentials", "key": "git"}})
        intake = deps["qa-v3-intake"]["spec"]["template"]["spec"]
        pub = deps["qa-v3-publisher"]["spec"]["template"]["spec"]
        self.assertEqual(intake["containers"][0]["env"][-1]["valueFrom"]["secretKeyRef"]["name"], "credentials")
        self.assertTrue(next(m for m in pub["containers"][0]["volumeMounts"] if m["name"] == "artifacts")["readOnly"])
        plan = json.loads(intake["initContainers"][0]["args"][-1])
        self.assertIn(["intake-config", "known_hosts", "intake-config", False], plan["files"])
        self.assertIn(["intake-config", "bot-token", "intake-config", True], plan["files"])

    def test_network_policy_and_no_public_service(self):
        policies = objects("NetworkPolicy", git_egress_cidrs=["203.0.113.0/24"], ingress_namespaces=["edge"])
        denial = policies["qa-v3-default-deny"]["spec"]
        self.assertEqual((denial["podSelector"], denial["ingress"], denial["egress"]), ({}, [], []))
        db = policies["qa-v3-database"]["spec"]["egress"][0]
        self.assertEqual(db["to"], [{"ipBlock": {"cidr": "192.0.2.1/32"}}])
        self.assertEqual(db["ports"], [{"protocol": "TCP", "port": 5432}])
        roles = policies["qa-v3-git-egress"]["spec"]["podSelector"]["matchExpressions"][0]["values"]
        self.assertEqual(set(roles), {"publisher", "intake"})
        for svc in objects("Service", intake_secret="intake").values():
            self.assertEqual(svc["spec"]["type"], "ClusterIP")
            self.assertNotIn("externalIPs", svc["spec"])

    def test_placement_pdb_and_updates(self):
        for name, dep in objects("Deployment", require_distinct_hosts=True).items():
            spec = dep["spec"]
            self.assertEqual(spec["strategy"]["rollingUpdate"], {"maxUnavailable": 1, "maxSurge": 0})
            self.assertIn("requiredDuringSchedulingIgnoredDuringExecution", spec["template"]["spec"]["affinity"]["podAntiAffinity"])
            self.assertEqual(spec["selector"]["matchLabels"], spec["template"]["metadata"]["labels"])
            self.assertEqual(spec["selector"], objects("PodDisruptionBudget")[name]["spec"]["selector"])
        self.assertNotIn("qa-v3-agent", objects("PodDisruptionBudget", replicas={"agent": 1}))

    def test_invalid_configuration_rejected(self):
        for raw in ({}, {"database_cidrs": ["0.0.0.0/0"]}, {**BASE, "namespace": "default"},
                    {**BASE, "server_image": "image:latest"}, {**BASE, "replicas": {"agent": 0}},
                    {**BASE, "artifact_quota_bytes": 1}, {**BASE, "password": "no"},
                    {**BASE, "intake_files": ["../secret"]}, {**BASE, "intake_files": ["token"]},
                    {**BASE, "intake_secret": "intake", "intake_env": {"OPENAI_API_KEY": {"secret": "key", "key": "key"}}}):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                validate(raw)


class ReadinessTests(unittest.TestCase):
    def test_policy_probe_is_read_only_and_never_uses_writer_lock(self):
        authority = Mock()
        raw = Mock()
        authority.raw.return_value = nullcontext(raw)
        raw.transaction.return_value = nullcontext()
        raw.execute.return_value.fetchone.return_value = ("digest",)
        self.assertTrue(pinned_ready(authority, (("workflow", "digest"),)))
        authority.connect.assert_not_called()
        authority.check.assert_called_once_with(raw)
        self.assertIn("READ ONLY", raw.execute.call_args_list[0].args[0])

    def test_missing_or_stale_policy_prevents_readiness(self):
        for row in (None, ("stale",)):
            authority = Mock()
            raw = Mock()
            authority.raw.return_value = nullcontext(raw)
            raw.transaction.return_value = nullcontext()
            raw.execute.return_value.fetchone.return_value = row
            self.assertFalse(pinned_ready(authority, (("workflow", "expected"),)))
            authority.connect.assert_not_called()


@unittest.skipUnless(os.name == "posix", "POSIX projected volume and permission semantics")
class PreparationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.src = self.root / "inputs" / "authority"
        self.src.mkdir(parents=True)
        self.out = self.root / "out"
        self.out.mkdir()
        self.plan = {"dirs": ["cluster-config"], "files": [["authority", "dsn", "cluster-config", False]]}

    def run_prepare(self):
        prepare(self.plan, inputs=self.src.parent, output=self.out)

    def test_projected_file_materialization_and_atomic_retry(self):
        (self.src / "..data").mkdir()
        (self.src / "..data" / "dsn").write_bytes(b"private input")
        (self.src / "dsn").symlink_to("..data/dsn")
        self.run_prepare()
        dst = self.out / "cluster-config" / "dsn"
        self.assertFalse(dst.is_symlink())
        self.assertEqual(dst.read_bytes(), b"private input")
        self.assertEqual(stat.S_IMODE(dst.stat().st_mode), 0o400)
        self.assertEqual(stat.S_IMODE(dst.parent.stat().st_mode), 0o700)
        (self.src / "..data" / "dsn").write_bytes(b"replacement")
        self.run_prepare()
        self.assertEqual(dst.read_bytes(), b"replacement")

    def test_missing_optional_removed_on_retry(self):
        (self.src / "dsn").write_text("dsn")
        token = self.src / "token"
        token.write_text("key")
        self.plan["files"].append(["authority", "token", "cluster-config", True])
        self.run_prepare()
        token.unlink()
        self.run_prepare()
        self.assertFalse((self.out / "cluster-config" / "token").exists())

    def test_missing_required_and_oversized_fail_closed(self):
        with self.assertRaises(ValueError):
            self.run_prepare()
        (self.src / "dsn").write_bytes(b"a" * (MAX_FILE + 1))
        with self.assertRaises(ValueError):
            self.run_prepare()

    def test_symlink_directory_traversal_and_duplicate_rejected(self):
        (self.out / "cluster-config").symlink_to(self.src, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.run_prepare()
        self.plan["dirs"] = ["../outside"]
        with self.assertRaises(ValueError):
            self.run_prepare()
        self.plan["dirs"] = [["cluster-config"]]
        with self.assertRaises(ValueError):
            self.run_prepare()

    def test_artifact_permissions_checked_without_mutation(self):
        for mode, uid, gid, allowed in ((stat.S_IFDIR | 0o770, 0, 10001, True),
                                         (stat.S_IFDIR | 0o777, 0, 10001, False),
                                         (stat.S_IFDIR | 0o770, 10001, 10001, False),
                                         (stat.S_IFLNK | 0o770, 0, 10001, False)):
            mock_path = SimpleNamespace(lstat=lambda: SimpleNamespace(st_mode=mode, st_uid=uid, st_gid=gid))
            if allowed:
                check_artifact_root(mock_path)
            else:
                with self.assertRaises(ValueError):
                    check_artifact_root(mock_path)
