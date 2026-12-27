"""V3 cutover tests: real Git lineage, source fence, archive and native staging."""
import copy
from dataclasses import asdict
import json
from contextlib import closing
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from nginx_qa.checkpoint_store import append_managed, canonical, externalize_managed
from nginx_qa.managed_runtime_v3 import (
    RuntimeStore, _project_state, digest, export_legacy, file_digest, read_json, validate_state,
)
from nginx_qa.native_supervisor import SupervisorRejected, SupervisorUnavailable
from tests import test_managed_import as legacy

ROOT = Path(__file__).resolve().parents[1]
APPROVAL = dict(writers_stopped=True, git_history_reviewed=True)
POLICY = dict(job="pool-v3", cpu_percent=50, memory_bytes=268435456,
              process_count=32, wall_time_seconds=120, max_attempts=3, port=18080,
              health_path="/health", startup_seconds=60, backoff_seconds=0)


def checkpoint(store, project, sprint, recorded_at="2026-12-27T12:00:00Z"):
    with store._transaction() as c:
        state = json.loads(c.execute("SELECT state_json FROM managed_sprints WHERE project_id=? AND sprint_id=?",
                                     (project, sprint)).fetchone()[0])
        externalize_managed(c, project, sprint, state)
        append_managed(c, project, sprint, state, recorded_at=recorded_at, scope_requests=[])
        c.execute("UPDATE managed_sprints SET state_json=? WHERE project_id=? AND sprint_id=?",
                  (canonical(state), project, sprint))


class ActualLegacyCutoverTests(legacy.ManagedImportFixture):
    def activate(self):
        importer = self.importer()
        result = importer.start(self.project_id, self.request)
        sprint = result.response["sprint_id"]
        checkpoint(importer.store, self.project_id, sprint)
        return importer, sprint

    def test_real_v2_cutover_history_lease_fence_and_idempotency(self):
        importer, sprint = self.activate()
        before = importer.store.runtime_state(self.project_id, sprint)
        assignment = before["assignments"][0]
        workspace = before["workspaces"][0]
        worktree = Path(workspace["expected_root"])
        self.git("config", "user.name", "Migrator", cwd=worktree)
        self.git("config", "user.email", "migrator@example.invalid", cwd=worktree)
        (worktree / "change.txt").write_text("committed work in progress\n")
        self.git("add", "change.txt", cwd=worktree)
        self.git("commit", "-m", "work in progress", cwd=worktree)
        head = self.git("rev-parse", "HEAD", cwd=worktree)
        package = self.base / "package"
        with self.assertRaises(ValueError):
            export_legacy(importer.store.database_path, package, {}, writers_stopped=True)
        result = export_legacy(importer.store.database_path, package, {}, **APPROVAL)
        self.assertEqual(result["sprints"], 1)
        # Source DB cannot be mutated by upgraded or older binaries.
        with self.assertRaises(RuntimeError):
            importer.store.mutate_runtime_state(self.project_id, sprint, lambda s, c: None)
        with closing(sqlite3.connect(importer.store.database_path)) as c:
            with self.assertRaises(sqlite3.IntegrityError):
                c.execute("UPDATE branch_leases SET status='released'")
        target = RuntimeStore(self.base / "target", self.base / "artifacts")
        self.assertEqual(target.import_package(package), {"imported": 1, "replay": False})
        self.assertEqual(target.import_package(package), {"imported": 0, "replay": True})
        state = target.state(self.project_id, sprint)["state"]
        self.assertEqual(state["assignments"][0]["assignment_id"], assignment["assignment_id"])
        self.assertEqual(state["branch_leases"][0]["lease_id"], before["branch_leases"][0]["lease_id"])
        self.assertEqual(state["workspaces"][0]["head"], head)
        self.assertEqual(state["checkpoint_count"], 1)
        with target.connect() as c:
            history = json.loads(c.execute("SELECT record_json FROM checkpoints").fetchone()[0])
        self.assertEqual(history, before["execution_audit"]["checkpoints"][0])
        generation = target.enqueue(self.project_id, sprint, assignment["assignment_id"], POLICY)["generation"]
        self.assertTrue(generation.startswith("v3-"))
        self.assertEqual(target.state(self.project_id, sprint)["execution"][0]["phase"], "ready")
        with self.assertRaises(ValueError):
            target.enqueue(self.project_id, sprint, assignment["assignment_id"], POLICY)

        spec = target.state(self.project_id, sprint)["state"]["native_attempts"][0]
        receipt = {k: spec[k] for k in ("generation", "project", "sprint", "assignment", "process",
                                         "artifact", "git_head", "git_branch", "git_cwd")}
        prepared = {**receipt, "phase": "prepared", "checkpoint_sequence": 1,
                    "checkpoints": [{"seq": 1, "phase": "prepared"}]}
        from unittest.mock import Mock
        adapter = Mock()
        adapter.prepare.return_value = prepared
        adapter.launch_prepared.side_effect = SupervisorRejected("no_capacity")
        target.dispatch_once(adapter)
        self.assertEqual(target.state(self.project_id, sprint)["execution"][0]["phase"], "prepared")
        with target.connect() as c:
            c.execute("UPDATE attempts SET next_at=0")
        adapter.reconcile.return_value = prepared
        adapter.launch_prepared.side_effect = SupervisorUnavailable("reply lost")
        target.dispatch_once(adapter)
        with target.connect() as c:
            c.execute("UPDATE attempts SET next_at=0")
        adapter.reconcile.side_effect = SupervisorRejected("unknown_run")
        target.dispatch_once(adapter)
        self.assertEqual(target.state(self.project_id, sprint)["execution"][0]["phase"], "uncertain")
        adapter.prepare.assert_called_once()
        with target.connect() as c:
            self.assertEqual(c.execute("SELECT count(*) FROM native_checkpoints").fetchone()[0], 1)

    def test_dirty_source_and_tampered_checkpoint_abort(self):
        importer, sprint = self.activate()
        worktree = Path(importer.store.runtime_state(self.project_id, sprint)["workspaces"][0]["expected_root"])
        (worktree / "private.env").write_text("secret")
        package = self.base / "package"
        with self.assertRaisesRegex(ValueError, "dirty"):
            export_legacy(importer.store.database_path, package, {}, **APPROVAL)
        self.assertFalse(package.exists())
        (worktree / "private.env").unlink()
        export_legacy(importer.store.database_path, package, {}, **APPROVAL)
        check = next(package.glob("*.checkpoints.jsonl"))
        check.write_text(check.read_text() + "{}\n")
        target = RuntimeStore(self.base / "target", self.base / "artifacts")
        with self.assertRaisesRegex(ValueError, "archive corrupt"):
            target.import_package(package)
        with target.connect() as c:
            self.assertEqual(c.execute("SELECT count(*) FROM sprints").fetchone()[0], 0)


class ProjectionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "source"
        self.repo.mkdir()
        self.git("init", "-b", "main", cwd=self.repo)
        self.git("config", "user.name", "Native Test", cwd=self.repo)
        self.git("config", "user.email", "native@example.invalid", cwd=self.repo)
        (self.repo / "service.py").write_text("print('managed')\n")
        self.git("add", ".", cwd=self.repo)
        self.git("commit", "-m", "base", cwd=self.repo)
        self.head = self.git("rev-parse", "HEAD", cwd=self.repo)
        self.managed = self.root / "managed"
        self.managed.mkdir()
        self.worktree = self.managed / "assignment"
        self.git("worktree", "add", "-b", "agent/build", str(self.worktree), cwd=self.repo)
        self.artifacts = self.root / "artifacts"
        self.artifacts.mkdir()

    @staticmethod
    def git(*args, cwd):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True,
                                       stderr=subprocess.STDOUT).strip()

    def fixture(self):
        process = {"process_id": "old-process", "assignment_id": "assignment", "workspace_id": "workspace",
                   "state": "STOPPED", "pid": 93456, "command_redacted": ["C:/bin/worker.exe", "run"],
                   "environment_redacted": {}, "cwd": str(self.worktree), "port_lease_id": "old-port",
                   "resource_limits": {k: POLICY[k] for k in ("cpu_percent", "memory_bytes", "process_count", "wall_time_seconds")},
                   "health_endpoint": {"host": "127.0.0.1", "port": 19001, "path": "/old"},
                   "restart_policy": "on_failure", "max_restart_attempts": 2, "restart_attempt": 0,
                   "restart_backoff_seconds": 0}
        state = {"schema_version": 2, "identity": {"project_id": "project"}, "sprint_id": "sprint",
                 "status": "active", "runtime_config": {"managed_root": str(self.managed)},
                 "assignments": [{"assignment_id": "assignment", "node_id": "node", "occurrence_id": "occ",
                                  "status": "active", "workspace_id": "workspace", "branch_lease_id": "lease",
                                  "source_commit": self.head, "initial_head_commit": self.head}],
                 "active_assignment_ids": ["assignment"], "integration_workspaces": [],
                 "workspaces": [{"workspace_id": "workspace", "assignment_id": "assignment",
                                 "source_commit": self.head, "initial_head_commit": self.head, "assigned_branch": "agent/build",
                                 "actual_git_toplevel": str(self.worktree), "expected_root": str(self.worktree),
                                 "actual_git_dir": self.git("rev-parse", "--absolute-git-dir", cwd=self.worktree)}],
                 "branch_leases": [{"lease_id": "lease", "assignment_id": "assignment", "branch": "agent/build",
                                    "source_commit": self.head, "initial_head_commit": self.head, "mode": "write",
                                    "status": "active", "mirror_storage_key": "mirror-"+"a"*64,
                                    "acquired_at": "2026-12-27T12:00:00Z", "released_at": None}],
                 "processes": [process], "port_leases": [{"lease_id": "old-port", "status": "released",
                                                          "process_id": "old-process", "port": 19001}]}
        mapping = {"old-process": {"job": "pool-v3", "legacy_command": process["command_redacted"],
                                   "port": 18080, "health_path": "/health", "startup_seconds": 60}}
        return state, mapping

    def projected(self):
        state, mapping = self.fixture()
        v3, used = _project_state(state, mapping, self.artifacts)
        self.assertEqual(used, {"old-process"})
        v3.update(archive_sha256="0"*64, checkpoints_sha256="0"*64, checkpoint_count=0)
        return validate_state(v3)

    def test_native_state_contains_no_host_capabilities(self):
        v3 = self.projected()
        encoded = canonical(v3)
        for forbidden in ("93456", "19001", "C:/bin", "old-port", "old-process", str(self.managed),
                          "environment_redacted", "command_redacted", "network_namespace_id"):
            self.assertNotIn(forbidden, encoded)
        spec = v3["native_attempts"][0]
        self.assertEqual(spec["port"], 18080)
        self.assertTrue(spec["process"].startswith("native-"))
        for changes in ({"pid": 93456}, {"environment": {"TOKEN": "secret"}}, {"git_cwd": "../escape"},
                        {"git_branch": "different"}, {"artifact": "0"*64}):
            broken = copy.deepcopy(v3)
            broken["native_attempts"][0].update(changes)
            with self.assertRaises(ValueError):
                validate_state(broken)

    def test_live_host_secret_and_host_port_rejected(self):
        for field, value in (("state", "HEALTHY"), ("environment_redacted", {"SECRET": {"secret_ref": "env:OLD"}})):
            s, m = self.fixture()
            s["processes"][0][field] = value
            with self.assertRaises(ValueError):
                _project_state(s, m, self.artifacts)
        s, m = self.fixture()
        m["old-process"]["port"] = 19001
        with self.assertRaises(ValueError):
            _project_state(s, m, self.artifacts)

    @unittest.skipUnless(os.name == "posix" and shutil.which("g++"), "C++ Git staging requires Linux")
    def test_real_cpp_stages_verified_worktree_and_preserves_retry_changes(self):
        v3 = self.projected()
        w = v3["workspaces"][0]
        binary = self.root / "probe"
        subprocess.run(["g++", "-std=c++17", "-Wall", "-Wextra", "-Werror", "-pedantic", "-O2",
                        str(ROOT / "tests/native_v3_workspace_probe.cpp"), "-o", str(binary)], check=True)
        work = self.root / "isolated"
        work.mkdir()
        env = {**os.environ, "NGINX_QA_MANAGED_ARTIFACT_ROOT": str(self.artifacts)}
        cmd = [str(binary), str(work), "generation", w["artifact"], w["head"], w["native_branch"], w["cwd"], "service.py"]
        subprocess.run(cmd, env=env, check=True)
        repo = work / "generation" / "repo"
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=repo), self.head)
        self.assertEqual(self.git("branch", "--show-current", cwd=repo), "agent/build")
        self.assertEqual(self.git("remote", cwd=repo), "")
        (repo / "worker-progress").write_text("not reset")
        subprocess.run(cmd, env=env, check=True)
        self.assertEqual((repo / "worker-progress").read_text(), "not reset")
        self.git("config","user.name","Native Test",cwd=repo)
        self.git("config","user.email","native@example.invalid",cwd=repo)
        self.git("add","worker-progress",cwd=repo)
        self.git("commit","-m","native result",cwd=repo)
        result_gate=self.root/"result-gate"
        result_gate.mkdir()
        subprocess.run(cmd,env={**env,"NGINX_QA_MANAGED_RESULT_ROOT":str(result_gate)},check=True)
        from nginx_qa.managed_v3_publication import bundle_repo
        with bundle_repo(result_gate/"generation.bundle") as (bare,head):
            self.assertEqual(head,self.git("rev-parse","HEAD",cwd=repo))
            self.assertEqual(self.git("show",head+":worker-progress",cwd=bare),"not reset")
        bundle = self.artifacts / (w["artifact"] + ".bundle")
        with bundle.open("ab") as f:
            f.write(b"corrupt")
        bad = cmd.copy()
        bad[2] = "another-generation"
        self.assertNotEqual(subprocess.run(bad, env=env).returncode, 0)
        self.assertFalse((work / "another-generation" / "repo").exists())


if __name__ == "__main__":
    unittest.main()
