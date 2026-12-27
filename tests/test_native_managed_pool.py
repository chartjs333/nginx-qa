"""Test the native bounded placement journal, migration adapter, and API."""
import json
import os
from pathlib import Path
import select
import shutil
import subprocess
import tempfile
import time
import unittest
from dataclasses import asdict, replace
from types import SimpleNamespace
from unittest.mock import patch

from nginx_qa.native_managed_pool import (
    ManagedAttempt, NativeManagedProcessAdapter, export_stopped_host_attempt,
)
from nginx_qa.native_supervisor import SupervisorUnavailable

ROOT = Path(__file__).resolve().parents[1]


def attempt(generation="gen-a", assignment="assignment-a", process="process-a", **changes):
    return replace(ManagedAttempt(
        generation, "project", "sprint", assignment, process, "probe", 100,
        536870912, 64, 60, 3, 18080, "/health", 5, 1,
    ), **changes)


class AdapterTests(unittest.TestCase):
    def test_validates_only_ids_and_literal_policy(self):
        self.assertEqual(len(attempt().wire().split()), 15)
        for changes in ({"job": "/bin/sh"}, {"generation": "x\nstop"}, {"health_path": "//host"},
                        {"memory_bytes": True}, {"port": 80}, {"cpu_percent": 0}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                attempt(**changes).wire()
        with self.assertRaises(SupervisorUnavailable):
            NativeManagedProcessAdapter("/missing/pool.sock").pool_status()

    def test_frozen_host_export_requires_quiescence_and_explicit_workspace(self):
        p = {
            "state": "STOPPED", "process_id": "old-process", "assignment_id": "assignment",
            "command_redacted": ["C:/trusted/worker.exe", "--mode", "qa"], "environment_redacted": {},
            "resource_limits": {"cpu_percent": 50, "memory_bytes": 268435456,
                                "process_count": 32, "wall_time_seconds": 90},
            "health_endpoint": {"host": "127.0.0.1", "port": 19001, "path": "/health"},
            "restart_policy": "on_failure", "max_restart_attempts": 3, "restart_attempt": 1,
            "restart_backoff_seconds": 2,
        }
        ctx = SimpleNamespace(project_id="project", sprint_id="sprint", process=p,
                              lease={"status": "released", "process_id": "old-process", "port": 19001},
                              runtime_state={"processes": [p]})
        kwargs = {"generation": "migration-g1", "job": "trusted-linux-probe",
                  "expected_legacy_command": p["command_redacted"], "isolated_workspace": True}
        spec = export_stopped_host_attempt(ctx, **kwargs)
        self.assertEqual(spec.assignment, "assignment")
        self.assertNotEqual(spec.process, p["process_id"])
        self.assertEqual(spec.max_attempts, 3)
        self.assertEqual(spec.port, 19001)
        for mod in ({"isolated_workspace": False}, {"expected_legacy_command": ["bad"]}):
            with self.assertRaises(ValueError):
                export_stopped_host_attempt(ctx, **{**kwargs, **mod})
        for field, value in (("state", "HEALTHY"), ("environment_redacted", {"SECRET": {"secret_ref": "env:X"}})):
            with patch.dict(p, {field: value}), self.assertRaises(ValueError):
                export_stopped_host_attempt(ctx, **kwargs)
        ctx.runtime_state["processes"].append({"assignment_id": "assignment", "state": "PREPARED"})
        with self.assertRaises(ValueError):
            export_stopped_host_attempt(ctx, **kwargs)

    def test_http_authorization_and_strict_payload(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from nginx_qa.native_managed_pool_http import router
        app = FastAPI()
        app.include_router(router)
        web = TestClient(app)
        path = "/api/v1/managed-supervisor/pool"
        token = "x" * 48
        headers = {"Authorization": "Bearer " + token}
        with patch.dict(os.environ, {"NGINX_QA_SUPERVISOR_TOKEN": token}), patch(
            "nginx_qa.native_managed_pool_http.NativeManagedProcessAdapter"
        ) as adapter:
            adapter.return_value.prepare.return_value = {"ok": True, "phase": "prepared"}
            self.assertEqual(web.post(path + "/prepare", json=asdict(attempt())).status_code, 401)
            self.assertEqual(web.post(path + "/prepare", headers=headers,
                                      json={**asdict(attempt()), "argv": ["/bin/sh"]}).status_code, 422)
            self.assertEqual(web.post(path + "/prepare", headers=headers,
                                      json={**asdict(attempt()), "memory_bytes": "536870912"}).status_code, 422)
            self.assertEqual(web.post(path + "/prepare", headers=headers,
                                      json=asdict(attempt())).status_code, 202)
            adapter.return_value.prepare.assert_called_once_with(attempt())


@unittest.skipUnless(os.name == "posix" and shutil.which("g++") and Path("/proc").exists(),
                     "Linux C++ compiler required")
class PoolJournalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory()
        cls.binary = Path(cls.build.name) / "managed-pool"
        subprocess.run(["g++", "-std=c++17", "-Wall", "-Wextra", "-Werror", "-pedantic", "-O2",
                        "-DSUPERVISOR_POOL_TEST", str(ROOT / "native/managed_pool.cpp"),
                        "-o", str(cls.binary)], check=True)

    @classmethod
    def tearDownClass(cls):
        cls.build.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.state = self.root / "state"
        self.slots = self.root / "executors"
        self.state.mkdir()
        self.slots.mkdir()
        for slot in ("slot-a", "slot-b"):
            (self.slots / slot).mkdir()
            self.worker(slot)
        self.env = {**os.environ, "POOL_TEST_ROOT": str(self.state),
                    "POOL_TEST_SOCKET": str(self.root / "sock"), "POOL_TEST_EXECUTORS": str(self.slots),
                    "POOL_TEST_FAKE": "1", "NGINX_QA_POOL_SLOTS": "slot-a,slot-b"}
        self.proc = None
        self.boot()

    def worker(self, slot, phase="idle", gen="-", job="-", pid=0, tries=0,
               exit_code=-1, health=False, reason="-", incarnation=None):
        a = slot == "slot-a"
        fields = [
            "v1", slot, phase, gen, job, pid, tries, exit_code, int(health),
            1700000000 if gen != "-" else 0, 1700000060 if gen != "-" else 0, reason,
            50000 if a else 100000, 100000, 268435456 if a else 536870912,
            32 if a else 64, int(gen != "-"), incarnation or ("a" if a else "b") * 32,
        ]
        path = self.slots / slot / "inspect"
        temp = path.with_suffix(".tmp")
        temp.write_text("\t".join(map(str, fields)) + "\n")
        temp.replace(path)

    def boot(self):
        self.proc = subprocess.Popen([str(self.binary), "--test-stdio"], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=self.env)
        self.call("pool")

    def end(self, hard=False):
        if self.proc:
            if self.proc.poll() is None:
                self.proc.kill() if hard else self.proc.terminate()
                self.proc.wait(5)
            self.proc.stdin.close()
            self.proc.stdout.close()
            self.proc.stderr.close()
            self.proc = None

    def tearDown(self):
        self.end()
        self.temp.cleanup()

    def call(self, cmd):
        self.proc.stdin.write((cmd + "\n").encode())
        self.proc.stdin.flush()
        if not select.select([self.proc.stdout], [], [], 5)[0]:
            raise AssertionError("native pool timed out")
        raw = self.proc.stdout.readline()
        if not raw:
            raise AssertionError(self.proc.stderr.read().decode())
        return json.loads(raw)

    def wait(self, gen, predicate, timeout=5):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            result = self.call("status " + gen)
            if predicate(result):
                return result
            time.sleep(.05)
        self.fail(f"state did not converge: {result}")

    def test_sticky_placement_and_capacity(self):
        a = attempt()
        b = attempt("gen-b", "assignment-b", "process-b", cpu_percent=100)
        c = attempt("gen-c", "assignment-c", "process-c")
        for s in (a, b, c):
            self.assertEqual(self.call("prepare " + s.wire())["phase"], "prepared")
        self.assertEqual(self.call("launch gen-a")["slot"], "slot-a")
        self.assertEqual(self.call("launch gen-b")["slot"], "slot-b")
        self.assertEqual(self.call("launch gen-c")["error"], "no_capacity")
        self.worker("slot-a", "running", "gen-a", "probe", pid=2, tries=1, health=True)
        self.worker("slot-b", "running", "gen-b", "probe", pid=2, tries=1, health=True)
        self.wait("gen-a", lambda r: r["phase"] == "healthy")
        self.wait("gen-b", lambda r: r["phase"] == "healthy")
        self.assertEqual(self.call("launch gen-a")["slot"], "slot-a")
        self.assertEqual(self.call("stop gen-a")["phase"], "stopping")
        self.worker("slot-a", "stopped", "gen-a", "probe", tries=1, reason="operator_stopped")
        self.wait("gen-a", lambda r: r["phase"] == "stopped")
        self.assertEqual(self.call("launch gen-c")["slot"], "slot-a")
        self.assertEqual(self.call("status gen-b")["phase"], "healthy")

    def test_coordinator_crash_replays_same_cas_and_owner(self):
        a = attempt()
        self.call("prepare " + a.wire())
        self.call("launch gen-a")
        # Contact intentionally drops every ACK. Persisted placement survives.
        self.end(hard=True)
        self.boot()
        self.assertEqual(self.call("launch gen-a")["slot"], "slot-a")
        lines = (self.slots / "slot-a" / "commands").read_text().splitlines()
        self.assertGreaterEqual(len(lines), 2)
        self.assertTrue(all(line == "managed-start - " + a.wire() for line in lines))
        self.assertFalse((self.slots / "slot-b" / "commands").exists())
        self.worker("slot-a", "running", "gen-a", "probe", pid=3, tries=1, health=True)
        self.wait("gen-a", lambda r: r["phase"] == "healthy")
        self.worker("slot-a", incarnation="c" * 32)
        uncertain = self.wait("gen-a", lambda r: r["phase"] == "uncertain")
        self.assertEqual(uncertain["reason"], "executor_identity_changed")
        self.assertEqual(self.call("launch gen-a")["slot"], "slot-a")
        self.assertFalse((self.slots / "slot-b" / "commands").exists())

    def test_cancellation_fences_lost_start_and_duplicate_process(self):
        a = attempt()
        self.call("prepare " + a.wire())
        self.call("launch gen-a")
        self.assertEqual(self.call("stop gen-a")["phase"], "stopping")
        self.assertIn("managed-cancel - " + a.wire(), (self.slots / "slot-a" / "commands").read_text())
        self.worker("slot-a", "stopped", "gen-a", "probe", reason="operator_stopped")
        r = self.wait("gen-a", lambda r: r["phase"] == "stopped")
        self.assertGreaterEqual(r["checkpoint_sequence"], 3)
        self.assertEqual(self.call("launch gen-a")["phase"], "stopped")
        conflict = replace(a, generation="gen-other")
        self.assertEqual(self.call("prepare " + conflict.wire())["error"], "process_conflict")
        self.assertEqual(self.call("prepare " + replace(a, job="other").wire())["error"], "generation_conflict")

    def test_limits_and_assignment_exclusion(self):
        low = attempt("too-small", "small", "small", cpu_percent=10)
        self.call("prepare " + low.wire())
        self.assertEqual(self.call("launch too-small")["error"], "no_compatible_executor")
        a = attempt()
        self.call("prepare " + a.wire())
        self.call("launch gen-a")
        second = attempt("gen-b", "assignment-a", "new-process")
        self.call("prepare " + second.wire())
        self.assertEqual(self.call("launch gen-b")["error"], "assignment_busy")

    def test_singleton_and_omitted_slot_fail_closed(self):
        result = subprocess.run([str(self.binary), "--test-stdio"], env=self.env,
                                capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        a = attempt()
        self.call("prepare " + a.wire())
        self.call("launch gen-a")
        self.end()
        result = subprocess.run([str(self.binary), "--test-stdio"],
                                env={**self.env, "NGINX_QA_POOL_SLOTS": "slot-b"},
                                capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"omitted an owned slot", result.stderr)


if __name__ == "__main__":
    unittest.main()
