"""Native state-machine/IPC tests; real cgroups and PID namespaces are qualified in CI."""
import concurrent.futures
import json
import select
import socket
import threading
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from nginx_qa import native_supervisor as client

ROOT = Path(__file__).resolve().parents[1]


class NativeClientTests(unittest.TestCase):
    def test_no_arbitrary_commands(self):
        for kwargs in (
            dict(operation="exec"),
            dict(operation="start", job="/bin/sh", generation="g", previous="-"),
            dict(operation="start", job="probe", generation="g\nstop", previous="-"),
            dict(operation="start", job="probe", generation="-", previous="-"),
            dict(operation="stop", generation="foo bar"),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                client.request(**kwargs)

    def test_unavailable(self):
        with self.assertRaises(client.SupervisorUnavailable):
            client.request("status", socket_path="/no-such-supervisor-control/socket")

    def test_http_operator_auth_and_validation(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from nginx_qa.native_supervisor_http import router
        app = FastAPI()
        app.include_router(router)
        web = TestClient(app)
        base = "/api/v1/managed-supervisor"
        token = "a" * 48
        headers = {"Authorization": "Bearer " + token}
        with patch.dict(os.environ, {"NGINX_QA_SUPERVISOR_TOKEN": ""}):
            self.assertEqual(web.get(base + "/status").status_code, 503)
        with patch.dict(os.environ, {"NGINX_QA_SUPERVISOR_TOKEN": token}), patch(
            "nginx_qa.native_supervisor_http.request", return_value={"ok": True, "phase": "pending"}
        ) as call:
            self.assertEqual(web.get(base + "/status").status_code, 401)
            self.assertEqual(web.get(base + "/status", headers=headers).status_code, 200)
            self.assertEqual(web.post(base + "/start", headers=headers, json={
                "job": "probe", "generation": "g", "previous": "-", "argv": ["/bin/sh"],
            }).status_code, 422)
            self.assertEqual(web.post(base + "/start", headers=headers, json={
                "job": "probe", "generation": "g", "previous": "-",
            }).status_code, 202)
            call.assert_called_with("start", job="probe", generation="g", previous="-")


@unittest.skipUnless(os.name == "posix" and shutil.which("g++") and Path("/proc").exists(),
                     "Linux C++ compiler required; Docker CI verifies real cgroups")
class NativeStateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory()
        cls.binary = Path(cls.build.name) / "supervisor"
        subprocess.run(["g++", "-std=c++17", "-DSUPERVISOR_TEST", "-Wall", "-Wextra", "-Werror",
                        "-pedantic", "-O2", str(ROOT / "native/managed_supervisor.cpp"),
                        "-o", str(cls.binary)], check=True)

    @classmethod
    def tearDownClass(cls):
        cls.build.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.state = self.root / "state"
        self.socket = self.root / "sock"
        self.jobs = self.root / "jobs"
        self.work = self.root / "work"
        self.cgroup = self.root / "cg"
        for p in (self.state, self.jobs, self.work, self.cgroup):
            p.mkdir()
        for filename, value in {
            "cpu.max": "50000 100000", "memory.max": "268435456", "memory.swap.max": "0",
            "pids.max": "64", "memory.current": "1234",
        }.items():
            (self.cgroup / filename).write_text(value + "\n")
        self.manifest = self.root / "jobs.tsv"
        for name, script in {
            "hold": "#!/bin/sh\nwhile :; do sleep 0.1; done\n",
            "fail": "#!/bin/sh\nexit 7\n",
            "ok": "#!/bin/sh\nexit 0\n",
        }.items():
            path = self.jobs / name
            path.write_text(script)
            path.chmod(0o755)
        self.manifest.write_text("".join(f"{name}\t3\t{self.jobs / name}\n" for name in ("hold", "fail", "ok")))
        self.env = {**os.environ, "SUPERVISOR_TEST_STATE": str(self.state),
                    "SUPERVISOR_TEST_SOCKET": str(self.socket), "SUPERVISOR_TEST_WORK": str(self.work),
                    "SUPERVISOR_TEST_MANIFEST": str(self.manifest), "SUPERVISOR_TEST_JOBS": str(self.jobs),
                    "SUPERVISOR_TEST_CGROUP": str(self.cgroup), "NGINX_QA_SUPERVISOR_CPUS": "0.5",
                    "NGINX_QA_SUPERVISOR_MEMORY_BYTES": "268435456", "NGINX_QA_SUPERVISOR_PIDS": "64"}
        self.process = None
        self.pipe_lock = threading.Lock()
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM):
                pass
            self.stdio = False
        except OSError:
            # Restricted build sandboxes can disallow every socket syscall.
            # Same state machine, test-only stdio transport; Docker tests real IPC.
            self.stdio = True

    def tearDown(self):
        if self.process:
            if self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(5)
            self.process.stderr.close()
            if self.stdio:
                self.process.stdin.close()
                self.process.stdout.close()
        self.temp.cleanup()

    def boot(self):
        if self.process:
            self.process.wait(5)
            self.process.stderr.close()
            if self.stdio:
                self.process.stdin.close()
                self.process.stdout.close()
        args = [str(self.binary)] + (["--test-stdio"] if self.stdio else [])
        self.process = subprocess.Popen(args, env=self.env, stderr=subprocess.PIPE,
                                        stdin=subprocess.PIPE if self.stdio else None,
                                        stdout=subprocess.PIPE if self.stdio else None)
        return self.wait(lambda s: True)

    def call(self, op, **kwargs):
        if not self.stdio:
            return client.request(op, socket_path=self.socket, **kwargs)
        if op == "status":
            command = "status"
        elif op == "start":
            command = f"start {kwargs['job']} {kwargs['generation']} {kwargs['previous']}"
        else:
            command = f"stop {kwargs['generation']}"
        with self.pipe_lock:
            try:
                self.process.stdin.write((command + "\n").encode())
                self.process.stdin.flush()
                if not select.select([self.process.stdout], [], [], 2)[0]:
                    raise client.SupervisorUnavailable("test pipe timeout")
                reply = json.loads(self.process.stdout.readline())
            except (OSError, ValueError) as exc:
                raise client.SupervisorUnavailable("test pipe unavailable") from exc
        if not reply["ok"]:
            raise client.SupervisorRejected(reply["error"])
        return reply

    def wait(self, predicate, timeout=8):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                state = self.call("status")
                if predicate(state):
                    return state
            except client.SupervisorUnavailable:
                pass
            if self.process and self.process.poll() is not None:
                raise AssertionError(f"supervisor exited: {self.process.stderr.read().decode()}")
            time.sleep(0.03)
        self.fail("status did not converge")

    def start(self, job="hold", generation="g1", previous="-"):
        return self.call("start", job=job, generation=generation, previous=previous)

    def test_generation_cas_and_concurrency(self):
        self.assertEqual(self.boot()["phase"], "idle")
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            replies = list(pool.map(lambda _: self.start(), range(6)))
        self.assertTrue(all(row["generation"] == "g1" for row in replies))
        running = self.wait(lambda s: s["phase"] == "running")
        self.assertEqual(running["attempts"], 1)
        with self.assertRaisesRegex(client.SupervisorRejected, "busy"):
            self.start("ok", "g2", "g1")
        with self.assertRaisesRegex(client.SupervisorRejected, "generation_conflict"):
            self.call("stop", generation="old")
        self.assertEqual(self.call("stop", generation="g1")["phase"], "stopped")
        self.process.wait(5)
        self.assertEqual(self.boot()["phase"], "stopped")
        self.assertEqual(self.start()["phase"], "stopped")  # lost ACK replay cannot relaunch
        self.start("hold", "g2", "g1")
        self.wait(lambda s: s["phase"] == "running")
        with self.assertRaisesRegex(client.SupervisorRejected, "generation_conflict"):
            self.start("hold", "g1", "-")
        self.call("stop", generation="g2")

    def test_restart_budget_survives_process_exit(self):
        self.boot()
        self.start("fail")
        for attempt in range(1, 4):
            self.process.wait(8)
            after = self.boot()
            self.assertEqual(after["attempts"], attempt)
            self.assertEqual(after["phase"], "failed" if attempt == 3 else "pending")
        self.assertEqual(after["last_exit"], 7)
        self.assertEqual(self.start("fail")["phase"], "failed")

    def test_unexpected_daemon_restart_and_changed_manifest(self):
        self.boot()
        self.start()
        self.wait(lambda s: s["phase"] == "running")
        # Test binary is not PID1; ordinary process group exits on SIGTERM.
        # Docker CI tests the namespace fence against escaped descendants and SIGKILL.
        self.process.terminate()
        self.process.wait(5)
        self.boot()
        self.wait(lambda s: s["phase"] == "running" and s["attempts"] == 2)
        self.process.terminate()
        self.process.wait(5)
        self.manifest.write_text(f"hold\t2\t{self.jobs / 'hold'}\n")
        self.assertEqual(self.boot()["phase"], "failed")

    def test_state_corruption_or_missing_cgroup_fails_closed(self):
        (self.cgroup / "cpu.max").write_text("max 100000\n")
        result = subprocess.run([str(self.binary)], env=self.env, capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.socket.exists())
        (self.cgroup / "cpu.max").write_text("50000 100000\n")
        (self.state / "state").write_text("corrupt\n")
        result = subprocess.run([str(self.binary)], env=self.env, capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.socket.exists())

    def test_symlink_escape_rejected(self):
        (self.jobs / "escape").symlink_to("/bin/sh")
        self.manifest.write_text(f"escape\t1\t{self.jobs / 'escape'}\n")
        result = subprocess.run([str(self.binary)], env=self.env, capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"inside trusted jobs mount", result.stderr)

    def test_managed_work_volume_bound_to_executor_identity(self):
        self.env.update(NGINX_QA_SUPERVISOR_SLOT="slot-a", NGINX_QA_SUPERVISOR_MANAGED_ONLY="1")
        self.assertEqual(self.boot()["phase"], "idle")
        marker = self.work / ".executor-id"
        self.assertEqual(marker.read_text(), (self.state / "executor-id").read_text())
        self.process.terminate()
        self.process.wait(5)
        # A fresh state volume paired with an old work volume must never
        # reset its UID allocator and expose another project's checkpoint.
        (self.state / "executor-id").unlink()
        result = subprocess.run([str(self.binary), "--test-stdio"], env=self.env,
                                capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"state/work volume identity mismatch", result.stderr)

    def test_singleton_and_unknown_job(self):
        self.boot()
        result = subprocess.run([str(self.binary)], env=self.env, capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        with self.assertRaisesRegex(client.SupervisorRejected, "unknown_job"):
            self.start("missing")
        self.assertEqual(self.call("status")["phase"], "idle")


if __name__ == "__main__":
    unittest.main()
