"""Validate the Linux-container initializer without requiring Docker."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
MARKER = ".nginx-qa-registry-authority.json"


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux container entrypoint")
class DockerBootstrapTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.env = {
            key: value for key, value in os.environ.items()
            if not key.startswith("NGINX_QA_")
        }
        self.env["NGINX_QA_DOCKER_STATE_ROOT"] = str(self.root)
        self.command = [
            sys.executable, "-c",
            "from docker_bootstrap import initialize, state_root; initialize(state_root())",
        ]

    def run_init(self, *, success=True):
        result = subprocess.run(
            self.command, cwd=ROOT, env=self.env, capture_output=True,
            text=True, timeout=90,
        )
        self.assertEqual(result.returncode == 0, success, result.stderr)
        return result

    def test_new_volume_and_restart(self):
        self.run_init()
        legacy = self.root / "legacy"
        db = self.root / "registry.sqlite3"
        marker = legacy / MARKER
        self.assertEqual(json.loads(marker.read_text())["database"], str(db))
        with sqlite3.connect(db) as con:
            values = dict(con.execute("SELECT key,value FROM authority"))
            self.assertEqual(values["runtime_ready"], "4")
        config_before = (legacy / "port_git_map.json").stat()
        identity = db.stat().st_ino
        settings = legacy / "runtime_state" / "sequential-prompt-settings.json"
        original = json.loads(settings.read_text())
        self.assertEqual(original["directory_template"], str(self.root / "prompts" / "{repository}"))
        # Startup must never reset later operator settings.
        original["updated_at"] = "operator setting"
        settings.write_text(json.dumps(original))
        self.run_init()
        self.assertEqual(json.loads(settings.read_text()), original)
        self.assertEqual(db.stat().st_ino, identity)
        self.assertEqual((legacy / "port_git_map.json").stat().st_mtime_ns, config_before.st_mtime_ns)

    def test_refuses_existing_unqualified_data(self):
        keep = self.root / "registry.sqlite3"
        keep.write_bytes(b"existing data")
        result = self.run_init(success=False)
        self.assertIn("Nonempty Docker state", result.stderr)
        self.assertEqual(keep.read_bytes(), b"existing data")

    def test_missing_marker_never_reinitializes(self):
        self.run_init()
        (self.root / "legacy" / MARKER).unlink()
        before = (self.root / "registry.sqlite3").read_bytes()
        self.run_init(success=False)
        self.assertEqual((self.root / "registry.sqlite3").read_bytes(), before)

    def test_missing_database_never_reinitializes(self):
        self.run_init()
        db = self.root / "registry.sqlite3"
        db.unlink()
        self.run_init(success=False)
        self.assertFalse(db.exists())

    def test_changed_legacy_source_fails_closed(self):
        self.run_init()
        (self.root / "legacy" / "port_git_map.json").write_text('{}')
        result = self.run_init(success=False)
        self.assertIn("legacy registry sources changed", result.stderr)

    def test_concurrent_first_start(self):
        first = subprocess.Popen(
            self.command, cwd=ROOT, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        try:
            self.run_init()
            _, errors = first.communicate(timeout=90)
            self.assertEqual(first.returncode, 0, errors.decode())
        finally:
            if first.poll() is None:
                first.kill()
                first.wait()


if __name__ == "__main__":
    unittest.main()
