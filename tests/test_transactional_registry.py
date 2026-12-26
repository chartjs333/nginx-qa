import copy
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import main
from nginx_qa.execution_observability import append_execution_checkpoint
from nginx_qa.scope_workflow import request_list
from nginx_qa.transactional_registry import REGISTRY_ENV, configured_registry
from tools.migrate_registry_sqlite import migrate

NOW = "2026-01-01T00:00:00Z"


def fixture():
    state = {"revision": 1, "status": "active", "payload": "x" * 10000}
    append_execution_checkpoint(state.setdefault("execution_audit", {}),
        {"project_id": "9002", "sprint_id": "s1", "execution": state}, recorded_at=NOW)
    config = {"projects": {"p": {"project_phone": "9002", "project_name": "demo",
                                  "agent_assignment": state},
                           "other": {"project_phone": "9003"}}}
    archive = {"schema_version": 1, "projects": {"p": {"current_sprint_id": "s1",
        "sprints": [{"id": "s1", "title": "demo", "status": "active",
                     "state": copy.deepcopy(state)}]}}}
    return config, archive


class TransactionalRegistryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.cfg = self.root / "port_git_map.json"
        self.hist = self.root / "project_sprints.json"
        self.db = self.root / "registry.sqlite"
        self.pending = self.root / "pending_project_sprints.json"
        self.pending.write_text(json.dumps({"schema_version":1,"projects":{"p":{"sprints":[]}}}))
        self.config, self.history = fixture()
        self.cfg.write_text(json.dumps(self.config), encoding="utf-8")
        self.hist.write_text(json.dumps(self.history), encoding="utf-8")
        self.originals = (self.cfg.read_bytes(), self.hist.read_bytes(), self.pending.read_bytes())
        self.env = patch.dict(os.environ, {REGISTRY_ENV: str(self.db)})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.result = migrate(self.root, self.db, activate=True)
        self.store = configured_registry(self.cfg, self.hist)

    def test_roundtrip_catalog_and_deduplication(self):
        self.assertTrue(self.result["round_trip_verified"])
        self.assertEqual(self.store.read_document("config"), self.config)
        self.assertEqual(self.store.read_document("history"), self.history)
        self.assertEqual(self.store.read_project("history", "p"), self.history["projects"]["p"])
        self.assertEqual(self.store.catalog()[0]["sprints"][0]["sprint_id"], "s1")
        self.assertEqual(self.store.read_config_compact()["projects"]["p"]["agent_assignment"]["execution_audit"]["checkpoints"], [])
        with self.store.transaction() as con:
            self.assertEqual(con.execute("SELECT COUNT(*) FROM execution_checkpoint_objects").fetchone()[0], 1)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM registry_checkpoint_refs").fetchone()[0], 2)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM registry_parts WHERE kind='history'").fetchone()[0], 2)
            self.assertEqual(con.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(con.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_application_writers_preserve_history_and_legacy_files(self):
        with patch.object(main, "git_config_path", self.cfg), patch.object(main, "sprint_history_path", self.hist), patch.object(main, "pending_sprints_path", self.pending), patch.object(main, "utc_now", return_value=NOW):
            data = main.read_git_config_file()
            main.write_git_config_file(data)
            self.assertEqual(data, self.config)
            data["projects"]["p"]["agent_assignment"]["revision"] = 2
            expected = copy.deepcopy(data)
            state = expected["projects"]["p"]["agent_assignment"]
            append_execution_checkpoint(state["execution_audit"], {"project_id":"9002","sprint_id":"s1","execution":state},
                                        recorded_at=NOW, scope_requests=request_list(state)["requests"])
            main.write_git_config_file(data)
            self.assertEqual(main.read_git_config_file(), expected)
            history = main.read_sprint_history_file()
            history["projects"]["p"]["sprints"].append({"id": "s2", "title":"New", "status":"pending"})
            main.write_sprint_history_file(history)
            self.assertEqual(main.read_sprint_history_file(), history)
            pending = main.read_pending_sprints_file()
            pending["projects"]["p"]["sprints"].append({"id": "future"})
            main.write_pending_sprints_file(pending)
            self.assertEqual(main.read_pending_sprints_file(), pending)
            self.assertEqual((self.cfg.read_bytes(), self.hist.read_bytes(), self.pending.read_bytes()), self.originals)
        with self.store.transaction() as con:
            self.assertEqual(con.execute("SELECT COUNT(*) FROM execution_checkpoint_objects").fetchone()[0], 2)

    def test_rollback_after_checkpoint_insert(self):
        data = self.store.read_document("config")
        data["projects"]["p"]["agent_assignment"]["revision"] = 2
        real = self.store._write_part
        def fail(*args):
            real(*args)
            raise RuntimeError("injected crash")
        with patch.object(self.store, "_write_part", side_effect=fail):
            with self.assertRaisesRegex(RuntimeError, "injected crash"):
                self.store.write_config(data, recorded_at=NOW, request_list=request_list)
        self.assertEqual(self.store.read_document("config"), self.config)
        with self.store.transaction() as con:
            self.assertEqual(con.execute("SELECT COUNT(*) FROM execution_checkpoint_objects").fetchone()[0], 1)

    def test_fail_closed_missing_setting_and_changed_legacy(self):
        with patch.dict(os.environ, {REGISTRY_ENV: ""}):
            with self.assertRaisesRegex(RuntimeError, "configuration required"):
                configured_registry(self.cfg, self.hist)
        self.cfg.write_bytes(self.originals[0] + b" ")
        with self.assertRaisesRegex(RuntimeError, "sources changed"):
            configured_registry(self.cfg, self.hist)

    def test_missing_checkpoint_ref_is_detected(self):
        with self.store.transaction(write=True) as con:
            con.execute("DELETE FROM registry_checkpoint_refs WHERE kind='config'")
        with self.assertRaisesRegex(RuntimeError, "manifest mismatch"):
            self.store.read_document("config")

    def test_corrupt_migration_never_activates(self):
        root = self.root / "bad"
        root.mkdir()
        bad = copy.deepcopy(self.config)
        bad["projects"]["p"]["agent_assignment"]["execution_audit"]["checkpoints"][0]["snapshot"]["execution"]["revision"] = 999
        (root / self.cfg.name).write_text(json.dumps(bad))
        with self.assertRaisesRegex(RuntimeError, "integrity failure"):
            migrate(root, root / "bad.db", activate=True)
        self.assertFalse((root / ".nginx-qa-registry-authority.json").exists())


if __name__ == "__main__":
    unittest.main()
