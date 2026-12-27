"""Synthetic registries only. No live instance, credential or state access."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
from contextlib import closing
import shutil
import sqlite3
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fastapi import FastAPI

from nginx_qa import scope_api
from nginx_qa.managed_import import ManagedImportStore
from nginx_qa.native_registry_index import NativeRegistryIndex, NativeRegistryIndexError, SCANNER_ENV
from tests.test_execution_read_scheduling import fixture, request

ROOT = Path(__file__).resolve().parents[1]


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


class NativeIndexTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.build.cleanup)
        cls.exe = Path(cls.build.name) / ("registry_index.exe" if os.name == "nt" else "registry_index")
        compiler = shutil.which("g++") or shutil.which("clang++")
        if compiler:
            subprocess.run([compiler, "-std=c++17", "-O2", "-Wall", "-Wextra", "-Werror",
                            str(ROOT / "native/registry_index.cpp"), "-o", str(cls.exe)], check=True)
        elif os.name == "nt" and shutil.which("cl"):
            subprocess.run(["cl", "/nologo", "/std:c++17", "/EHsc", "/O2",
                            str(ROOT / "native/registry_index.cpp"), "/Fe:" + str(cls.exe)],
                           cwd=cls.build.name, check=True)
        else:
            raise unittest.SkipTest("C++17 compiler is required for native index tests")

    def setUp(self):
        self.data = tempfile.TemporaryDirectory()
        self.addCleanup(self.data.cleanup)
        self.root = Path(self.data.name)
        self.config = self.root / "port_git_map.json"
        self.history = self.root / "project_sprints.json"
        self.index = NativeRegistryIndex(self.exe)
        self.addCleanup(self.index.close)

    def replace(self, path, value):
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
        os.replace(temp, path)

    def registries(self):
        snapshot = {"execution": {"nested": [[1, 2], {"unicode": "Привет 👋"}]},
                    "project_id": "0012"}
        checkpoint = {"checkpoint_id": "c1", "execution_revision": 9,
                      "snapshot": snapshot, "snapshot_sha256": hashlib.sha256(canonical(snapshot)).hexdigest()}
        project = {
            "project_phone": "0012", "project_name": "Проект 🌍",
            "agent_assignment": {"execution_audit": {"checkpoints": [checkpoint]}},
            "other": ["x" * (1024 * 1024), {"quote": '\\"'}],
        }
        cfg = {"projects": {"git/один": project, "skipped": {"project_phone": None},
                            "two": {"project_phone": 13, "project_name": None}}}
        hist = {"schema_version": 1, "projects": {"git/один": {
            "current_sprint_id": "b",
            "sprints": [{"id": "a", "final_state": {"deep": [[1, 2, 3]]}, "title": "Спринт", "status": "done"},
                        {"id": "b", "title": "Next", "status": "active", "snapshot": {"huge": "y" * 100000}}],
        }}}
        self.replace(self.config, cfg)
        self.replace(self.history, hist)
        return cfg, hist, checkpoint

    def test_exact_catalog_and_selected_project_checkpoint(self):
        cfg, hist, checkpoint = self.registries()
        result = self.index.catalog(self.config, self.history)
        self.assertEqual(result, [
            {"project_id": "0012", "name": "Проект 🌍", "sprints": [
                {"sprint_id": "a", "title": "Спринт", "status": "done"},
                {"sprint_id": "b", "title": "Next", "status": "active"}]},
            {"project_id": "13", "name": "13", "sprints": []},
        ])
        self.assertEqual(self.index.read_project("config", self.config, "git/один"), cfg["projects"]["git/один"])
        self.assertEqual(self.index.read_checkpoint(self.config, "git/один", "c1"), checkpoint)
        self.assertEqual(self.index.read_sprint(self.history, "git/один", "b"), hist["projects"]["git/один"]["sprints"][1])
        self.assertIsNone(self.index.read_checkpoint(self.config, "git/один", "missing"))
        with self.assertRaisesRegex(NativeRegistryIndexError, "REGISTRY_VALUE_TOO_LARGE"):
            self.index.read_project("config", self.config, "git/один", max_bytes=1024)
        with self.assertRaisesRegex(NativeRegistryIndexError, "REGISTRY_VALUE_TOO_LARGE"):
            self.index.read_checkpoint(self.config, "git/один", "c1", max_bytes=32)

    def test_warm_query_does_not_run_scanner_and_replace_invalidates(self):
        cfg, _, _ = self.registries()
        original = self.index.catalog(self.config, self.history)
        with patch("nginx_qa.native_registry_index.subprocess.run", side_effect=AssertionError("warm scan")):
            self.assertEqual(self.index.catalog(self.config, self.history), original)
        cfg["projects"]["git/один"]["project_name"] = "Updated"
        self.replace(self.config, cfg)
        self.assertEqual(self.index.catalog(self.config, self.history)[0]["name"], "Updated")
        self.config.write_bytes(b'{"projects":{')
        with self.assertRaises(NativeRegistryIndexError):
            self.index.catalog(self.config, self.history)
        # Failed rebuild does not poison the next valid generation.
        self.replace(self.config, cfg)
        self.assertEqual(self.index.catalog(self.config, self.history)[0]["name"], "Updated")

    def test_source_replacement_during_scan_retries_without_stale_metadata(self):
        cfg, _, _ = self.registries()
        new = json.loads(json.dumps(cfg))
        new["projects"]["git/один"]["project_name"] = "New generation"
        run = subprocess.run
        replaced = False
        def replace_after_scan(*args, **kwargs):
            nonlocal replaced
            result = run(*args, **kwargs)
            if args[0][1] == "config" and not replaced:
                replaced = True
                if os.name == "nt":
                    # MoveFileEx refuses to replace an open destination even
                    # when shared for delete. Renaming the shared source away
                    # and publishing the new name exercises the same pinned
                    # generation race without relying on POSIX replacement.
                    self.config.rename(self.config.with_suffix(".previous"))
                self.replace(self.config, new)
            return result
        with patch("nginx_qa.native_registry_index.subprocess.run", side_effect=replace_after_scan):
            projects = self.index.catalog(self.config, self.history)
        self.assertTrue(replaced)
        self.assertEqual(projects[0]["name"], "New generation")

    def test_tampered_checkpoint_selected_payload_fails_closed(self):
        cfg, _, _ = self.registries()
        self.index.catalog(self.config, self.history)
        cp = cfg["projects"]["git/один"]["agent_assignment"]["execution_audit"]["checkpoints"][0]
        cp["snapshot"]["execution"]["nested"].append("tamper")
        self.replace(self.config, cfg)
        with self.assertRaisesRegex(NativeRegistryIndexError, "REGISTRY_CHECKPOINT_DIGEST_INVALID"):
            self.index.read_checkpoint(self.config, "git/один", "c1")

    def test_non_ascii_names_escaped_field_names_and_empty_files(self):
        self.assertEqual(self.index.catalog(self.config, self.history), [])
        self.config.write_bytes(br'{"\u0070rojects":{"a\u002fb":{"project_\u0070hone":"09","project_name":"\ud83c\udf0d"}}}')
        self.assertEqual(self.index.catalog(self.config, self.history),
                         [{"project_id": "09", "name": "🌍", "sprints": []}])
        self.config.unlink()
        self.assertEqual(self.index.catalog(self.config, self.history), [])

    def test_invalid_or_ambiguous_documents(self):
        for raw in (
            b'{"projects":{},"projects":{}}',
            b'{"projects":{"a":{},"a":{}}}',
            b'{"projects":{"a":{"project_phone":1,"project_phone":2}}}',
            b'{"projects":{"a":{"other":"\xff"}}}',
            b'{"projects":{"a":{"other":01}}}',
            b'{"projects":{"a":{"other":1e}}}',
            b'{"projects":{"a":{"other":[1,]}}}',
            b'{"projects":{"a":{"other":true}}} garbage',
            b'{"projects":{"a":{"other":' + b'[' * 300 + b'0' + b']' * 300 + b'}}}',
            b'{"projects":{"a":{"project_phone":"' + b'x' * (64 * 1024 + 1) + b'"}}}',
        ):
            with self.subTest(prefix=raw[:64]):
                self.config.write_bytes(raw)
                with self.assertRaises(NativeRegistryIndexError):
                    self.index.catalog(self.config, self.history)

    def test_native_catalog_route_never_uses_legacy_full_load(self):
        self.registries()
        async def fail():
            raise AssertionError("full legacy load")
        def fail_sync():
            raise AssertionError("full history load")
        host = SimpleNamespace(app=FastAPI(), git_config_path=self.config, sprint_history_path=self.history,
                               read_git_config=fail, read_sprint_history_file=fail_sync,
                               managed_continuity_runtime=None, PROJECTS_KEY="projects")
        with patch.dict(os.environ, {SCANNER_ENV: str(self.exe)}):
            scope_api.register_scope_api(host)
        try:
            status, body, _ = asyncio.run(request(host.app, "/api/v1/execution-catalog"))
            self.assertEqual(status, 200, body)
            self.assertEqual(body["projects"], self.index.catalog(self.config, self.history))
            self.config.write_bytes(b'broken')
            status, body, _ = asyncio.run(request(host.app, "/api/v1/execution-catalog"))
            self.assertEqual(status, 503)
            self.assertEqual(body["detail"]["error"], "NATIVE_REGISTRY_INDEX_UNAVAILABLE")
        finally:
            host.app.state.native_registry_index.close()

    def test_explicit_missing_scanner_fails_without_legacy_fallback(self):
        async def fail():
            raise AssertionError("legacy fallback")
        host = SimpleNamespace(app=FastAPI(), read_git_config=fail, managed_continuity_runtime=None)
        with patch.dict(os.environ, {SCANNER_ENV: str(self.root / "missing-executable")}):
            scope_api.register_scope_api(host)
        status, body, _ = asyncio.run(request(host.app, "/api/v1/execution-catalog"))
        self.assertEqual(status, 503)
        self.assertEqual(body["detail"]["error"], "NATIVE_REGISTRY_INDEX_UNAVAILABLE")

    def test_default_catalog_contract_unchanged(self):
        config, history, _ = self.registries()
        async def read_config():
            return config
        host = SimpleNamespace(app=FastAPI(), read_git_config=read_config,
                               read_sprint_history_file=lambda: history,
                               managed_continuity_runtime=None, PROJECTS_KEY="projects")
        with patch.dict(os.environ, {SCANNER_ENV: ""}):
            scope_api.register_scope_api(host)
        status, body, _ = asyncio.run(request(host.app, "/api/v1/execution-catalog"))
        self.assertEqual(status, 200, body)
        self.assertEqual(body["projects"], self.index.catalog(self.config, self.history))

    def test_exact_managed_get_skips_project_wide_lookup(self):
        calls = []
        def exact(project, sprint):
            calls.append((project, sprint))
            return fixture()
        def bad(*_):
            raise AssertionError("project-wide lookup or redundant snapshot")
        host = SimpleNamespace(app=FastAPI(), managed_continuity_runtime=SimpleNamespace(
            store=SimpleNamespace(runtime_state=exact, runtime_states_for_project=bad),
            scope_snapshot=bad))
        with patch.dict(os.environ, {SCANNER_ENV: ""}):
            scope_api.register_scope_api(host)
        status, body, _ = asyncio.run(request(host.app))
        self.assertEqual(status, 200, body)
        self.assertEqual(len(calls), 1)


class ManagedMetadataTests(unittest.TestCase):
    def test_catalog_does_not_select_state_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "managed.sqlite"
            with closing(sqlite3.connect(db)) as connection:
                connection.execute("""CREATE TABLE managed_sprints(
                    project_id TEXT,sprint_id TEXT,status TEXT,fencing_token INTEGER,state_json TEXT)""")
                connection.executemany("INSERT INTO managed_sprints VALUES(?,?,?,?,?)", [
                    ("p", "one", "completed", 1, "unused"),
                    ("p", "two", "active", 2, "unused"),
                    ("other", "x", "active", 3, "unused")])
                connection.commit()
            store = ManagedImportStore(db)
            connect = store._connect
            def guarded_connect():
                con = connect()
                def authorize(action, table, column, *_):
                    if action == sqlite3.SQLITE_READ and table == "managed_sprints" and column == "state_json":
                        return sqlite3.SQLITE_DENY
                    return sqlite3.SQLITE_OK
                con.set_authorizer(authorize)
                return con
            with patch.object(store, "_ensure_initialized"), patch.object(store, "_connect", guarded_connect), \
                 patch.object(store, "_load_control", return_value=({}, 0)), patch.object(store, "_validate_control_snapshot") as control:
                self.assertEqual(store.runtime_catalog_for_project("p"), [
                    {"sprint_id": "two", "status": "active"}, {"sprint_id": "one", "status": "completed"}])
                control.assert_called_once()
                self.assertEqual(store.runtime_catalog_for_project("missing"), [])


if __name__ == "__main__":
    unittest.main()
