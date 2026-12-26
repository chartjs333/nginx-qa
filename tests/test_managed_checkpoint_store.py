from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from nginx_qa.managed_import import ManagedImportStore

FLAG = "NGINX_QA_SQLITE_CHECKPOINTS"


class ManagedCheckpointStoreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "managed.sqlite"
        self.store = ManagedImportStore(self.path)
        self.store._ensure_initialized()
        # Isolate storage transactions from unrelated graph and control validation.
        stack = ExitStack()
        self.addCleanup(stack.close)
        for method, result in (("_load_control", ({}, 0)), ("_validate_control_snapshot", None), ("_runtime_row_issues", ())):
            stack.enter_context(patch.object(ManagedImportStore, method, return_value=result))
        for target, result in (
            ("nginx_qa.managed_import._runtime_state_schema_errors", []),
            ("nginx_qa.managed_import.managed_activation_invariant_issues", ()),
            ("nginx_qa.scope_runtime_adapters.bind_new_assignments", None),
            ("nginx_qa.scope_runtime_adapters.link_new_execution_records", None),
            ("nginx_qa.scope_workflow.request_list", {"requests": []}),
        ):
            stack.enter_context(patch(target, return_value=result))
        with self.store._transaction() as con:
            con.execute("INSERT INTO managed_projects VALUES('p','{}',0)")
            state = {"sprint_id":"s","status":"active","revision":1,"updated_at":"2026-01-01T00:00:00Z","payload":"x"*10000}
            con.execute("INSERT INTO managed_sprints VALUES('p','s','active',1,?)", (json.dumps(state),))

    def mutate(self, number, *, full=True):
        return self.store.mutate_runtime_state("p", "s", lambda s,c: s.update(revision=number), include_checkpoints=full)[0]

    def count(self):
        with closing(sqlite3.connect(self.path)) as con:
            return con.execute("SELECT COUNT(*) FROM execution_checkpoint_objects").fetchone()[0]

    def test_inline_migration_append_restart_and_rollback(self):
        with patch.dict(os.environ,{FLAG:"0"}):
            first = self.mutate(2)
            self.assertEqual(len(first["execution_audit"]["checkpoints"]),1)
        with patch.dict(os.environ,{FLAG:"1"}):
            compact = self.mutate(3, full=False)
        self.assertEqual(compact["execution_audit"]["checkpoints"], [])
        self.assertEqual(self.count(),2)
        with closing(sqlite3.connect(self.path)) as con:
            encoded = con.execute("SELECT state_json FROM managed_sprints").fetchone()[0]
            self.assertLess(len(encoded), len(json.dumps(self.store.runtime_state("p","s"))))
            self.assertEqual(con.execute("PRAGMA integrity_check").fetchone()[0],"ok")
        self.store = ManagedImportStore(self.path)
        with patch.dict(os.environ,{FLAG:"0"}):
            third = self.mutate(4)
            ledger = third["execution_audit"]["checkpoints"]
            self.assertEqual([r["sequence"] for r in ledger], [1,2,3])
            self.assertEqual(ledger[0], first["execution_audit"]["checkpoints"][0])
            self.assertEqual(self.store.runtime_state("p","s"), third)
            with patch.object(self.store, "_runtime_row_issues", side_effect=[(), ("injected",)]):
                with self.assertRaisesRegex(RuntimeError,"injected"):
                    self.mutate(5)
            self.assertEqual(self.store.runtime_state("p","s"),third)
            self.assertEqual(self.count(),3)
            self.mutate(4)
            self.assertEqual(self.count(),3)
        with self.assertRaisesRegex(sqlite3.IntegrityError,"immutable"):
            with self.store._transaction() as con:
                con.execute("DELETE FROM managed_checkpoint_refs")

    def test_externalization_rolls_back_if_state_update_fails(self):
        with patch.dict(os.environ,{FLAG:"0"}):
            prior = self.mutate(2)
        with patch.dict(os.environ,{FLAG:"1"}), patch.object(self.store,"_runtime_row_issues",side_effect=[(),("invalid",)]):
            with self.assertRaisesRegex(RuntimeError,"invalid"):
                self.mutate(3)
        self.assertEqual(self.count(),0)
        self.assertEqual(self.store.runtime_state("p","s"),prior)



class ValidatedManagedCheckpointTests(unittest.TestCase):
    def test_existing_runtime_schema_and_checkpoint_parity(self):
        from tests.test_sprint_type_contract import SPRINT_ID, active_runtime_fixture, project_control_fixture
        from nginx_qa.sprint_types import canonical_json_bytes
        with tempfile.TemporaryDirectory() as root:
            results = []
            for flag in ("0", "1"):
                store = ManagedImportStore(Path(root) / (flag + ".db"))
                store._ensure_initialized()
                state = active_runtime_fixture()
                with store._transaction() as con:
                    con.execute("INSERT INTO managed_projects VALUES(?,?,?)",
                                ("project-id", canonical_json_bytes(project_control_fixture()).decode(), 1))
                    con.execute("INSERT INTO managed_sprints VALUES(?,?,?,?,?)",
                                ("project-id", SPRINT_ID, "active", 1, canonical_json_bytes(state).decode()))
                with patch.dict(os.environ, {FLAG: flag}):
                    for date in ("2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"):
                        store.mutate_runtime_state("project-id", SPRINT_ID,
                                                   lambda state, con: state.update(updated_at=date))
                    results.append(store.runtime_state("project-id", SPRINT_ID))
            self.assertEqual(results[0], results[1])
            self.assertEqual(len(results[1]["execution_audit"]["checkpoints"]), 2)


if __name__ == "__main__":
    unittest.main()
