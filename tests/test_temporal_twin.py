import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from nginx_qa.temporal_twin import Store, TwinError, decode, digest
from nginx_qa.temporal_twin_http import Policy, create_app
from tools.sync_temporal_twin import sync_once
from tools.advance_temporal_twin import advance_once, inspect_next, rules, unmet_conditions
from tools.demo_temporal_twin_organism import run_scenario


def stamp(seconds=0):
    # Far enough in the past for deterministic observation checks.
    return (datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)).isoformat()


def graph(*nodes):
    return {"nodes": [{"id": n, "kind": "model", "module": "reference",
                       "params": {"version": 1}} for n in nodes],
            "edges": [{"from": a, "to": b, "relation": "feeds"} for a, b in zip(nodes, nodes[1:])]}


def event(event_id, seconds, value, node="a", metric="signal"):
    return {"event_id": event_id, "observed_at": stamp(seconds), "node": node,
            "measurements": {metric: {"value": value, "unit": "units"}}}


class StoreContract:
    def setUp(self):
        self.store = self.make_store()
        self.base = self.store.create("demo", "admin", {"request_id": "create", "time": stamp(), "graph": graph("a", "b")})["snapshot"]

    def observe(self, event_id, seconds, value, node="a"):
        return self.store.observe("demo", "source", event(event_id, seconds, value, node))

    def test_synthetic_organism_end_to_end(self):
        # The same scenario is inherited by the real PostgreSQL test class.
        with tempfile.TemporaryDirectory() as directory:
            result = run_scenario(self.store, Path(directory))
        self.assertEqual([stage["nodes"] for stage in result["stages"]], [1, 3, 5, 8, 10])
        self.assertEqual(result["actual_snapshots"], 9)
        self.assertEqual(result["rendered_deployments"], 10)
        self.assertEqual(result["replay"], "PASS")
        self.assertEqual(result["scope_checks"], "PASS")
        self.assertFalse(result["forecast"]["validated"])

    def test_immutable_history_and_exact_replay(self):
        first = self.observe("1", 10, 1)
        second = self.observe("2", 20, 2)
        self.assertNotEqual(first["snapshot"], second["snapshot"])
        self.assertEqual(self.observe("1", 10, 1), {"snapshot": first["snapshot"], "replayed": True})
        self.assertEqual(self.store.head("demo", "actual")["id"], second["snapshot"])
        old = self.store.snapshot("demo", first["snapshot"])
        self.assertEqual(old["graph"]["nodes"]["a"]["metrics"]["signal"]["value"], 1)
        self.assertEqual(old["parent"], self.base)
        with self.assertRaisesRegex(TwinError, "IDEMPOTENCY_CONFLICT"):
            self.observe("1", 10, 3)
        page = self.store.history("demo", "actual", 2)
        self.assertEqual(len(page["snapshots"]), 2)
        self.assertEqual(self.store.history("demo", "actual", 2, page["next_before"])["snapshots"][0]["id"], self.base)

    def test_late_events_do_not_overwrite_newer_knowledge(self):
        self.observe("new", 20, 22)
        receipt = self.observe("late", 5, 5)
        snap = self.store.snapshot("demo", receipt["snapshot"])
        self.assertEqual(snap["time"], self.store.snapshot("demo", snap["parent"])["time"])
        self.assertEqual(snap["graph"]["nodes"]["a"]["metrics"]["signal"]["value"], 22)
        self.assertEqual(snap["change"]["measurements"]["signal"]["value"], 5)
        self.assertEqual(snap["change"]["not_applied"], ["signal"])

    def test_dynamic_graph_including_feedback_and_retired_node(self):
        first = self.observe("first", 1, 3)["snapshot"]
        desired = graph("a", "c")
        desired["edges"].append({"from": "c", "to": "a", "relation": "feedback"})
        result = self.store.evolve("demo", "admin", "actual", {"request_id": "evolve", "expected_head": first,
                                  "time": stamp(5), "graph": desired})["snapshot"]
        snap = self.store.snapshot("demo", result)
        self.assertEqual(set(snap["graph"]["nodes"]), {"a", "c"})
        self.assertEqual(len(snap["graph"]["edges"]), 2)
        self.assertEqual(snap["graph"]["nodes"]["a"]["metrics"]["signal"]["value"], 3)
        self.assertIn("b", self.store.snapshot("demo", self.base)["graph"]["nodes"])
        late = self.observe("removed", 2, 9, "b")
        self.assertEqual(self.store.snapshot("demo", late["snapshot"])["change"]["not_applied"], ["signal"])
        self.assertEqual(self.store.projection("demo", result, "c")["edges"], snap["graph"]["edges"])
        with self.assertRaisesRegex(TwinError, "STALE_HEAD"):
            self.store.evolve("demo", "admin", "actual", {"request_id": "stale", "expected_head": first,
                              "time": stamp(6), "graph": graph("a")})

    def test_incarnation_boundary_cannot_reuse_old_evidence(self):
        first = self.observe("first", 1, 3)["snapshot"]
        removed = self.store.evolve("demo", "admin", "actual", {"request_id": "remove", "expected_head": first,
                    "time": stamp(2), "graph": graph("b")})["snapshot"]
        readded = self.store.evolve("demo", "admin", "actual", {"request_id": "readd", "expected_head": removed,
                    "time": stamp(2), "graph": graph("a", "b")})["snapshot"]
        self.assertFalse(self.store.snapshot("demo", readded)["graph"]["nodes"]["a"]["metrics"])
        boundary = self.observe("boundary", 2, 99)["snapshot"]
        self.assertEqual(self.store.snapshot("demo", boundary)["change"]["not_applied"], ["signal"])
        new = self.observe("new", 3, 4)["snapshot"]
        self.assertEqual(self.store.snapshot("demo", new)["graph"]["nodes"]["a"]["metrics"]["signal"]["value"], 4)
        with self.assertRaisesRegex(TwinError, "INSUFFICIENT_EVIDENCE"):
            self.store.forecast("demo", "admin", {"request_id": "f", "branch": "future", "base": new,
                                "time": stamp(30), "targets": [{"node": "a", "metric": "signal"}]})

    def test_fork_and_forecast_never_change_actual(self):
        a = self.observe("one", 10, 3)["snapshot"]
        b = self.observe("two", 20, 5)["snapshot"]
        simulation = self.store.fork("demo", "admin", {"request_id": "fork", "branch": "sim", "base": a})["snapshot"]
        self.store.evolve("demo", "admin", "sim", {"request_id": "sim-evolve", "expected_head": simulation,
                          "time": stamp(30), "graph": graph("a", "virtual")})
        forecast = self.store.forecast("demo", "admin", {"request_id": "forecast", "branch": "forecast-1",
                                       "base": b, "time": stamp(30), "targets": [{"node": "a", "metric": "signal"}]})
        f = self.store.snapshot("demo", forecast["snapshot"])
        self.assertEqual(f["mode"], "forecast")
        self.assertEqual(f["predictions"]["a"]["signal"]["value"], 7.)
        self.assertFalse(f["predictions"]["a"]["signal"]["validated"])
        self.assertEqual(f["graph"]["nodes"]["a"]["metrics"]["signal"]["value"], 5)
        self.assertEqual(self.store.head("demo", "actual")["id"], b)
        self.assertEqual(self.store.plan("demo", "forecast-1")["snapshot"], forecast["snapshot"])
        with self.assertRaisesRegex(TwinError, "OBSERVED_BASE_REQUIRED"):
            self.store.forecast("demo", "admin", {"request_id": "badf", "branch": "badf", "base": simulation,
                                "time": stamp(50), "targets": [{"node": "a", "metric": "signal"}]})
        with self.assertRaisesRegex(TwinError, "FORECAST_IMMUTABLE"):
            self.store.evolve("demo", "admin", "forecast-1", {"request_id": "bad", "expected_head": forecast["snapshot"],
                              "time": stamp(50), "graph": graph("a")})

    def test_invalid_time_relations_missing_samples_and_cross_twin(self):
        with self.assertRaisesRegex(TwinError, "INSUFFICIENT_EVIDENCE"):
            self.store.forecast("demo", "admin", {"request_id": "f", "branch": "future", "base": self.base,
                                "time": stamp(30), "targets": [{"node": "a", "metric": "signal"}]})
        bad = graph("a")
        bad["edges"].append({"from": "a", "to": "missing", "relation": "feeds"})
        with self.assertRaisesRegex(TwinError, "DANGLING_RELATION"):
            self.store.evolve("demo", "admin", "actual", {"request_id": "e", "expected_head": self.base,
                              "time": stamp(1), "graph": bad})
        with self.assertRaisesRegex(TwinError, "INVALID_TIME"):
            self.store.observe("demo", "source", {**event("bad", 1, 0), "observed_at": "2019-01-01"})
        with self.assertRaisesRegex(TwinError, "FUTURE_OBSERVATION"):
            self.store.observe("demo", "source", {**event("future", 1, 0), "observed_at": "2099-01-01T00:00:00Z"})
        with self.assertRaisesRegex(TwinError, "SNAPSHOT_NOT_FOUND"):
            self.store.snapshot("other", self.base)
        self.assertEqual(self.store.head("demo", "actual")["id"], self.base)

    def test_concurrent_duplicate_and_ordered_observations(self):
        def submit(i):
            return self.observe(str(i), i, i)
        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(submit, [1, 2, 3, 3, 4, 5]))
        self.assertEqual(sum(r["replayed"] for r in results), 1)
        self.assertEqual(self.store.head("demo", "actual")["graph"]["nodes"]["a"]["metrics"]["signal"]["value"], 5)
        self.assertEqual(len(self.store.history("demo", "actual")["snapshots"]), 6)


class LocalStoreTests(StoreContract, unittest.TestCase):
    def make_store(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name).resolve() / "twin.db"
        self.identity = str(uuid.uuid4())
        store = Store(identity=self.identity, sqlite_path=self.path)
        store.initialize()
        return store

    def test_no_automatic_authority_adoption(self):
        with self.assertRaisesRegex(TwinError, "AUTHORITY_ALREADY_EXISTS"):
            self.store.initialize()
        wrong = Store(identity=str(uuid.uuid4()), sqlite_path=self.path)
        with self.assertRaisesRegex(TwinError, "AUTHORITY_MISMATCH"):
            wrong.ready()
        missing = Store(identity=self.identity, sqlite_path=self.path.with_name("missing"))
        with self.assertRaisesRegex(TwinError, "AUTHORITY_NOT_INITIALIZED"):
            missing.ready()

    def test_tampered_snapshot_rejected(self):
        with self.store.tx(write=True) as c:
            c.execute("UPDATE snapshots SET body=? WHERE id=?", ("{}", self.base))
        with self.assertRaisesRegex(TwinError, "SNAPSHOT_INTEGRITY_ERROR"):
            self.store.head("demo", "actual")


class ApiTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.store = Store(identity=str(uuid.uuid4()), sqlite_path=self.root / "db")
        self.store.initialize()
        self.tokens = {r: (r + "-") * 12 for r in ("admin", "source", "reader", "module", "operator")}
        def actor(r, **kw):
            return {"sha256": hashlib.sha256(self.tokens[r].encode()).hexdigest(),
                    "role": r, "twins": ["demo"], "enabled": True, **kw}
        self.document = {"actors": {r: actor(r) for r in ("admin", "reader", "operator")}}
        self.document["actors"]["source"] = actor("source", scope={"a": ["signal"]})
        self.document["actors"]["module"] = actor("module", scope=["a"], branches=["actual"])
        self.client = TestClient(create_app(self.store, lambda: Policy(self.document)))
        self.base = self.client.post("/v1/twins/demo", headers=self.auth("admin"),
                                    json={"request_id": "create", "time": stamp(), "graph": graph("a", "b")}).json()["snapshot"]

    def auth(self, role):
        return {"Authorization": "Bearer " + self.tokens[role]}

    def test_source_scope_revocation_and_cross_twin(self):
        path = "/v1/twins/demo/observations"
        self.assertEqual(self.client.post(path, json=event("one", 1, 1)).status_code, 401)
        self.assertEqual(self.client.post(path, headers=self.auth("source"), json=event("one", 1, 1, "b")).status_code, 403)
        self.assertEqual(self.client.post(path, headers=self.auth("source"), json=event("one", 1, 1, metric="other")).status_code, 403)
        self.assertEqual(self.client.post(path, headers=self.auth("source"), json=event("one", 1, 1)).status_code, 200)
        self.assertEqual(self.client.post("/v1/twins/other/observations", headers=self.auth("source"), json=event("one", 1, 1)).status_code, 403)
        self.document["actors"]["source"]["enabled"] = False
        self.assertEqual(self.client.post(path, headers=self.auth("source"), json=event("two", 2, 2)).status_code, 401)

    def test_operator_plan_projection_least_privilege(self):
        path = "/v1/twins/demo/branches/actual/plan"
        plan = self.client.get(path, headers=self.auth("operator")).json()
        self.assertEqual(plan["snapshot"], self.base)
        self.assertNotIn("graph", plan)
        self.assertEqual(self.client.get("/v1/twins/demo/snapshots/" + self.base, headers=self.auth("operator")).status_code, 403)
        self.assertEqual(self.client.get("/v1/twins/demo/branches/actual/head", headers=self.auth("source")).status_code, 403)
        node = "/v1/twins/demo/snapshots/" + self.base + "/nodes/"
        self.assertEqual(self.client.get(node + "a", headers=self.auth("module")).status_code, 200)
        self.assertEqual(self.client.get(node + "b", headers=self.auth("module")).status_code, 403)
        self.assertEqual(self.client.post("/v1/twins/demo/fork", headers=self.auth("module"), json={}).status_code, 403)
        f = self.client.post("/v1/twins/demo/fork", headers=self.auth("admin"),
                             json={"request_id": "fork", "branch": "sim", "base": self.base}).json()["snapshot"]
        self.assertEqual(self.client.get("/v1/twins/demo/snapshots/" + f + "/nodes/a", headers=self.auth("module")).status_code, 403)

    def test_bounded_json_and_expired_token(self):
        path = "/v1/twins/demo/observations"
        self.assertEqual(self.client.post(path, headers=self.auth("source"), content=b'{"a":1,"a":2}').status_code, 400)
        self.assertEqual(self.client.post(path, headers=self.auth("source"), content=b"x" * 300000).status_code, 413)
        self.document["actors"]["source"]["expires_at"] = stamp()
        self.assertEqual(self.client.post(path, headers=self.auth("source"), json=event("one", 1, 1)).status_code, 401)

    def test_spool_resume_after_partial_line_and_retry(self):
        client = self.client
        headers = self.auth("source")
        class Adapter:
            base = "https://example.invalid"

            def call(self, method, path, body):
                response = client.request(method, path, headers=headers, json=body)
                if response.status_code != 200:
                    raise TwinError("REMOTE_REQUEST_REJECTED", response.status_code)
                return response.json()
        spool, cursor = self.root / "spool.jsonl", self.root / "cursor"
        first = json.dumps(event("one", 1, 11)).encode() + b"\n"
        second = json.dumps(event("two", 2, 22)).encode()
        spool.write_bytes(first + second)
        self.assertEqual(sync_once(Adapter(), "demo", spool, cursor), 1)
        self.assertEqual(sync_once(Adapter(), "demo", spool, cursor), 0)
        with spool.open("ab") as file:
            file.write(b"\n")
        self.assertEqual(sync_once(Adapter(), "demo", spool, cursor), 1)
        with self.assertRaisesRegex(TwinError, "SPOOL_ROTATED_OR_TRUNCATED"):
            sync_once(Adapter(), "other", spool, cursor)
        cursor.unlink()  # crash / loss of local cursor: source IDs replay safely
        self.assertEqual(sync_once(Adapter(), "demo", spool, cursor), 2)
        self.assertEqual(len(self.store.history("demo", "actual")["snapshots"]), 3)
        spool.write_bytes(b"")
        with self.assertRaisesRegex(TwinError, "SPOOL_ROTATED_OR_TRUNCATED"):
            sync_once(Adapter(), "demo", spool, cursor)

    def test_automatic_time_state_rules_and_safe_restart(self):
        client, headers = self.client, self.auth("admin")
        class Adapter:
            def call(self, method, path, body=None):
                response = client.request(method, path, headers=headers, json=body)
                if response.status_code != 200:
                    raise TwinError(response.json()["error"], response.status_code)
                return response.json()
        policy = {"twin": "demo", "steps": [{"id": "growth", "not_before": stamp(10),
                    "from_graph": graph("a", "b"), "to_graph": graph("a", "b", "c"),
                    "conditions": [{"node": "a", "metric": "signal", "source": "source",
                                    "unit": "units", "operation": "gte", "value": 5, "max_age_seconds": 2}]}]}
        self.assertIsNone(advance_once(Adapter(), policy))
        path = "/v1/twins/demo/observations"
        def submit(ident, seconds, value):
            self.assertEqual(self.client.post(path, headers=self.auth("source"),
                            json=event(ident, seconds, value)).status_code, 200)
        submit("early", 5, 9)
        self.assertIsNone(advance_once(Adapter(), policy))
        submit("insufficient", 12, 4)
        self.assertIsNone(advance_once(Adapter(), policy))
        submit("growth-ready", 13, 8)
        receipt = advance_once(Adapter(), policy)
        self.assertIn("c", self.store.snapshot("demo", receipt["snapshot"])["graph"]["nodes"])
        self.assertIsNone(advance_once(Adapter(), policy))
        self.assertNotIn("c", self.store.snapshot("demo", self.base)["graph"]["nodes"])
        invalid = copy.deepcopy(policy)
        invalid["steps"][0]["conditions"][0]["operation"] = "eval"
        with self.assertRaises(TwinError):
            rules(invalid)
        cycle = copy.deepcopy(policy)
        cycle["steps"].append({"id": "cycle", "not_before": stamp(20), "from_graph": graph("a", "b", "c"),
                               "to_graph": graph("a", "b"), "conditions": []})
        with self.assertRaisesRegex(TwinError, "INVALID_RULE_CHAIN"):
            rules(cycle)

    def test_diagnostic_is_read_only_and_matches_controller(self):
        client, headers = self.client, self.auth("admin")
        class Adapter:
            def call(self, method, path, body=None):
                response = client.request(method, path, headers=headers, json=body)
                if response.status_code != 200:
                    raise TwinError(response.json()["error"], response.status_code)
                return response.json()
        policy = {"twin": "demo", "steps": [{"id": "growth", "not_before": stamp(10),
                   "from_graph": graph("a", "b"), "to_graph": graph("a", "b", "c"),
                   "conditions": [{"node": "a", "metric": "signal", "source": "source",
                                   "unit": "units", "operation": "gte", "value": 5, "max_age_seconds": 2}]}]}
        adapter = Adapter()
        self.assertEqual(inspect_next(adapter, policy)["status"], "WAITING_TIME")
        self.assertEqual(inspect_next(adapter, policy)["requests"][0]["reason"], "MISSING")
        self.assertEqual(self.store.head("demo", "actual")["id"], self.base)
        self.store.observe("demo", "source", event("low", 12, 4))
        before = self.store.head("demo", "actual")["id"]
        result = inspect_next(adapter, policy)
        self.assertEqual(result["status"], "WAITING_EVIDENCE")
        self.assertEqual(result["requests"][0]["reason"], "CONDITION_NOT_MET")
        self.assertNotIn("value", result["requests"][0])
        self.assertEqual(self.store.head("demo", "actual")["id"], before)
        self.assertIsNone(advance_once(adapter, policy))
        self.store.observe("demo", "source", event("high", 13, 8))
        self.assertEqual(inspect_next(adapter, policy)["status"], "READY")
        advance_once(adapter, policy)
        self.assertEqual(inspect_next(adapter, policy)["status"], "COMPLETE")
        self.store.evolve("demo", "admin", "actual", {"request_id": "other", "expected_head":
                          self.store.head("demo", "actual")["id"], "time": stamp(14), "graph": graph("a")})
        self.assertEqual(inspect_next(adapter, policy)["status"], "UNPLANNED_GRAPH")

    def test_evidence_reasons(self):
        checks = [{"node": "a", "metric": "signal", "source": "source", "unit": "units",
                   "operation": "gte", "value": 5, "max_age_seconds": 2}]
        good = {"source": "source", "unit": "units", "value": 6, "observed_at": stamp(10)}
        for patch, reason in [({"source": "other"}, "SOURCE_MISMATCH"), ({"unit": "other"}, "UNIT_MISMATCH"),
                              ({"value": "none"}, "NONNUMERIC"), ({"observed_at": stamp(1)}, "STALE"),
                              ({"value": 4}, "CONDITION_NOT_MET"), ({}, None)]:
            with self.subTest(reason=reason):
                state = {"nodes": {"a": {"metrics": {"signal": {**good, **patch}}}}}
                result = unmet_conditions(state, checks, stamp(11))
                self.assertEqual(result[0]["reason"] if result else None, reason)

    def test_rule_cas_loses_to_newer_observation(self):
        client, headers = self.client, self.auth("admin")
        store = self.store
        store.observe("demo", "source", event("first", 20, 10))
        class RacingAdapter:
            def call(self, method, path, body=None):
                if method == "POST":
                    store.observe("demo", "source", event("changed", 21, 0))
                response = client.request(method, path, headers=headers, json=body)
                if response.status_code != 200:
                    raise TwinError(response.json()["error"], response.status_code)
                return response.json()
        policy = {"twin": "demo", "steps": [{"id": "growth", "not_before": stamp(10),
                    "from_graph": graph("a", "b"), "to_graph": graph("a", "b", "c"),
                    "conditions": [{"node": "a", "metric": "signal", "source": "source",
                                    "unit": "units", "operation": "gte", "value": 5, "max_age_seconds": 2}]}]}
        with self.assertRaisesRegex(TwinError, "STALE_HEAD"):
            advance_once(RacingAdapter(), policy)
        self.assertNotIn("c", store.head("demo", "actual")["graph"]["nodes"])
        self.assertIsNone(advance_once(RacingAdapter(), policy))
