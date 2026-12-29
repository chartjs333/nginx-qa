import copy
import hashlib
from pathlib import Path
import secrets
import tempfile
import unittest
import uuid

from fastapi.testclient import TestClient

from nginx_qa.temporal_twin import Store, TwinError, digest
from nginx_qa.temporal_twin_http import Policy, create_app
from nginx_qa.temporal_twin_game import Game
from nginx_qa.temporal_twin_native import marker, reviewed_result
from nginx_qa.temporal_twin_organs import organ_graph, simulate

TWIN = "synthetic-person"
TIME = "2000-01-01T00:00:00Z"
ROOT = "/v1/twins/" + TWIN
GAME = ROOT + "/game"


def organ(ident, module=None, level=0.5):
    return {"id": ident, "kind": "organ-model", "module": module or ident, "params": {"level": level, "gain": 0.6}}


def topology(*nodes):
    return {"nodes": [organ(n) for n in nodes], "edges": [{"from": a, "to": b, "relation": "signal"}
                                                          for a, b in zip(nodes, nodes[1:])]}


def policy_for(tokens):
    return {"actors": {role: {"sha256": hashlib.sha256(token.encode()).hexdigest(), "role": role,
                       "enabled": True, "twins": [TWIN], **({"scope": {"genome": ["progress"]}} if role == "source" else {})}
                       for role, token in tokens.items()}}


class GameContract:
    def setUp(self):
        self.store = self.make_store()
        self.game = Game(self.store)
        self.game.initialize()
        self.game.initialize()  # idempotent additive migration
        self.initial = self.store.create(TWIN, "admin", {"request_id": "create", "time": TIME,
                                          "graph": topology("genome")})["snapshot"]
        self.tokens = {r: secrets.token_hex(32) for r in ("player", "admin", "source", "reader", "operator", "module")}
        self.policy = policy_for(self.tokens)
        self.policy["actors"]["module"].update(scope=["heart"], branches=[], game_scenarios=True)
        self.client = TestClient(create_app(self.store, lambda: Policy(self.policy), self.game))

    def auth(self, role="player"):
        return {"Authorization": "Bearer " + self.tokens[role]}

    def proposal(self, ident="correct-1", base=None, nodes=("genome", "heart"), parent=None):
        return {"request_id": ident, "base": base or self.initial, "time": "2000-01-02T00:00:00Z",
                "graph": topology(*nodes), **({"parent": parent} if parent else {})}

    def submit(self, body=None):
        r = self.client.post(GAME + "/scenarios", json=body or self.proposal(), headers=self.auth())
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def proof(self, row):
        # Pure transaction test: the production bridge's native proof is
        # separately qualified with actual intake and AgentProtocol.
        binding = {"project": "9002", "sprint": "test-sprint", "intake": "test-intake", "source_commit": "a"*40}
        self.game.bind(TWIN, row["id"], binding)
        return {"binding": binding, "result_key": "test-result", "commit": "b"*40, "bundle": "c"*64,
                "reviewers": ["review-a", "review-b"], "marker": marker(self.game.get(TWIN, row["id"]))}

    def test_game_illustration_and_same_origin_assets(self):
        page = self.client.get("/game")
        self.assertIn("img-src 'self'", page.headers["content-security-policy"])
        self.assertIn('src="/game/body.webp"', page.text)
        self.assertIn('src="/game/app.js"', page.text)
        image = self.client.get("/game/body.webp")
        self.assertEqual(image.status_code, 200)
        self.assertEqual(image.headers["content-type"], "image/webp")
        self.assertEqual(image.content[:4], b"RIFF")
        self.assertEqual(image.content[8:12], b"WEBP")
        self.assertEqual(image.headers["x-content-type-options"], "nosniff")

    def test_game_routes_scope_revocation_and_immutable_proposals(self):
        self.assertEqual(self.client.get("/game").status_code, 200)
        self.assertIn("Цифровой организм", self.client.get("/game").text)
        self.assertIn("frame-ancestors 'none'", self.client.get("/game").headers["content-security-policy"])
        self.assertEqual(self.client.get(GAME + "/history").status_code, 401)
        self.assertEqual(self.client.get(GAME + "/history", headers=self.auth("reader")).status_code, 403)
        self.assertEqual(self.client.get("/v1/twins/other/game/history", headers=self.auth()).status_code, 403)
        self.assertEqual(self.client.post(ROOT + "/observations", headers=self.auth(), json={}).status_code, 403)
        row = self.submit()
        self.assertEqual(self.submit()["id"], row["id"])
        self.assertEqual(self.client.post(GAME + "/scenarios", headers=self.auth(),
                                          json=self.proposal(nodes=("genome","lung"))).status_code, 409)
        self.assertEqual(self.client.post(GAME + "/scenarios/"+row["id"]+"/approve", headers=self.auth(), json={}).status_code, 404)
        self.assertEqual(self.client.post(GAME + "/scenarios/"+row["id"]+"/select", headers=self.auth(), json={}).status_code, 409)
        self.assertEqual(self.client.get(GAME + "/plan", headers=self.auth("operator")).status_code, 404)
        self.assertEqual(self.client.get(GAME + "/artifacts/"+row["artifact"], headers=self.auth()).status_code, 403)
        artifact = self.client.get(GAME + "/artifacts/"+row["artifact"], headers=self.auth("admin")).json()
        self.assertEqual(digest(artifact), row["artifact"])
        self.policy["actors"]["player"]["enabled"] = False
        self.assertEqual(self.client.get(GAME + "/scenarios", headers=self.auth()).status_code, 401)
        self.assertEqual(self.store.head(TWIN, "actual")["id"], self.initial)

    def test_reviewed_scenario_fork_replay_parent_and_artifact_integrity(self):
        row = self.submit()
        proof = self.proof(row)
        bad = {**proof, "reviewers": ["same", "same"]}
        with self.assertRaisesRegex(TwinError, "REVIEW_QUORUM_REQUIRED"):
            self.game.apply_verified(TWIN, row["id"], bad)
        self.assertEqual(self.game.get(TWIN, row["id"])["status"], "submitted")
        result = self.game.apply_verified(TWIN, row["id"], proof)["result"]
        self.assertEqual(result, self.game.apply_verified(TWIN, row["id"], proof)["result"])
        snap = self.store.snapshot(TWIN, result["snapshot"])
        self.assertEqual(snap["mode"], "simulation")
        self.assertEqual(snap["parent"], self.initial)
        self.assertEqual(set(snap["graph"]["nodes"]), {"genome", "heart"})
        self.assertEqual(self.store.head(TWIN, "actual")["id"], self.initial)
        self.assertEqual(digest(self.game.artifact(TWIN, result["artifact"])), result["artifact"])
        projection = self.store.projection(TWIN, result["snapshot"], "heart")
        self.assertEqual(len(projection["organ_model"]["outputs"]), 4)
        self.assertEqual(self.client.get(GAME+"/plan", headers=self.auth("operator")).json()["snapshot"], result["snapshot"])
        endpoint = ROOT+"/snapshots/"+result["snapshot"]+"/nodes/"
        self.assertEqual(self.client.get(endpoint+"heart", headers=self.auth("module")).status_code, 200)
        self.assertEqual(self.client.get(endpoint+"genome", headers=self.auth("module")).status_code, 403)
        child = self.submit(self.proposal("correct-2", result["snapshot"], ("genome","heart","lung"), row["id"]))
        child_result = self.game.apply_verified(TWIN, child["id"], self.proof(child))["result"]
        self.assertEqual(len(self.store.snapshot(TWIN, child_result["snapshot"])["graph"]["nodes"]), 3)
        self.assertEqual(len(self.store.snapshot(TWIN, result["snapshot"])["graph"]["nodes"]), 2)
        self.assertEqual(self.game.plan(TWIN)["snapshot"],child_result["snapshot"])
        self.assertEqual(self.client.post(GAME+"/scenarios/"+row["id"]+"/select",headers=self.auth(),json={}).status_code,200)
        self.assertEqual(self.game.plan(TWIN)["snapshot"],result["snapshot"])
        bad_parent = self.proposal("bad-parent", self.initial, parent=row["id"])
        self.assertEqual(self.client.post(GAME + "/scenarios", headers=self.auth(), json=bad_parent).status_code, 409)
        with self.store.tx(write=True) as c:
            c.execute("UPDATE game_artifacts SET body='{}' WHERE twin=? AND id=?", (TWIN, result["artifact"]))
        with self.assertRaisesRegex(TwinError, "ARTIFACT_INTEGRITY"):
            self.game.artifact(TWIN, result["artifact"])

    def test_unapproved_model_and_source_channel(self):
        value = self.proposal()
        value["graph"]["nodes"][1]["params"]["level"] = 9
        self.assertEqual(self.client.post(GAME+"/scenarios", headers=self.auth(), json=value).status_code, 400)
        value = self.proposal()
        value["graph"]["nodes"][1]["module"] = "unknown-image"
        self.assertEqual(self.client.post(GAME+"/scenarios", headers=self.auth(), json=value).status_code, 400)
        value = self.proposal()
        value["graph"]["nodes"][1]["id"] = "arbitrary-identifier"
        value["graph"]["edges"][0]["to"] = "arbitrary-identifier"
        self.assertEqual(self.client.post(GAME+"/scenarios",headers=self.auth(),json=value).status_code,400)
        observation = {"event_id": "one", "observed_at": "2000-01-01T01:00:00Z", "node": "genome",
                       "measurements": {"progress": {"value": 0.6, "unit": "synthetic-unit"}}}
        self.assertEqual(self.client.post(ROOT+"/observations", headers=self.auth("source"), json=observation).status_code, 200)
        self.assertEqual(self.store.head(TWIN,"actual")["graph"]["nodes"]["genome"]["metrics"]["progress"]["value"], 0.6)


class LocalGameTests(GameContract, unittest.TestCase):
    def make_store(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        store = Store(identity=str(uuid.uuid4()), sqlite_path=Path(temp.name).resolve()/"twin")
        store.initialize()
        return store


class ModelAndProofTests(unittest.TestCase):
    def test_feedback_is_order_independent_and_model_specific(self):
        doc = topology("genome", "heart", "lung")
        doc["edges"].append({"from": "lung", "to": "heart", "relation": "signal"})
        first = simulate(organ_graph(doc, TIME))
        doc["nodes"].reverse()
        doc["edges"].reverse()
        self.assertEqual(first, simulate(organ_graph(doc, TIME)))
        self.assertNotEqual(first["ticks"][-1]["heart"], first["ticks"][-1]["lung"])
        self.assertFalse(first["validated"])

    def test_quorum_requires_real_terminal_binding(self):
        state = {"legacy_status": "completed", "assignments": [{"assignment_id": "build", "status": "completed", "occurrence_id": "occ", "node_id": "build"}]}
        domain = {"workflow": {"transition_tokens": [{"status": "terminal", "result_key": "r", "source_occurrence_id": "occ", "source_node_id": "build"}]},
                  "result_receipts": [{"result_key":"r", "outcome":"DONE", "assignment_id":"build", "result_commit":"a"*40}],
                  "review_assignments": [{"assignment_id": str(i), "result_key": "r", "source_assignment_id": "build",
                  "reviewer_id": str(i), "reviewer_phone": str(i), "status":"decided", "decision":"APPROVE",
                  "result_commit": "a"*40} for i in (1,2)],
                  "reviews": [{"assignment_id":str(i), "result_key":"r", "decision":"APPROVE"} for i in (1,2)]}
        self.assertEqual(reviewed_result(state, domain)[1], ["1","2"])
        for change in ("phone","decision","commit","missing","terminal","occurrence"):
            corrupt = copy.deepcopy(domain)
            if change == "phone":
                corrupt["review_assignments"][0]["reviewer_phone"] = "2"
            elif change == "decision":
                corrupt["reviews"][0]["decision"] = "REJECT"
            elif change == "commit":
                corrupt["review_assignments"][0]["result_commit"] = "b"*40
            elif change == "missing":
                corrupt["reviews"].pop()
            elif change == "occurrence":
                corrupt["workflow"]["transition_tokens"][0]["source_occurrence_id"] = "different"
            else:
                corrupt["workflow"]["transition_tokens"].append(corrupt["workflow"]["transition_tokens"][0])
            with self.subTest(change=change), self.assertRaises(TwinError):
                reviewed_result(state, corrupt)
