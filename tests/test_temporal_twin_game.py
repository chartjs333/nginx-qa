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
from nginx_qa.temporal_twin_organs import organ_graph, simulate, MODELS
from nginx_qa import temporal_twin_development as life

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
        art = self.client.get("/game/development.webp")
        self.assertEqual(art.status_code, 200)
        self.assertEqual(art.headers["content-type"], "image/webp")
        self.assertEqual(art.content[8:12], b"WEBP")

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

    def post_stage(self, base, ident):
        return self.client.post(GAME+"/development", headers=self.auth(),
                                json={"request_id": ident, "base": base})

    def info(self, base):
        result = self.client.get(GAME+"/development/"+base, headers=self.auth())
        self.assertEqual(result.status_code, 200, result.text)
        return result.json()

    def certify(self, row):
        # Explicit trusted fixture. Live native protocol is tested separately.
        proof = self.proof(row)
        result = self.game.apply_verified(TWIN, row["id"], proof)["result"]
        self.assertEqual(result, self.game.apply_verified(TWIN, row["id"], proof)["result"])
        return result

    def test_development_full_life_and_immutable_lineage(self):
        base = self.initial
        initial_state = self.store.snapshot(TWIN, base)
        snapshots = [base]
        self.assertEqual(self.info(base)["current"]["id"], "cell")
        for i in range(1,len(life.STAGES)):
            stage = life.STAGES[i][0]
            response = self.post_stage(base,"life-"+stage)
            self.assertEqual(response.status_code,200,response.text)
            row = response.json()
            self.assertEqual(row["status"],"pending")
            task=marker(self.game.get(TWIN,row["id"]))
            self.assertEqual(task["development"]["stage"],stage)
            self.assertNotIn("origin",task["development"])
            self.assertNotIn("time",task)
            self.assertEqual(self.post_stage(base,"life-"+stage).json()["id"],row["id"])
            self.assertEqual(self.post_stage(base,"duplicate-"+stage).status_code,409)
            self.assertEqual(self.info(base)["next"]["status"],"pending")
            self.assertEqual(self.client.post(GAME+"/scenarios/"+row["id"]+"/select",
                                              headers=self.auth(),json={}).status_code,409)
            result = self.certify(row)
            new = self.store.snapshot(TWIN,result["snapshot"])
            expected_nodes, expected_links = life.topology(i)
            self.assertEqual(new["parent"],base)
            self.assertEqual(new["mode"],"simulation")
            self.assertEqual(set(new["graph"]["nodes"]),expected_nodes)
            self.assertEqual({(e["from"],e["to"]) for e in new["graph"]["edges"]},expected_links)
            self.assertEqual(new["change"]["development"]["stage"],stage)
            self.assertEqual(new["change"]["development"]["origin"],self.initial)
            previous=self.store.snapshot(TWIN,base)
            self.assertGreater(new["time"],previous["time"])
            for ident in set(previous["graph"]["nodes"]) & expected_nodes:
                self.assertEqual(new["graph"]["nodes"][ident]["active_since"],
                                 previous["graph"]["nodes"][ident]["active_since"])
            for node in expected_nodes:
                self.assertEqual(len(self.store.projection(TWIN,new["id"],node)["organ_model"]["outputs"]),4)
            self.assertEqual(self.info(base)["next"]["result"],result)
            base=new["id"]
            snapshots.append(base)
            self.assertEqual(self.info(base)["current"]["id"],stage)
            self.assertEqual(self.game.plan(TWIN)["snapshot"],base)
            self.assertEqual(self.store.head(TWIN,"actual")["id"],self.initial)
        info=self.info(base)
        self.assertIsNone(info["next"])
        self.assertFalse(info["validated"])
        self.assertEqual([r["snapshot"] for r in info["lineage"]],snapshots)
        self.assertEqual(self.post_stage(base,"past-adult").status_code,409)
        fetus=self.store.snapshot(TWIN,snapshots[life.INDEX["fetus"]])
        newborn=self.store.snapshot(TWIN,snapshots[life.INDEX["birth"]])
        self.assertIn("placenta",fetus["graph"]["nodes"])
        self.assertNotIn("placenta",newborn["graph"]["nodes"])
        self.assertIn(("lung","circulation"),life.topology(life.INDEX["birth"])[1])
        self.assertEqual(self.store.snapshot(TWIN,self.initial),initial_state)
        self.assertEqual(len(self.game.list(TWIN)),9)
        first=self.info(self.initial)
        self.assertEqual(first["lineage"][0]["stage"],"cell")
        self.assertEqual(first["next"]["result"]["snapshot"],snapshots[1])

    def test_development_access_skip_replay_blocked_and_concurrency(self):
        from concurrent.futures import ThreadPoolExecutor
        from nginx_qa.temporal_twin import TwinError
        endpoint=GAME+"/development"
        data={"request_id":"next","base":self.initial}
        self.assertEqual(self.client.get(endpoint+"/"+self.initial).status_code,401)
        self.assertEqual(self.client.post(endpoint,headers=self.auth("source"),json=data).status_code,403)
        self.assertEqual(self.client.post(endpoint,headers=self.auth("admin"),json=data).status_code,403)
        for field,value in (("stage","adult"),("graph",topology("genome","heart")),("time",TIME)):
            self.assertEqual(self.client.post(endpoint,headers=self.auth(),json={**data,field:value}).status_code,400)
        self.assertEqual(self.client.post(endpoint,headers=self.auth(),json={**data,"base":"a"*64}).status_code,404)
        self.assertEqual(self.client.get("/v1/twins/other/game/development/"+self.initial,
                                         headers=self.auth()).status_code,403)
        def request(i):
            try:
                return self.game.propose_development(TWIN,"player",{"request_id":"race-"+str(i),"base":self.initial})
            except TwinError as e:
                return e.code
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(request,range(2)))
        result=next(r for r in results if isinstance(r,dict))
        self.assertIn("DEVELOPMENT_ALREADY_REQUESTED",results)
        self.assertEqual(len(self.game.list(TWIN)),1)
        self.game.block(TWIN,result["id"],"NATIVE_SPRINT_BLOCKED")
        self.assertEqual(self.info(self.initial)["next"]["status"],"blocked")
        retry=self.post_stage(self.initial,"retry")
        self.assertEqual(retry.status_code,200,retry.text)
        self.assertNotEqual(retry.json()["id"],result["id"])
        self.assertEqual(self.post_stage(self.initial,"retry").json()["id"],retry.json()["id"])
        self.assertEqual(self.info(self.initial)["next"]["status"],"pending")
        self.assertEqual(self.post_stage(self.initial,"duplicate").status_code,409)
        self.assertEqual(self.client.post(GAME+"/scenarios",headers=self.auth(),
            json={**self.proposal("retry"),"development":{"stage":"adult"}}).status_code,400)

    def test_development_correction_and_free_branches(self):
        first=self.post_stage(self.initial,"division").json()
        division=self.certify(first)["snapshot"]
        snap=self.store.snapshot(TWIN,division)
        corrected=copy.deepcopy(life.document(snap["graph"]))
        next(n for n in corrected["nodes"] if n["id"]=="cellular")["params"]["level"]=0.7
        row=self.submit({"request_id":"correct-division","base":division,"time":snap["time"],
                         "graph":corrected,"parent":first["id"]})
        fix=self.certify(row)["snapshot"]
        info=self.info(fix)
        self.assertEqual(info["current"]["id"],"division")
        self.assertEqual(info["lineage"][-1]["snapshot"],fix)
        step=self.post_stage(fix,"embryo")
        self.assertEqual(step.status_code,200,step.text)
        embryo=self.certify(step.json())["snapshot"]
        self.assertAlmostEqual(self.store.snapshot(TWIN,embryo)["graph"]["nodes"]["cellular"]["params"]["level"],0.78)
        self.assertEqual(self.store.snapshot(TWIN,division)["graph"]["nodes"]["cellular"]["params"]["level"],0.25)
        # A manually invented graph is still legal in the free sandbox but
        # must never be labelled a reviewed curriculum milestone.
        free=self.submit({"request_id":"free","base":division,"time":snap["time"],
                          "graph":topology("genome","heart"),"parent":first["id"]})
        free_snap=self.certify(free)["snapshot"]
        self.assertIsNone(self.info(free_snap)["current"])
        self.assertEqual(self.post_stage(free_snap,"skip").status_code,409)
        self.assertEqual(self.store.head(TWIN,"actual")["id"],self.initial)

    def test_physiology_artifact_profile_review_and_node_scope(self):
        from nginx_qa.temporal_twin_physiology import SOURCES
        base=self.initial
        self.assertEqual(self.client.get(GAME+"/physiology/catalog",headers=self.auth("reader")).status_code,403)
        catalog=self.client.get(GAME+"/physiology/catalog",headers=self.auth()).json()
        self.assertEqual(set(catalog["sources"]),set(SOURCES))
        # A nonadult or free-form scenario cannot request adult parameters.
        data={**self.proposal(),"physiology_profile":"activity"}
        self.assertEqual(self.client.post(GAME+"/scenarios",headers=self.auth(),json=data).status_code,409)
        for i in range(1,len(life.STAGES)):
            row=self.post_stage(base,"phys-life-"+str(i)).json();base=self.certify(row)["snapshot"]
        adult=self.store.snapshot(TWIN,base)
        rest=self.game.physiology_for_snapshot(TWIN,base)
        self.assertEqual(rest["provenance"],"reviewed-artifact")
        self.assertEqual(rest["profile"],"rest")
        self.assertEqual(rest["nodes"]["heart"]["quantities"]["cardiac_output"]["value"],5.04)
        body={"request_id":"phys-profile","base":base,"parent":adult["change"]["scenario"],"time":adult["time"],"graph":life.document(adult["graph"]),"physiology_profile":"activity"}
        bad={**body,"request_id":"bad-profile","physiology_profile":{"patient":"private"}}
        self.assertEqual(self.client.post(GAME+"/scenarios",headers=self.auth(),json=bad).status_code,409)
        row=self.submit(body);self.assertEqual(self.submit(body),row)
        self.assertEqual(self.game.physiology_for_snapshot(TWIN,base),rest)
        challenge=marker(self.game.get(TWIN,row["id"]))["physiology_challenge"]
        self.assertEqual(challenge["profile"],"activity")
        proof=self.proof(row);bad_proof=copy.deepcopy(proof);bad_proof["marker"]["physiology_challenge"]["report_sha256"]="0"*64
        with self.assertRaisesRegex(TwinError,"NATIVE_PROOF_MISMATCH"):self.game.apply_verified(TWIN,row["id"],bad_proof)
        result=self.game.apply_verified(TWIN,row["id"],proof)["result"]
        data=self.client.get(GAME+"/snapshots/"+result["snapshot"],headers=self.auth()).json()
        self.assertEqual(data["physiology"]["profile"],"activity")
        self.assertEqual(data["physiology"]["nodes"]["heart"]["quantities"]["cardiac_output"]["value"],8.085)
        node_api=ROOT+"/snapshots/"+result["snapshot"]+"/nodes/"
        local=self.client.get(node_api+"heart",headers=self.auth("module")).json()["physiology"]
        self.assertNotIn("nodes",local);self.assertNotIn("reference_inputs",local)
        self.assertEqual(self.client.get(node_api+"lung",headers=self.auth("module")).status_code,403)
        self.assertEqual(self.game.physiology_for_snapshot(TWIN,base),rest)
        self.assertEqual(self.store.head(TWIN,"actual")["id"],self.initial)
        # Profile survives another correction; no change to the earlier report.
        same={**body,"request_id":"phys-inherit","base":result["snapshot"],"parent":row["id"]}
        del same["physiology_profile"]
        inherited=self.certify(self.submit(same))["snapshot"]
        self.assertEqual(self.game.physiology_for_snapshot(TWIN,inherited)["profile"],"activity")

    def test_dense_legacy_graph_retains_quota_and_review_challenge(self):
        from tools.evaluate_temporal_twin_task import calculate
        ids=["heart-"+str(i) for i in range(1,33)]
        doc={"nodes":[organ(i,"heart") for i in ids],
             "edges":[{"from":a,"to":b,"relation":"signal"} for a in ids for b in ids]}
        row=self.submit({**self.proposal("dense"),"graph":doc})
        proposal=self.game.get(TWIN,row["id"])["proposal"]
        self.assertEqual(proposal["format"],2)
        task=marker(self.game.get(TWIN,row["id"]))
        report=calculate(task)
        self.assertEqual(report["link_scope"],"omitted-large-generic-graph")
        saved=self.certify(row)["snapshot"]
        self.assertEqual(self.game.physiology_for_snapshot(TWIN,saved),{**report,"provenance":"reviewed-artifact"})
        self.assertEqual(len(self.store.snapshot(TWIN,saved)["graph"]["edges"]),1024)

    def test_legacy_pending_and_historical_artifact_preserved(self):
        # Emulate a pending v1 registry entry written before physiology existed.
        # This is test DB construction, not a migration or production rewrite.
        body=self.proposal("legacy-pending")
        state=organ_graph(body["graph"],body["time"])
        data={"format":1,"synthetic":True,"base":body["base"],"time":body["time"],"graph":body["graph"],"parent":None,"simulation":simulate(state)}
        from nginx_qa.temporal_twin import instant
        data["time"]=instant(data["time"])
        with self.store.tx(write=True) as c:
            artifact=self.game._put(c,TWIN,data)
            ident=digest([TWIN,"player",body["request_id"],artifact])
            c.execute("INSERT INTO game_scenarios(twin,id,actor,request_id,fingerprint,artifact,status) VALUES(?,?,?,?,?,?,'pending')",(TWIN,ident,"player",body["request_id"],digest(body),artifact))
        row=self.game.get(TWIN,ident)
        self.assertNotIn("physiology_challenge",marker(row))
        result=self.certify(row)
        saved=self.game.artifact(TWIN,result["artifact"])
        self.assertNotIn("physiology",saved)
        self.assertEqual(saved,simulate(state))
        preview=self.game.physiology_for_snapshot(TWIN,result["snapshot"])
        self.assertEqual(preview["provenance"],"reference-preview")
        self.assertIsNone(preview["profile"])
        self.assertEqual(self.game.artifact(TWIN,artifact),data)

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
    def test_life_catalog_matches_all_stage_models_and_bounded_outputs(self):
        from tools.render_temporal_twin_life import render
        from nginx_qa.temporal_twin_organs import model
        catalog=render("nginxqa-server:local")
        self.assertEqual(set(catalog),set().union(*(life.topology(i)[0] for i in range(len(life.STAGES)))))
        self.assertEqual(set(catalog),MODELS)
        for ident in MODELS:
            for inp in (0.0,0.5,1.0):
                for level in (0.0,0.5,1.0):
                    for gain in (0.0,0.5,1.0):
                        node={"kind":"organ-model","module":ident,"params":{"level":level,"gain":gain}}
                        self.assertTrue(0<=model(node,inp)<=1)
        self.assertEqual(life.topology(0),({"genome"},set()))
        self.assertNotIn("placenta",life.topology(len(life.STAGES)-1)[0])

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
