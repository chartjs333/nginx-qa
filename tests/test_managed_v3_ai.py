"""Real Git/SQLite and HTTP contract (model fixture, not a real LLM)."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import threading
import unittest
from unittest.mock import patch

from nginx_qa import managed_v3_ai as ai
from nginx_qa.managed_v3_backup import validate_snapshot
from nginx_qa.managed_git_safety import SecretPolicy
from nginx_qa.managed_git_safety import git
from nginx_qa.managed_v3_publication import bundle_repo
from nginx_qa.managed_v3_workflow import review
from tests import test_managed_v3_merge_gate as fixture


class ModelFixture(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            body=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.path=="/v1/responses" and "Authorization" not in self.headers
            assert body["store"] is False and body["text"]["format"]["strict"] is True
            assert "tools" not in body
            data=json.loads(body["input"])
            self.server.calls.append(data)
            content="left and right, candidate round "+str(data["round"])+"\n"
            proposal={"edits":[{"path":"shared.txt","content":content}]}
            result={"status":"completed","output":[{"type":"message","role":"assistant",
                    "content":[{"type":"output_text","text":json.dumps(proposal)}]}]}
            raw=json.dumps(result).encode()
            self.send_response(200);self.send_header("Content-Length",str(len(raw)));self.end_headers()
            self.wfile.write(raw)
        except (AssertionError,ValueError,KeyError):
            self.send_error(400)
    def log_message(self,*args):
        pass


class AIGateTests(unittest.TestCase):
    def setUp(self):
        self.f=fixture.MergeGateTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.f.seed(True)
        self.outbox=self.f.root/"outbox";self.outbox.mkdir()
        self.config={**fixture.CONFIG,"ai":{"repositories":["example.invalid/org/repo"],
                "model":"fixture-model","max_repair_cycles":2,"timeout_seconds":90}}
        env=patch.dict(os.environ,{"NGINX_QA_MANAGED_AI_OUTBOX":str(self.outbox)})
        env.start();self.addCleanup(env.stop)
        self.assertTrue(self.f.step(self.config))
        self.assertTrue(self.f.step(self.config))

    def start_server(self):
        server=ThreadingHTTPServer(("127.0.0.1",0),ModelFixture)
        server.calls=[]
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        self.addCleanup(server.server_close);self.addCleanup(server.shutdown)
        return server

    def run_broker(self,server):
        ai.broker_once(self.f.store.path,self.f.store.artifacts,self.outbox,self.config,
                       "http://127.0.0.1:"+str(server.server_port)+"/v1/responses",None,test=True)
    def test_native_failure_and_review_reject_require_fresh_exact_verification(self):
        server=self.start_server()
        gate=self.f.gate(); self.assertEqual(gate["phase"],"awaiting_ai")
        req=gate["ai_request"]
        self.run_broker(server);self.run_broker(server)
        self.assertEqual(len(server.calls),1)
        self.assertTrue(self.f.step(self.config));self.assertEqual(self.f.gate()["phase"],"awaiting_verification")
        self.assertTrue(self.f.step(self.config));first=self.f.gate()
        with self.f.store.connect() as c:
            c.execute("UPDATE attempts SET phase='failed' WHERE assignment=?",(first["assignment"],))
        self.assertTrue(self.f.step(self.config));self.assertEqual(self.f.gate()["repair_cycle"],1)
        self.assertEqual(self.f.gate()["phase"],"awaiting_ai")
        self.run_broker(server)
        self.assertTrue(self.f.step(self.config));self.assertTrue(self.f.step(self.config))
        self.f.complete()
        second=self.f.gate(); reviews=self.f.status()["active_reviews"]
        review(self.f.store,self.f.project,self.f.sprint,reviews[0]["assignment_id"],reviews[0]["reviewer_id"],"APPROVE")
        review(self.f.store,self.f.project,self.f.sprint,reviews[1]["assignment_id"],reviews[1]["reviewer_id"],"REJECT","Keep both behaviors and improve validation.")
        self.assertEqual(self.f.gate()["repair_cycle"],2)
        self.assertFalse(self.f.status()["active_reviews"])
        self.run_broker(server)
        self.assertEqual(server.calls[-1]["feedback"],"Keep both behaviors and improve validation.")
        self.assertTrue(self.f.step(self.config));self.assertTrue(self.f.step(self.config))
        self.f.complete()
        third=self.f.gate()
        self.assertNotEqual(second["verification_generation"],third["verification_generation"])
        self.assertNotEqual(second["head"],third["head"])
        self.assertTrue(all(t["status"]=="available" for t in self.f.status()["tokens"]))
        self.f.reviews()
        self.assertTrue(self.f.step(self.config))
        self.assertEqual(self.f.gate()["phase"],"dispatched")
        self.assertEqual(len(server.calls),3)
        self.assertEqual(len(self.f.gate()["repair_history"]),2)
        self.run_broker(server)
        self.assertFalse(list(self.outbox.glob("*.json")))
        self.assertFalse(list(self.outbox.glob("*.claim")))
        with bundle_repo(self.f.store.artifacts/(third["artifact"]+".bundle"),head=third["head"]) as (repo,_):
            self.assertEqual(git(repo,"show",third["head"]+":shared.txt").stdout,b"left and right, candidate round 2\n")
            self.assertEqual(git(repo,"rev-list","--parents","-n","1",third["head"]).stdout.decode().split(),
                             [third["head"],*gate["parents"]])
            # Neither the unresolved seed nor an earlier rejected proposal
            # becomes reachable from the final merge's Git history.
            for rejected in (gate["head"],first["head"],second["head"]):
                self.assertEqual(git(repo,"cat-file","-t",rejected,allowed=(0,128)).returncode,128)
            for parent in gate["parents"]:
                git(repo,"merge-base","--is-ancestor",parent,third["head"])

    def test_invalid_paths_stale_response_and_retry_budget_fail_closed(self):
        for edit in ({"path":"../escape","content":"x"},{"path":".git/config","content":"x"},
                     {"path":"shared.txt","content":"<<<<<<< unresolved\n"}):
            req=self.f.gate()["ai_request"]
            ai.atomic_json(self.outbox/(req["id"]+".json"),{"request":req["id"],"model":req["model"],"proposal":{"edits":[edit]}})
            self.assertTrue(self.f.step(self.config))
        gate=self.f.gate();self.assertEqual(gate["phase"],"blocked")
        self.assertEqual(len(gate["repair_history"]),3)
        self.assertTrue(all(t["status"]=="available" for t in self.f.status()["tokens"]))
        self.assertFalse(self.f.status()["active_reviews"])

    def test_revoked_policy_and_uncertain_request(self):
        server=self.start_server()
        req=self.f.gate()["ai_request"]
        ai.atomic_json(self.outbox/(req["id"]+".claim"),{"request":req["id"]})
        self.run_broker(server)
        self.assertEqual(server.calls,[])
        self.assertEqual(ai.read_response(req,self.outbox)["error"],"AI_REQUEST_INTERRUPTED")
        self.assertTrue(self.f.step(fixture.CONFIG))
        self.assertEqual(self.f.gate()["error"],"AI_POLICY_CHANGED")

    def test_refuses_unapproved_endpoint_before_network(self):
        with self.assertRaises(ValueError):
            ai.model_call(self.f.gate()["ai_request"],{}, "http://example.invalid/v1/responses",None,test=True)

    def test_backup_does_not_replay_uncertain_external_request(self):
        with self.assertRaisesRegex(ValueError,"AI requests settled"):
            validate_snapshot(self.f.store.path,self.f.store.artifacts)

    def test_egress_scanner_rejects_locally_allowlisted_secret(self):
        import hashlib
        value=b"synthetic-secret-for-unit-test"
        policy=SecretPolicy({"rules":{"custom-test":"synthetic-secret-for-unit-test"},
                             "allowlist":[{"rule":"custom-test","match_sha256":hashlib.sha256(value).hexdigest(),"reason":"local fixture"}]})
        with patch.object(SecretPolicy,"configured",return_value=policy):
            with self.assertRaisesRegex(ValueError,"AI_CONTEXT_SECRET"):
                ai.clean_text(value)
        with self.assertRaisesRegex(ValueError,"duplicate JSON"):
            ai.strict_json('{"edits":[],"edits":[]}')


class PhoneResolverTests(unittest.TestCase):
    """Real Git/SQLite/HTTP proposal path without the provider broker or key."""
    phone="2990"

    def setUp(self):
        import hashlib
        import secrets
        from fastapi.testclient import TestClient
        from nginx_qa.managed_v3_agent import AgentProtocol, ROLE_TOKEN_HEADER
        from nginx_qa.managed_v3_agent_http import create_app
        self.f=fixture.MergeGateTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.f.seed(True)
        self.config={**fixture.CONFIG,"ai":{"repositories":["example.invalid/org/repo"],
            "phone":self.phone,"max_repair_cycles":2,"timeout_seconds":120}}
        self.secret="seq."+secrets.token_urlsafe(32)
        self.launcher={ROLE_TOKEN_HEADER:self.secret}
        self.sessions={"one":{"project":self.f.project,"sprint":self.f.sprint,"phones":[self.phone,"2891","2892","2870"],
                           "token_sha256":hashlib.sha256(self.secret.encode()).hexdigest()}}
        self.client=lambda:TestClient(create_app(AgentProtocol(self.f.store,{},self.f.results,
                            sessions=self.sessions,integration=self.config)))
        self.header=ROLE_TOKEN_HEADER
        self.url="/api/v1/agents/whoami/repository"
        self.discovery={"git_address":"https://example.invalid/org/repo.git","lease_seconds":60}
        self.assertTrue(self.f.step(self.config))
        self.assertTrue(self.f.step(self.config))

    def claim(self,api,phone):
        response=api.post(self.url,json=self.discovery,headers=self.launcher)
        self.assertEqual(response.status_code,200,response.text)
        identity=response.json()
        self.assertEqual(identity["agent"]["phone"],phone)
        worker={self.header:identity["sequence"]["capability"]}
        ack={"id":identity["active_task"]["id"],"receipt":identity["delivery"]["receipt"]}
        return identity,worker,ack

    def uri(self,phone):
        return f"/api/v1/projects/{self.f.project}/agents/{phone}/whoami"

    def propose(self,source,expected_round,previous=None):
        from nginx_qa.managed_v3_publication import bundle_repo
        with self.client() as api:
            identity,worker,ack=self.claim(api,self.phone)
            context=identity["resolver_context"]
            self.assertEqual(context["round"],expected_round)
            self.assertEqual([f["path"] for f in context["files"]],["shared.txt"])
            self.assertEqual([p.replace("\r\n","\n") for p in context["files"][0]["parents"]],["left\n","right\n"])
            payload={"assignment_id":ack["id"],"proposal":{"edits":[{"path":"shared.txt","content":source}]}}
            if previous:
                self.assertEqual(api.post(self.uri(self.phone),json=payload,headers=previous).status_code,403)
            self.assertEqual(api.post(self.uri(self.phone),json=payload,headers=worker).status_code,428)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=ack,headers=worker).status_code,200)
            illegal={"assignment_id":ack["id"],"proposal":{"edits":[{"path":"../escape","content":"bad"}]}}
            self.assertEqual(api.post(self.uri(self.phone),json=illegal,headers=worker).status_code,422)
            answer=api.post(self.uri(self.phone),json=payload,headers=worker)
            self.assertEqual(answer.status_code,200,answer.text)
            self.assertTrue(api.post(self.uri(self.phone),json=payload,headers=worker).json()["deduplicated"])
            self.assertEqual(api.post(self.uri(self.phone),json={**payload,"proposal":{"edits":[
                {"path":"shared.txt","content":"different valid result\n"}]}},headers=worker).status_code,409)
        # Controller performs preflight, applies proposal and schedules verifier.
        for _ in range(4):
            if self.f.gate()["phase"]=="verifying":
                break
            self.assertTrue(self.f.step(self.config))
        gate=self.f.gate()
        self.assertEqual(gate["phase"],"verifying")
        with bundle_repo(self.f.store.artifacts/(gate["artifact"]+".bundle"),head=gate["head"],scratch=self.f.store.scratch) as (repo,_):
            self.assertEqual(git(repo,"rev-list","--parents","-n","1",gate["head"]).stdout.decode().split(),[gate["head"],*gate["parents"]])
        return worker,gate

    def decide(self,phone,decision,previous=None):
        with self.client() as api:
            identity,worker,ack=self.claim(api,phone)
            payload={"assignment_id":ack["id"],"status":decision}
            if decision=="REJECT":
                payload["feedback"]="Preserve both behaviors and add a clearer explanation."
            if previous:
                self.assertEqual(api.post(self.uri(phone),json=payload,headers=previous).status_code,403)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=ack,headers=worker).status_code,200)
            response=api.post(self.uri(phone),json=payload,headers=worker)
            self.assertEqual(response.status_code,200,response.text)
        return worker

    def test_phone_resolver_sequence_repair_and_final_review_no_key(self):
        with patch.object(ai,"model_call",side_effect=AssertionError("provider must not be used")):
            first_worker,first=self.propose("left only\n",0)
            with self.f.store.connect() as c:
                c.execute("UPDATE attempts SET phase='failed' WHERE assignment=?",(first["assignment"],))
            self.assertTrue(self.f.step(self.config))
            next_worker,second=self.propose("left and right\n",1,first_worker)
            self.f.complete()
            r1=self.decide("2891","APPROVE",next_worker)
            r2=self.decide("2892","REJECT",r1)
            final_worker,third=self.propose("left and right, verified combined behavior\n",2,r2)
            self.f.complete()
            r3=self.decide("2891","APPROVE",final_worker)
            self.decide("2892","APPROVE",r3)
            self.assertTrue(self.f.step(self.config))
        gate=self.f.gate()
        self.assertEqual(gate["phase"],"dispatched")
        self.assertEqual(len(gate["ai_proposals"]),3)
        self.assertEqual(len(gate["repair_history"]),2)
        self.assertNotEqual(first["head"],third["head"])
        self.assertNotEqual(second["head"],third["head"])
        self.assertTrue(all(t["status"]=="consumed" for t in self.f.status()["tokens"]))
        with self.f.store.connect() as c:
            self.assertEqual(c.execute("SELECT COUNT(*) FROM v3_phone_ai_responses WHERE body IS NULL").fetchone()[0],3)

    def test_paid_broker_never_claims_external_phone_request(self):
        outbox=self.f.root/"phone-outbox"
        outbox.mkdir()
        with patch.object(ai,"model_call",side_effect=AssertionError("unexpected model egress")) as model:
            ai.broker_once(self.f.store.path,self.f.store.artifacts,outbox,self.config,
                           "http://127.0.0.1:1/v1/responses",None,test=True)
            model.assert_not_called()
        self.assertFalse(list(outbox.glob("*.claim")))
        self.assertFalse(list(outbox.glob("*.json")))

    def test_phone_context_block_does_not_call_model_or_consume_budget(self):
        # The actual Git boundary cases are covered by AIBoundaryTests; ensure
        # the phone transport takes that same fail-closed controller path.
        with patch.object(ai,"phone_context",side_effect=ai.ContextBlocked("AI_BINARY_CONFLICT")), \
                patch.object(ai,"model_call",side_effect=AssertionError("provider must not be used")):
            self.assertTrue(self.f.step(self.config))
        gate=self.f.gate()
        self.assertEqual(gate["phase"],"blocked")
        self.assertEqual(gate["error"],"AI_BINARY_CONFLICT")
        self.assertEqual(gate.get("repair_cycle",0),0)
        self.assertTrue(all(t["status"]=="available" for t in self.f.status()["tokens"]))

    def test_phone_cannot_duplicate_graph_reviewer(self):
        config={**self.config,"ai":{**self.config["ai"],"phone":"2891"}}
        self.assertTrue(self.f.step(config))
        self.assertEqual(self.f.gate()["error"],"AI_RESOLVER_PHONE_COLLISION")
        self.assertEqual(self.f.gate()["phase"],"blocked")

    def test_phone_resolver_policy_change_and_stale_grant(self):
        with self.client() as api:
            identity,worker,ack=self.claim(api,self.phone)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=ack,headers=worker).status_code,200)
            self.assertTrue(self.f.step(fixture.CONFIG))
            self.assertEqual(self.f.gate()["phase"],"blocked")
            payload={"assignment_id":ack["id"],"proposal":{"edits":[{"path":"shared.txt","content":"left and right\n"}]}}
            self.assertIn(api.post(self.uri(self.phone),json=payload,headers=worker).status_code,(403,404,409))
        self.assertTrue(all(t["status"]=="available" for t in self.f.status()["tokens"]))
