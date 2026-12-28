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
