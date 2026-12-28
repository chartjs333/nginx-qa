"""V3 protocol qualification with real SQLite, ASGI and verified Git bundles.

The fixture installs a minimal schema-valid v3 state and frozen logical graph;
full legacy export/import is separately exercised by AgentHTTPTests.
"""
import hashlib
import tempfile
import unittest
from pathlib import Path
from fastapi.testclient import TestClient

from nginx_qa.managed_git_safety import git, git_env
from nginx_qa.managed_runtime_v3 import RuntimeStore, canonical, digest, validate_state
from nginx_qa.managed_v3_publication import install_bundle
from nginx_qa.managed_v3_agent import AgentProtocol, ROLE_TOKEN_HEADER, stage_agent_result
from nginx_qa.managed_v3_agent_http import create_app, OPERATOR_HEADER
from nginx_qa.managed_v3_workflow import status
from nginx_qa.scope_runtime_adapters import apply_scope_revision


class NativeProtocolTests(unittest.TestCase):
    project="project"
    sprint="sprint"
    aid="assignment"
    repository="example.invalid/acme/repository"
    tokens={"2864":"fixture-builder-credential","2891":"fixture-reviewer-a-credential","2892":"fixture-reviewer-b-credential","2860":"fixture-coordinator-credential"}
    url="/api/v1/agents/whoami/repository"

    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.store=RuntimeStore(self.root/"state",self.root/"artifacts")
        repo=self.root/"repo"
        repo.mkdir()
        git(repo,"init","--initial-branch=fixture","--template=")
        (repo/"fixture").write_text("native protocol fixture")
        git(repo,"add","fixture")
        env=dict(git_env(),GIT_AUTHOR_NAME="Fixture",GIT_AUTHOR_EMAIL="fixture@example.invalid",
                 GIT_COMMITTER_NAME="Fixture",GIT_COMMITTER_EMAIL="fixture@example.invalid")
        git(repo,"commit","-m","fixture",env=env)
        self.bundle=self.root/"fixture.bundle"
        git(repo,"bundle","create",str(self.bundle),"HEAD")
        artifact,self.head=install_bundle(self.store,self.bundle)
        assignment={"assignment_id":self.aid,"node_id":"build","occurrence_id":"occurrence","status":"active",
                    "workspace_id":"workspace","source_commit":self.head,"initial_head_commit":self.head,
                    "branch_lease_id":None,"migration_state":"awaiting_job"}
        workspace={"workspace_id":"workspace","assignment_id":self.aid,"source_commit":self.head,
                   "initial_head_commit":self.head,"legacy_branch":None,"artifact":artifact,
                   "head":self.head,"native_branch":"fixture","cwd":"."}
        node={"id":"build","agent":{"id":"builder","phone":"2864","name":"Builder","profile":"Build"},
              "tasks":[{"task_id":"build","queue":"worker-all","message":"Build fixture"}],
              "workspace":{"access":"read"},"transitions":{"DONE":"done"}}
        reviewers=[{"id":"reviewer-a","phone":"2891","name":"Reviewer A","profile":"Review"},
                   {"id":"reviewer-b","phone":"2892","name":"Reviewer B","profile":"Review"}]
        graph={"nodes":[node,{"id":"done","type":"terminal","status":"COMPLETED"}],
               "execution":{"reviewers":reviewers,"max_rework_cycles":3}}
        workflow={"occurrences":[{"occurrence_id":"occurrence","node_id":"build","generation":1,
                                  "state":"active","graph_revision":1}],"transition_tokens":[]}
        self.archive={"schema_version":2,"sprint_type":"managed_workspace_v1","sprint_id":self.sprint,
             "identity":{"project_id":self.project},"status":"active","graph_revision":1,
             "graph_revisions":[{"revision":1,"definition":graph}],"workflow":workflow,"result_receipts":[],
             "review_assignments":[],"reviews":[],"assignments":[{**assignment,"graph_revision":1,"rework_cycle":0,
             "agent_id":"builder","agent_phone":"2864"}],"repository":{"canonical_remote":self.repository,
             "repository_key":self.repository,"mirror_storage_key":"mirror"}}
        self.state=validate_state({"schema_version":3,"runtime_kind":"native-isolated-pool","project_id":self.project,
             "sprint_id":self.sprint,"legacy_status":"active","legacy_state_sha256":digest(self.archive),
             "archive_sha256":digest(self.archive),"checkpoint_count":0,"checkpoints_sha256":digest([]),
             "active_assignment_ids":[self.aid],"assignments":[assignment],"workspaces":[workspace],
             "integration_workspaces":[],"branch_leases":[],"native_attempts":[]})
        self.persist()
        self.discovery={"git_address":"https://"+self.repository+".git","lease_seconds":60}
        self.result={"assignment_id":self.aid,"status":"DONE","result":"finished","from_commit":self.head,
                     "git_commit":self.head,"git_branch":None}
        stage_agent_result(self.store,self.project,self.sprint,self.aid,self.bundle)

    def persist(self):
        with self.store.connect() as c:
            c.execute("INSERT OR IGNORE INTO packages VALUES(?)",("fixture",))
            c.execute("INSERT INTO sprints VALUES(?,?,?,?,?) ON CONFLICT(project,sprint) DO UPDATE SET archive_json=excluded.archive_json",
                      (self.project,self.sprint,canonical(self.state),canonical(self.archive),"fixture"))

    def client(self,*,sessions=None):
        store=RuntimeStore(self.store.root,self.store.artifacts)
        creds={p:hashlib.sha256(t.encode()).hexdigest() for p,t in self.tokens.items()}
        return TestClient(create_app(AgentProtocol(store,creds,self.root/"results",sessions=sessions)))

    def headers(self,phone="2864"):
        return {ROLE_TOKEN_HEADER:self.tokens[phone]}

    def whoami(self,phone="2864"):
        return f"/api/v1/projects/{self.project}/agents/{phone}/whoami"

    def test_discovery_delivery_ack_nack_renew_and_restart(self):
        with self.client() as api:
            alias=self.project
            for identifier in (alias,"%20"+alias+"%20"):
                for suffix in ("pending-sprints/proposal/start","agents/import","sprints/start-from-git"):
                    self.assertEqual(api.post("/api/v1/projects/"+identifier+"/"+suffix).status_code,409)
                self.assertEqual(api.post(self.whoami().replace("/"+alias+"/","/"+identifier+"/"),headers=self.headers()).status_code,200)
            self.assertEqual(api.post("/api/v1/projects/unmanaged/pending-sprints/proposal/start").headers["x-nginx-qa-v3-unmanaged"],"1")
            self.assertEqual(api.post(self.url,json=self.discovery).status_code,403)
            self.assertEqual(api.post(self.url,json={**self.discovery,"project_id":"wrong"},headers=self.headers()).status_code,409)
            self.assertEqual(api.post(self.url,json=self.discovery,headers=self.headers("2891")).status_code,404)
            self.assertEqual(api.post(self.url,json={**self.discovery,"lease_seconds":False},headers=self.headers()).status_code,422)
            claim=api.post(self.url,json=self.discovery,headers=self.headers())
            self.assertEqual(claim.status_code,200,claim.text)
            self.assertFalse(claim.json()["execution_authorized"])
            self.assertEqual(claim.json()["active_task"]["id"],self.aid)
            self.assertNotIn("expected_root",claim.text)
            self.assertEqual(api.post(self.url,json=self.discovery,headers=self.headers()).status_code,409)
            self.assertEqual(api.post(self.whoami(),json=self.result,headers=self.headers()).status_code,428)
            receipt=claim.json()["delivery"]["receipt"]
            body={"id":self.aid,"receipt":receipt}
            self.assertEqual(api.post("/api/v1/queue-deliveries/renew",json={**body,"lease_seconds":120}).status_code,200)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json={**body,"id":"wrong"}).status_code,409)
            self.assertEqual(api.post("/api/v1/queue-deliveries/nack",json=body).json()["status"],"nacked")
            retry=api.post(self.url,json=self.discovery,headers=self.headers()).json()["delivery"]
            self.assertEqual(retry["attempt"],2)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=body).status_code,409)
            body["receipt"]=retry["receipt"]
        with self.client() as api:
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=body).json()["status"],"acked")
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=body).json()["status"],"acked")
            self.assertTrue(api.post(self.url,json=self.discovery,headers=self.headers()).json()["execution_authorized"])
            answer=api.post(self.whoami(),json=self.result,headers=self.headers())
            self.assertEqual(answer.status_code,200,answer.text)
            self.assertTrue(api.post(self.whoami(),json=self.result,headers=self.headers()).json()["deduplicated"])
            self.assertEqual(api.post(self.url,json=self.discovery,headers=self.headers()).status_code,404)
            self.assertEqual(api.post(self.url,json=self.discovery,headers=self.headers("2891")).status_code,200)
        with self.store.connect() as c:
            rows=c.execute("SELECT receipt_hash,status FROM v3_agent_deliveries ORDER BY attempt").fetchall()
            self.assertTrue(all(len(r["receipt_hash"])==64 and r["receipt_hash"]!=receipt for r in rows))

    def sequence_config(self, phones=None):
        import secrets
        key="seq."+secrets.token_urlsafe(32)
        return key,{"single-worker":{"project":self.project,"sprint":self.sprint,
            "phones":phones or list(self.tokens),"token_sha256":hashlib.sha256(key.encode()).hexdigest()}}

    def test_sequential_whoami_switches_only_after_exact_result_and_review(self):
        key,sessions=self.sequence_config()
        launcher={ROLE_TOKEN_HEADER:key}
        with self.client(sessions=sessions) as api:
            self.assertEqual(api.get("/api/v1/agents/whoami",headers=launcher).json()["reply_url"],self.url)
            self.assertEqual(api.post(self.url,json={**self.discovery,"project_id":"wrong"},headers=launcher).status_code,403)
            self.assertEqual(api.post(self.url,json=self.discovery,headers=self.headers()).status_code,404)
            first=api.post(self.url,json=self.discovery,headers=launcher)
            self.assertEqual(first.status_code,200,first.text)
            first=first.json()
            cap=first["sequence"]["capability"]
            worker={ROLE_TOKEN_HEADER:cap}
            self.assertEqual(first["agent"]["phone"],"2864")
            self.assertNotIn(key,str(first))
            self.assertEqual(api.post(self.whoami(),json=self.result,headers=launcher).status_code,403)
            self.assertEqual(api.post(self.whoami(),json=self.result,headers=self.headers()).status_code,403)
            self.assertEqual(api.post(self.whoami("2891"),json=self.result,headers=worker).status_code,403)
            self.assertEqual(api.post(self.url,json=self.discovery,headers=worker).status_code,403)
            self.assertEqual(api.post(self.whoami(),json=self.result,headers=worker).status_code,428)
            receipt={"id":self.aid,"receipt":first["delivery"]["receipt"]}
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=receipt).status_code,403)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=receipt,headers=launcher).status_code,403)
        # Recreate the actual sidecar and SQLite connection before ACK; same
        # grant and receipt, no duplicate assignment consumed.
        with self.client(sessions=sessions) as api:
            replay=api.post(self.url,json=self.discovery,headers=launcher).json()
            self.assertEqual(replay["sequence"]["capability"],cap)
            self.assertEqual(replay["delivery"]["receipt"],receipt["receipt"])
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=receipt,headers=worker).status_code,200)
            self.assertTrue(api.post(self.url,json=self.discovery,headers=launcher).json()["execution_authorized"])
            self.assertEqual(api.post(self.whoami(),json=self.result,headers=worker).status_code,200)
            self.assertTrue(api.post(self.whoami(),json=self.result,headers=worker).json()["deduplicated"])
            previous=worker
            for phone in ("2891","2892"):
                claim=api.post(self.url,json=self.discovery,headers=launcher)
                self.assertEqual(claim.status_code,200,claim.text)
                claim=claim.json()
                self.assertEqual(claim["agent"]["phone"],phone)
                worker={ROLE_TOKEN_HEADER:claim["sequence"]["capability"]}
                aid=claim["active_task"]["id"]
                decision={"assignment_id":aid,"status":"APPROVE"}
                self.assertEqual(api.post(self.whoami(phone),json=decision,headers=previous).status_code,403)
                self.assertEqual(api.post(self.whoami(phone),json=decision,headers=worker).status_code,428)
                self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json={"id":aid,"receipt":claim["delivery"]["receipt"]},headers=worker).status_code,200)
                self.assertEqual(api.post(self.whoami(phone),json=decision,headers=worker).status_code,200)
                previous=worker
            self.assertEqual(api.post(self.url,json=self.discovery,headers=launcher).status_code,404)
            self.assertEqual(api.post(self.whoami(),json=self.result,headers={ROLE_TOKEN_HEADER:cap}).status_code,403)
        with self.store.connect() as c:
            row=c.execute("SELECT * FROM v3_sequence_grants").fetchone()
            self.assertEqual(row["phone"],"2892")
            self.assertNotIn(key,str(tuple(row)))
            self.assertNotIn(cap,str(tuple(row)))

    def test_sequential_nack_expiry_rotation_and_scope_ack(self):
        self.archive,_=apply_scope_revision(self.archive,[],assignment_id=self.aid,amendment_id="scope-sequence",
            proposal={"instructions":"Verify extra conditions","retained_restrictions":["No deploy"],
                      "node_ids":["build"],"reviewer_ids":["reviewer-a","reviewer-b"]},
            source={"repository_key":self.repository,"commit":self.head,"path":"scope.json","sha256":"a"*64},
            authorization={"actor":"operator"},expected_scope_revision=0,applied_at="2026-01-01T00:00:00Z")
        self.persist()
        key,sessions=self.sequence_config()
        launcher={ROLE_TOKEN_HEADER:key}
        with self.client(sessions=sessions) as api:
            first=api.post(self.url,json=self.discovery,headers=launcher).json()
            old={ROLE_TOKEN_HEADER:first["sequence"]["capability"]}
            receipt={"id":self.aid,"receipt":first["delivery"]["receipt"]}
            self.assertEqual(api.post("/api/v1/queue-deliveries/nack",json=receipt,headers=old).status_code,200)
            second=api.post(self.url,json=self.discovery,headers=launcher).json()
            worker={ROLE_TOKEN_HEADER:second["sequence"]["capability"]}
            self.assertNotEqual(worker,old)
            self.assertEqual(second["delivery"]["attempt"],2)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=receipt,headers=worker).status_code,409)
            receipt["receipt"]=second["delivery"]["receipt"]
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=receipt,headers=old).status_code,403)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=receipt,headers=worker).status_code,200)
            uri=f"/api/v1/projects/{self.project}/assignments/{self.aid}/effective-scope"
            ctx=api.get(uri,headers=worker).json()["scope_context"]
            self.assertEqual(api.post(self.whoami(),json={**self.result,"scope_context":ctx},headers=worker).status_code,428)
            self.assertEqual(api.post(uri+"/ack",json={"schema_version":1,"scope_context":ctx},headers=worker).status_code,200)
            # Expire only the grant; the acknowledged assignment survives.
            with self.store.connect() as c:
                c.execute("UPDATE v3_sequence_grants SET expires=0")
            self.assertEqual(api.get(uri,headers=worker).status_code,403)
            refreshed=api.post(self.url,json=self.discovery,headers=launcher).json()
            self.assertTrue(refreshed["execution_authorized"])
            current={ROLE_TOKEN_HEADER:refreshed["sequence"]["capability"]}
            self.assertNotEqual(current,worker)
            self.assertEqual(api.post(self.whoami(),json={**self.result,"scope_context":ctx},headers=current).status_code,200)

    def test_sequence_cannot_adopt_static_lease_or_cross_project(self):
        with self.client() as api:
            claim=api.post(self.url,json=self.discovery,headers=self.headers()).json()
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json={"id":self.aid,"receipt":claim["delivery"]["receipt"]}).status_code,200)
        key,sessions=self.sequence_config()
        with self.client(sessions=sessions) as api:
            self.assertEqual(api.post(self.url,json=self.discovery,headers={ROLE_TOKEN_HEADER:key}).status_code,409)
            unknown=api.post(self.url,json={"git_address":"https://example.invalid/foreign/repo.git","lease_seconds":60},
                             headers={ROLE_TOKEN_HEADER:key})
            self.assertIn(unknown.status_code,(403,409))
            self.assertNotIn("x-nginx-qa-v3-unmanaged",unknown.headers)

    def test_sequence_concurrent_claim_and_portable_restore(self):
        from concurrent.futures import ThreadPoolExecutor
        from nginx_qa.managed_v3_backup import snapshot, restore_snapshot
        key,sessions=self.sequence_config()
        launcher={ROLE_TOKEN_HEADER:key}
        def claim():
            with self.client(sessions=sessions) as api:
                r=api.post(self.url,json=self.discovery,headers=launcher)
                self.assertEqual(r.status_code,200,r.text)
                return r.json()
        with ThreadPoolExecutor(max_workers=2) as pool:
            a,b=list(pool.map(lambda _:claim(),range(2)))
        self.assertEqual(a["sequence"]["capability"],b["sequence"]["capability"])
        self.assertEqual(a["delivery"]["receipt"],b["delivery"]["receipt"])
        backup=self.root/"backup"
        with snapshot((self.store.root,self.store.artifacts),backup):
            pass
        restored=(self.root/"restored",self.root/"restored-artifacts")
        restore_snapshot(backup,restored)
        self.store=RuntimeStore(*restored)
        old={ROLE_TOKEN_HEADER:a["sequence"]["capability"]}
        with self.client(sessions=sessions) as api:
            self.assertEqual(api.post(self.whoami(),headers=old).status_code,403)
            new=api.post(self.url,json=self.discovery,headers=launcher).json()
            self.assertNotEqual(new["sequence"]["capability"],a["sequence"]["capability"])
            self.assertNotEqual(new["delivery"]["receipt"],a["delivery"]["receipt"])
            current={ROLE_TOKEN_HEADER:new["sequence"]["capability"]}
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",
                json={"id":self.aid,"receipt":a["delivery"]["receipt"]},headers=current).status_code,409)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",
                json={"id":self.aid,"receipt":new["delivery"]["receipt"]},headers=current).status_code,200)

    def test_sequence_proxy_and_trusted_client_do_not_forward_credentials(self):
        from unittest.mock import patch
        from fastapi import FastAPI
        from nginx_qa.managed_v3_agent_http import AgentProxy
        from tools.managed_sequence_client import SequentialClient,ProtocolError
        key,sessions=self.sequence_config()
        launcher={ROLE_TOKEN_HEADER:key}
        fallback=FastAPI()
        @fallback.api_route("/{path:path}",methods=["GET","POST"])
        async def legacy(path:str):
            return {"legacy":True}
        with self.client(sessions=sessions) as sidecar:
            def forward(path,method,route,body,token,*args):
                response=sidecar.request(method,route,content=body,headers={ROLE_TOKEN_HEADER:token})
                return response.status_code,response.content,response.headers.get("x-nginx-qa-v3-unmanaged")=="1"
            with patch("nginx_qa.managed_v3_agent_http.proxy_request",side_effect=forward):
                with TestClient(AgentProxy(fallback,"fixture-socket")) as api:
                    self.assertTrue(api.get("/api/v1/agents/whoami").json()["legacy"])
                    self.assertEqual(api.get("/api/v1/agents/whoami",headers=launcher).status_code,200)
                    self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json={"receipt":"legacy"},headers=launcher).status_code,403)
                    client=SequentialClient("http://127.0.0.1:8025",key,self.discovery["git_address"],self.project)
                    def request(path,credential,payload=None,*,method="POST"):
                        response=api.request(method,path,json=payload,headers={ROLE_TOKEN_HEADER:credential})
                        if response.status_code!=200:
                            raise ProtocolError(response.status_code)
                        return response.json()
                    with patch.object(client,"_request",side_effect=request):
                        role=client.whoami()
                        self.assertNotIn("capability",role["sequence"])
                        self.assertNotIn("receipt",role["delivery"])
                        self.assertNotIn(key,str(role))
                        with self.assertRaises(ValueError):
                            client.submit(self.result)
                        self.assertTrue(client.acknowledge(self.aid)["execution_authorized"])
                        cap=client._claim["sequence"]["capability"]
                        self.assertEqual(api.get("/legacy/other",headers={ROLE_TOKEN_HEADER:cap}).status_code,403)
                        with self.assertRaises(ValueError):
                            client.submit({**self.result,"assignment_id":"some-other-assignment"})
                        self.assertEqual(client.submit(self.result)["status"],"REVIEWS_PENDING")
                        self.assertEqual(client.whoami()["agent"]["phone"],"2891")
            with patch("nginx_qa.managed_v3_agent_http.proxy_request",side_effect=OSError("unavailable")):
                with TestClient(AgentProxy(fallback,"fixture-socket")) as api:
                    self.assertEqual(api.get("/api/v1/agents/whoami",headers=launcher).status_code,503)

    def test_scope_get_ack_independent_for_review_and_archive_immutable(self):
        self.archive,_=apply_scope_revision(self.archive,[],assignment_id=self.aid,amendment_id="scope-1",
            proposal={"instructions":"Perform additional verification","retained_restrictions":["No deploy"],
                      "node_ids":["build"],"reviewer_ids":["reviewer-a","reviewer-b"]},
            source={"repository_key":self.repository,"commit":self.head,"path":"scope.json","sha256":"a"*64},
            authorization={"actor":"operator"},expected_scope_revision=0,applied_at="2026-01-01T00:00:00Z")
        self.persist()
        archived=canonical(self.archive)
        uri=f"/api/v1/projects/{self.project}/assignments/{self.aid}/effective-scope"
        with self.client() as api:
            self.assertEqual(api.get(uri,headers=self.headers("2891")).status_code,403)
            scope=api.get(uri,headers=self.headers())
            self.assertEqual(scope.status_code,200,scope.text)
            ctx=scope.json()["scope_context"]
            self.assertTrue(scope.json()["requires_scope_ack"])
            payload={**self.result,"scope_context":ctx}
            self.assertEqual(api.post(self.whoami(),json=payload,headers=self.headers()).status_code,428)
            self.assertEqual(api.post(uri+"/ack",json={"schema_version":1,"scope_context":{**ctx,"effective_revision":2}},headers=self.headers()).status_code,409)
            response=api.post(uri+"/ack",json={"schema_version":1,"scope_context":ctx},headers=self.headers())
            self.assertEqual(response.status_code,200,response.text)
            self.assertFalse(response.json()["deduplicated"])
        with self.client() as api:
            self.assertTrue(api.post(uri+"/ack",json={"schema_version":1,"scope_context":ctx},headers=self.headers()).json()["deduplicated"])
            accepted=api.post(self.whoami(),json=payload,headers=self.headers())
            self.assertEqual(accepted.status_code,200,accepted.text)
            review=status(self.store,self.project,self.sprint)["active_reviews"][0]
            phone=review["reviewer_phone"]
            review_uri=f"/api/v1/projects/{self.project}/assignments/{review['assignment_id']}/effective-scope"
            review_scope=api.get(review_uri,headers=self.headers(phone))
            self.assertEqual(review_scope.status_code,200,review_scope.text)
            review_ctx=review_scope.json()["scope_context"]
            self.assertIn("reviewed_source_scope_context_sha256",review_ctx)
            decision={"assignment_id":review["assignment_id"],"status":"APPROVE","scope_context":review_ctx}
            self.assertEqual(api.post(self.whoami(phone),json=decision,headers=self.headers(phone)).status_code,428)
            self.assertEqual(api.post(review_uri+"/ack",json={"schema_version":1,"scope_context":review_ctx},headers=self.headers(phone)).status_code,200)
            self.assertEqual(api.post(self.whoami(phone),json=decision,headers=self.headers(phone)).status_code,200)
        with self.store.connect() as c:
            self.assertEqual(c.execute("SELECT archive_json FROM sprints").fetchone()[0],archived)

    def test_human_scope_request_decision_and_replay_on_native_authority(self):
        from nginx_qa.managed_v3_agent_http import OPERATOR_HEADER
        prefix=f"/api/v1/projects/{self.project}"
        context_path=prefix+f"/assignments/{self.aid}/scope-request-context"
        path=prefix+f"/sprints/{self.sprint}/scope-requests"
        operator={OPERATOR_HEADER:"credentialed_operator"}
        with self.client() as api:
            self.assertEqual(api.get(context_path,headers=self.headers("2891")).status_code,403)
            amendments=prefix+f"/sprints/{self.sprint}/scope-amendments"
            self.assertEqual(api.get(amendments+"/preflight").status_code,401)
            self.assertEqual(api.get(amendments+"/preflight",headers=operator).json()["versioned_apply_mechanism"],"human_scope_workflow")
            self.assertEqual(api.post(amendments,json={},headers=operator).json()["detail"]["error"],"SCOPE_HUMAN_DECISION_REQUIRED")
            context=api.get(context_path,headers=self.headers()).json()
            cas={k:context[k] for k in ("expected_execution_revision","expected_scope_revision")}
            payload={**cas,"assignment_id":self.aid,"reason":"Additional checks",
                "idempotency_key":"scope-create-one","proposal":{"instructions":"Check fixture",
                "retained_restrictions":["No deploy"],"node_ids":["build"],"reviewer_ids":["reviewer-a","reviewer-b"]},
                "source":{"repository_key":self.repository,"commit":self.head,"path":"fixture"}}
            wrong={**payload,"source":{**payload["source"],"sha256":"a"*64}}
            self.assertEqual(api.post(path,json=wrong,headers=self.headers()).status_code,409)
            create=api.post(path,json=payload,headers=self.headers())
            self.assertEqual(create.status_code,200,create.text)
            rid=create.json()["request_id"]
            self.assertEqual(api.post(path,json=payload,headers=self.headers()).status_code,200)
            self.assertEqual(api.post(path+"/"+rid+"/validate",json=cas,headers=self.headers()).status_code,401)
            validation=api.post(path+"/"+rid+"/validate",json=cas,headers=operator)
            self.assertEqual(validation.status_code,200,validation.text)
            decision={**cas,"action":"approve","idempotency_key":"scope-decision-one",
                      "validation_id":validation.json()["validation_id"]}
            response=api.post(path+"/"+rid+"/decisions",json=decision,headers=operator)
            self.assertEqual(response.status_code,200,response.text)
            self.assertEqual(response.json()["status"],"applied")
        with self.client() as api:
            replay=api.post(path+"/"+rid+"/decisions",json=decision,headers=operator)
            self.assertEqual(replay.status_code,200,replay.text)
            self.assertTrue(replay.json()["deduplicated"])
            scope=api.get(prefix+f"/assignments/{self.aid}/effective-scope",headers=self.headers())
            self.assertEqual(scope.status_code,200,scope.text)
            self.assertTrue(scope.json()["requires_scope_ack"])
            self.assertEqual(api.get(path).status_code,200)
        with self.store.connect() as c:
            self.assertEqual(c.execute("SELECT archive_json FROM sprints").fetchone()[0],canonical(self.archive))

    def test_private_notification_binding_and_exact_canonical_source(self):
        from nginx_qa.decision_notifications import NotificationStore,NotificationWorker,EmailConfig,binding_matches
        from nginx_qa.decision_notification_runtime import notification_snapshot
        from nginx_qa.scope_workflow import request_list
        # Separate trusted canonical checkout, unrelated to the sprint tip.
        repo=self.root/"scope-source"
        repo.mkdir()
        git(repo,"init","--initial-branch=scope","--template=")
        (repo/"scope.txt").write_text("Require combined test")
        git(repo,"add",".")
        git(repo,"commit","-m","scope source",env=dict(git_env(),GIT_AUTHOR_NAME="QA",GIT_AUTHOR_EMAIL="qa@example.invalid",GIT_COMMITTER_NAME="QA",GIT_COMMITTER_EMAIL="qa@example.invalid"))
        head=git(repo,"rev-parse","HEAD").stdout.decode().strip()
        bundle=self.root/"scope-source.bundle"
        git(repo,"bundle","create",str(bundle),"HEAD")
        base=f"/internal/v3/scope/{self.project}/{self.sprint}"
        public=f"/api/v1/projects/{self.project}/sprints/{self.sprint}/scope-requests"
        operator={OPERATOR_HEADER:"credentialed_operator"}
        with self.client() as api:
            ctx=api.get(f"/api/v1/projects/{self.project}/assignments/{self.aid}/scope-request-context",headers=self.headers()).json()
            cas={k:ctx[k] for k in ("expected_execution_revision","expected_scope_revision")}
            payload={**cas,"assignment_id":self.aid,"reason":"Additional checks","idempotency_key":"scope-source",
                "proposal":{"instructions":"Check fixture","retained_restrictions":["No deploy"],"node_ids":["build"],"reviewer_ids":["reviewer-a","reviewer-b"]},
                "source":{"repository_key":self.repository,"commit":head,"path":"scope.txt"}}
            self.assertEqual(api.post(public,json=payload,headers=self.headers()).json()["detail"]["error"],"SCOPE_SOURCE_UNAVAILABLE")
            url=base+"/source/"+self.aid+"/"+head
            self.assertEqual(api.post(url,content=bundle.read_bytes(),headers=self.headers("2891")).status_code,403)
            result=api.post(url,content=bundle.read_bytes(),headers=self.headers())
            self.assertEqual(result.status_code,200,result.text)
            created=api.post(public,json=payload,headers=self.headers())
            self.assertEqual(created.status_code,200,created.text)
            rid=created.json()["request_id"]
            state=api.get(base).json()["state"]
            original=request_list(state)["requests"][0]
            snapshot=notification_snapshot(self.project,self.sprint,state,original)
            outbox=NotificationStore(self.root/"notifications.db")
            outbox.initialize()
            notification=outbox.enqueue(snapshot)
            self.assertEqual(outbox.enqueue(snapshot,now=0),notification)
            delivered=[]
            class Provider:
                def send(self,record):
                    delivered.append(record)
            config=EmailConfig(enabled=True,pending_decisions=True,database_path=outbox.path,
                destination="operator@example.test",sender="notifications@example.test",public_base_url="https://qa.example.test")
            worker=NotificationWorker(config,outbox,Provider())
            self.assertEqual(worker.run_once(lambda record:binding_matches(record,snapshot))["status"],"delivered")
            self.assertEqual(delivered[0]["notification_id"],notification["notification_id"])
            notification=outbox.get(notification["notification_id"])
            decision={"action":"validate","request_id":rid,"payload":cas,"notification":notification}
            self.assertEqual(api.post(base+"/decision",json=decision).status_code,401)
            stale={**notification,"binding":{**notification["binding"],"execution_revision":999}}
            self.assertEqual(api.post(base+"/decision",json={**decision,"notification":stale},headers=operator).status_code,409)
            expired_store=NotificationStore(self.root/"expired.db")
            expired_store.initialize()
            expired=expired_store.enqueue(snapshot,now=0)
            self.assertEqual(api.post(base+"/decision",json={**decision,"notification":expired},headers=operator).status_code,410)
            validation=api.post(base+"/decision",json=decision,headers=operator)
            self.assertEqual(validation.status_code,200,validation.text)
            approve={**cas,"action":"approve","idempotency_key":"email-approve","validation_id":validation.json()["validation_id"]}
            request={**decision,"action":"decide","payload":approve}
            applied=api.post(base+"/decision",json=request,headers=operator)
            self.assertEqual(applied.status_code,200,applied.text)
            self.assertEqual(applied.json()["status"],"applied")
            self.assertTrue(api.post(base+"/decision",json=request,headers=operator).json()["deduplicated"])

    def prepare_handoff_fixture(self):
        from nginx_qa.sprint_types import managed_result_key
        key=managed_result_key(self.aid,"DONE",self.head)
        graph=self.archive["graph_revisions"][0]["definition"]
        graph["coordinator"]={"node_id":"continuity"}
        graph["nodes"].append({"id":"continuity","agent":{"id":"coordinator","phone":"2860","name":"Coordinator"},
                               "tasks":[],"workspace":{"access":"read"},"transitions":{}})
        receipt={"result_key":key,"assignment_id":self.aid,"outcome":"DONE","result_commit":self.head}
        review={"assignment_id":"review-a","source_assignment_id":self.aid,"result_key":key,"result_commit":self.head,
                "reviewer_id":"reviewer-a","reviewer_phone":"2891","reviewer_index":1,"status":"active","decision":None}
        context={"context_id":"handoff","graph_revision":1,"failure_scope":"recovery","reason_code":"HANDOFF_DELIVERY_FAILED",
                 "failed_assignment_id":self.aid,"source_commit":self.head,"result_commit":self.head}
        self.archive.update(result_receipts=[receipt],review_assignments=[review],coordinator_contexts=[context],
                            recovery_records=[],transition_journal=[{"assignment_id":self.aid,"result_key":key,
                            "outbox_event_ids":["event-review"]}],outbox=[{"event_id":"event-review","event_type":"REVIEW_ENQUEUE",
                            "payload":{"review_assignment_id":"review-a","result_key":key,"reviewer_phone":"2891"},"status":"pending"}])
        self.state["assignments"][0]["status"]="reviews_pending"
        self.state["legacy_state_sha256"]=digest(self.archive)
        self.state["archive_sha256"]=digest(self.archive)
        with self.store.connect() as c:
            c.execute("UPDATE sprints SET archive_json=?,state_json=?",(canonical(self.archive),canonical(validate_state(self.state))))
            c.execute("INSERT INTO v3_results VALUES(?,?,?,?,?,NULL)",(self.project,self.sprint,self.aid,
                      self.state["workspaces"][0]["artifact"],self.head))
        body={"assignment_id":"handoff","idempotency_key":"handoff-recovery","action":"RETRY_HANDOFF",
              "parameters":{"result_key":key}}
        return key,body

    def test_new_handoff_recovery_is_idempotent_and_unlocks_real_discovery(self):
        key,body=self.prepare_handoff_fixture()
        with self.client() as api:
            self.assertEqual(api.post(self.url,json=self.discovery,headers=self.headers("2891")).status_code,409)
            answer=api.post(self.whoami("2860"),json=body,headers=self.headers("2860"))
            self.assertEqual(answer.status_code,200,answer.text)
            self.assertFalse(answer.json()["deduplicated"])
            self.assertEqual(answer.json()["produced_record_ids"],[key,"event-review"])
        with self.client() as api:
            replay=api.post(self.whoami("2860"),json=body,headers=self.headers("2860"))
            self.assertEqual(replay.status_code,200,replay.text)
            self.assertTrue(replay.json()["deduplicated"])
            self.assertEqual(api.post(self.whoami("2860"),json={**body,"idempotency_key":"other"},headers=self.headers("2860")).status_code,409)
            claimed=api.post(self.url,json=self.discovery,headers=self.headers("2891"))
            self.assertEqual(claimed.status_code,200,claimed.text)
            self.assertEqual(claimed.json()["active_task"]["id"],"review-a")
        self.assertEqual(status(self.store,self.project,self.sprint)["native_handoffs"],
                         [{"assignment_id":"review-a","event_id":"event-review","status":"available"}])
        with self.store.connect() as c:
            self.assertEqual(c.execute("SELECT archive_json FROM sprints").fetchone()[0],canonical(self.archive))


    def test_sequence_coordinator_then_reviewer_handoff(self):
        key,body=self.prepare_handoff_fixture()
        credential,sessions=self.sequence_config()
        launcher={ROLE_TOKEN_HEADER:credential}
        with self.client(sessions=sessions) as api:
            claim=api.post(self.url,json=self.discovery,headers=launcher)
            self.assertEqual(claim.status_code,200,claim.text)
            first=claim.json()
            self.assertEqual(first["agent"]["phone"],"2860")
            worker={ROLE_TOKEN_HEADER:first["sequence"]["capability"]}
            receipt={"id":"handoff","receipt":first["delivery"]["receipt"]}
            self.assertEqual(api.post(self.whoami("2860"),json=body,headers=worker).status_code,428)
            self.assertEqual(api.post("/api/v1/queue-deliveries/ack",json=receipt,headers=worker).status_code,200)
            answer=api.post(self.whoami("2860"),json=body,headers=worker)
            self.assertEqual(answer.status_code,200,answer.text)
            self.assertEqual(answer.json()["produced_record_ids"],[key,"event-review"])
            second=api.post(self.url,json=self.discovery,headers=launcher)
            self.assertEqual(second.status_code,200,second.text)
            second=second.json()
            self.assertEqual(second["agent"]["phone"],"2891")
            self.assertEqual(second["active_task"]["id"],"review-a")
            self.assertEqual(api.post(self.whoami("2891"),headers=worker).status_code,403)
