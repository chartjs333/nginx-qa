"""Real Git, SQLite, legacy JSON schemas, and authenticated ASGI contract."""
import hashlib
import unittest
from fastapi.testclient import TestClient

from nginx_qa.managed_v3_agent import AgentProtocol, stage_agent_result, ROLE_TOKEN_HEADER
from nginx_qa.managed_v3_agent_http import create_app
from nginx_qa.managed_v3_workflow import status
from tests import test_managed_v3_delivery as delivery
from tests import test_managed_import as legacy


class AgentHTTPTests(legacy.ManagedImportFixture):
    migrate=delivery.ManagedWorkflowTests.migrate
    result_bundle=delivery.ManagedWorkflowTests.result_bundle
    push_manifest=legacy.TransactionalSprintImporterTests.push_manifest
    # Compose/upgraded protocol tested separately; reuse real export fixture.
    def test_authenticated_identity_result_and_review_replay(self):
        store,sprint,initial=self.migrate()
        aid=initial["assignments"][0]["assignment_id"]
        tokens={phone:"synthetic-test-only-"+phone+"-credential-123" for phone in ("2864","2891","2892")}
        creds={phone:hashlib.sha256(token.encode()).hexdigest() for phone,token in tokens.items()}
        def client():
            return TestClient(create_app(AgentProtocol(store,creds,self.base/"results")))
        def uri(phone, project=self.project_id):
            return f"/api/v1/projects/{project}/agents/{phone}/whoami"
        def headers(phone):
            return {ROLE_TOKEN_HEADER:tokens[phone]}
        with client() as api:
            self.assertEqual(api.post(uri("2864")).status_code,403)
            identity=api.post(uri("2864"),json={"message":"Кто я?"},headers=headers("2864"))
            self.assertEqual(identity.status_code,200,identity.text)
            self.assertEqual(identity.json()["assignment"]["assignment_id"],aid)
            self.assertNotIn("expected_root",identity.json()["workspace"])
            self.assertEqual(api.post(uri("2864","unknown")).headers["x-nginx-qa-v3-unmanaged"],"1")
            self.assertEqual(api.post("/api/v1/sprints/"+sprint+"/repair",json={}).status_code,401)
            # The legacy project resolver trims and decodes its project path.
            # Unsupported alternate activation routes must not fall through.
            for project in (self.project_id, "%20"+self.project_id+"%20"):
                self.assertEqual(api.post(f"/api/v1/projects/{project}/pending-sprints/proposal/start").status_code,409)
                self.assertEqual(api.post(f"/api/v1/projects/{project}/agents/import").status_code,409)
                self.assertEqual(api.post(f"/api/v1/projects/{project}/sprints/start-from-git").status_code,409)
                self.assertEqual(api.post(uri("2864",project),headers=headers("2864")).status_code,200)
            self.assertEqual(api.post("/api/v1/projects/unknown/pending-sprints/proposal/start").headers["x-nginx-qa-v3-unmanaged"],"1")
            self.assertEqual(api.get(f"/api/v1/projects/{self.project_id}/assignments/{aid}/effective-scope",headers=headers("2864")).status_code,404)
            self.assertEqual(api.post("/api/v1/agents/whoami/repository",json={"git_address":"https://"+self.canonical_remote+".git"}).status_code,403)
            self.assertEqual(api.post("/api/v1/agents/whoami/repository",json={"git_address":"https://example.invalid/unknown/repo.git"}).headers["x-nginx-qa-v3-unmanaged"],"1")
            self.assertEqual(api.post(uri("2864"),content=b'{"message":1,"message":2}',headers=headers("2864")).status_code,400)
            bundle,head=self.result_bundle(store,sprint,aid)
            a=initial["assignments"][0]
            payload={"assignment_id":aid,"status":"DONE","result":"completed test",
                     "from_commit":a["initial_head_commit"],"git_commit":head,
                     "git_branch":initial["workspaces"][0]["assigned_branch"]}
            self.assertEqual(api.post(uri("2891"),json=payload,headers=headers("2891")).status_code,403)
            self.assertEqual(api.post(uri("2864"),json=payload,headers=headers("2864")).status_code,409)
            stage_agent_result(store,self.project_id,sprint,aid,bundle)
            result=api.post(uri("2864"),json=payload,headers=headers("2864"))
            self.assertEqual(result.status_code,200,result.text)
            self.assertEqual(result.json()["status"],"REVIEWS_PENDING")
        # Recreate HTTP service and SQLite connection after acknowledgement.
        with client() as api:
            self.assertEqual(api.post(uri("2864"),json=payload,headers=headers("2864")).json()["status"],"ALREADY_ACCEPTED")
            self.assertEqual(api.post(uri("2864"),json={**payload,"result":"different"},
                                      headers=headers("2864")).status_code,409)
            for r in status(store,self.project_id,sprint)["active_reviews"]:
                phone=r["reviewer_phone"]
                decision={"assignment_id":r["assignment_id"],"status":"APPROVE"}
                answer=api.post(uri(phone),json=decision,headers=headers(phone))
                self.assertEqual(answer.status_code,200,answer.text)
                self.assertEqual(answer.json()["status"],"REVIEW_ACCEPTED")
                self.assertTrue(api.post(uri(phone),json=decision,headers=headers(phone)).json()["deduplicated"])
