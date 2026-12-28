"""Real Git + PostgreSQL admission; no live Telegram credentials required.

Telegram Bot transport alone is injected. All authentication, webhook parsing,
source pinning, database fencing, Git preflight, workspaces, artifact export,
import and phone discovery use production code.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch
import uuid

from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator
from nginx_qa.managed_runtime_v3 import RuntimeStore, digest, read_json
from nginx_qa.managed_v3_agent import AgentProtocol, ROLE_TOKEN_HEADER
from nginx_qa.managed_v3_agent_http import create_app as agent_app
from nginx_qa.managed_v3_intake import Intake, _validate_policy
from nginx_qa.managed_v3_intake_http import create_app, descriptor, Telegram
from nginx_qa.managed_v3_cluster_db import Authority
from nginx_qa.managed_import import ManagedImportError, managed_runtime_config_invariant_issues
from nginx_qa.managed_v3_session import validate as validate_sessions

DSN=os.environ.get("NGINX_QA_TEST_POSTGRES_DSN")
OPERATOR="test-only-intake-operator"
TOKEN="seq."+"A"*43
WEBHOOK="test-only-webhook"


def sha(value):
    return hashlib.sha256(value.encode()).hexdigest()


class IntakeContracts(unittest.TestCase):
    def test_wildcard_pool_is_cluster_only_and_cannot_overlap_fixed_scopes(self):
        pool={"project":"9002","sprint":"*","phones":["2864"],"workers":{"host-a":sha(TOKEN)}}
        self.assertEqual(validate_sessions({"pool":pool},{},cluster=True)["pool"],pool)
        with self.assertRaises(ValueError):
            validate_sessions({"pool":pool},{},cluster=False)
        with self.assertRaises(ValueError):
            validate_sessions({"pool":pool,"exact":{**pool,"sprint":"sprint-a"}},{},cluster=True)
        with self.assertRaises(ValueError):
            validate_sessions({"pool":{"project":"9002","sprint":"*","phones":["2864"],"token_sha256":sha(TOKEN)}},{},cluster=True)

    def test_disposable_config_respects_legacy_runtime_invariants(self):
        cfg=Intake._runtime_config(Path.cwd()/"private-intake")
        self.assertEqual(managed_runtime_config_invariant_issues(cfg),())

    def test_repository_allowlist_refuses_untrusted_transport(self):
        good={"projects":{"9002":{"operator_sha256":sha(OPERATOR),"repositories":{"main":{
            "canonical_remote":"example.invalid/owner/repo","transport_url":"https://example.invalid/owner/repo.git"}}}}}
        self.assertEqual(_validate_policy(good),good)
        for bad in ("/private/untrusted","http://example.invalid/owner/repo.git","git://example.invalid/owner/repo.git"):
            good["projects"]["9002"]["repositories"]["main"]["transport_url"]=bad
            with self.assertRaises(ValueError):
                _validate_policy(good)


class FakeTelegram(Telegram):
    def __init__(self,config,document=None):
        super().__init__(config)
        self.document=document
        self.sent=[]
    def send(self,chat,text):
        self.sent.append((chat,text))
    def download(self,document):
        return self.document


@unittest.skipUnless(DSN,"real PostgreSQL required")
class OnlineIntakeTests(unittest.TestCase):
    def setUp(self):
        from tests import test_managed_import as fixture_module
        f=fixture_module.ManagedImportFixture("runTest")
        f.setUp()
        self.addCleanup(f.tearDown)
        self.f=f
        self.root=f.base
        self.schema="intake_"+uuid.uuid4().hex
        dsn_file=self.root/"cluster-dsn"
        dsn_file.write_text(DSN,encoding="utf-8")
        authority=Authority({"schema":self.schema,"authority":str(uuid.uuid4()),"dsn_file":str(dsn_file)})
        self.addCleanup(self.drop_schema)
        self.store=RuntimeStore(self.root/"replica-a",self.root/"artifacts",cluster=authority,initialize_cluster=True)
        self.other=RuntimeStore(self.root/"replica-b",self.store.artifacts,cluster=authority)
        project={"operator_sha256":sha(OPERATOR),"repositories":{"main":{"canonical_remote":f.canonical_remote,"transport_url":str(f.remote)}},
                 "telegram_senders":[{"chat_id":123,"user_id":456}]}
        self.policy={"projects":{"9002":project,"9003":project},"telegram":{"webhook_sha256":sha(WEBHOOK),"bot_token_file":str(self.root/"unused-token")}}
        self.workflow={"nodes":{},"outcomes":{}}
        self.credentials={phone:sha("test-only-role-"+phone) for phone in ("2891","2892","2860")}
        self.sessions={name:{"project":project,"sprint":"*","phones":["2864"],"workers":{"host-a":sha(TOKEN)}}
                       for name,project in (("build-a","9002"),("build-b","9003"))}
        self.a_protocol=AgentProtocol(self.store,self.credentials,self.root/"unused",sessions=self.sessions)
        self.b_protocol=AgentProtocol(self.other,self.credentials,self.root/"unused",sessions=self.sessions)
        self.a_intake=Intake(self.store,self.policy,self.root/"work-a",self.workflow,self.a_protocol,allow_local_transport=True)
        self.b_intake=Intake(self.other,self.policy,self.root/"work-b",self.workflow,self.b_protocol,allow_local_transport=True)
        self.a=TestClient(create_app(self.a_intake))
        self.b=TestClient(create_app(self.b_intake))
        self.head=asdict(f.request)
        self.headers={"Authorization":"Bearer "+OPERATOR}
        self.base="/api/v1/projects/9002"

    def drop_schema(self):
        import psycopg
        from psycopg import sql
        with psycopg.connect(DSN,autocommit=True) as c:
            c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(self.schema)))

    def stage(self,client=None,payload=None,project="9002"):
        r=(client or self.a).post(f"/api/v1/projects/{project}/pending-sprints",json=payload or self.head,headers=self.headers)
        self.assertIn(r.status_code,(200,201),r.text)
        return r.json()["id"]

    def activate(self,ident,client=None,project="9002"):
        return (client or self.b).post(f"/api/v1/projects/{project}/pending-sprints/{ident}/start",headers=self.headers)

    def counts(self):
        with self.store.connect() as c:
            return [c.execute(q).fetchone()[0] for q in ("SELECT COUNT(*) FROM sprints","SELECT COUNT(*) FROM packages","SELECT COUNT(*) FROM branch_leases")]

    def test_web_upload_activate_across_replicas_and_phone_whoami(self):
        self.assertIn("Спринты кластера",self.a.get("/").text)
        self.assertEqual(self.a.get("/healthz").status_code,200)
        ident=self.stage(payload={"request":self.head,"manifest":self.f.manifest})
        self.assertEqual(self.counts(),[0,0,0])
        self.assertEqual(self.b.get(self.base+"/pending-sprints",headers=self.headers).json()["sprints"][0]["id"],ident)
        # Independent controller replicas contend for the same activation.
        with ThreadPoolExecutor(2) as pool:
            results=list(pool.map(lambda client:self.activate(ident,client),[self.a,self.b]))
        self.assertIn(201,[r.status_code for r in results],[r.text for r in results])
        for r in results:
            self.assertIn(r.status_code,(200,201,503),r.text)
        self.assertEqual(self.activate(ident).status_code,200)
        response=next(r.json() for r in results if r.status_code==201)
        schema=read_json(Path(__file__).resolve().parents[1]/"schemas/start-sprint-from-git-response-v1.schema.json")
        Draft202012Validator(schema).validate(response)
        self.assertEqual(self.counts(),[1,1,1])
        self.assertEqual(response["identity"]["commit"],self.f.commit)
        self.assertEqual(self.a.get(self.base+"/pending-sprints/"+ident,headers=self.headers).json()["status"],"activated")
        self.assertFalse(self.a_intake.store.path.exists())
        # No exact sprint id was known when the worker pool was configured.
        agents=TestClient(agent_app(self.b_protocol))
        headers={ROLE_TOKEN_HEADER:TOKEN}
        who=agents.post("/api/v1/agents/whoami",headers=headers)
        self.assertEqual(who.status_code,200,who.text)
        discovery=agents.post("/api/v1/agents/whoami/repository",json={"git_address":who.json()["git_address"],"project_id":"9002","lease_seconds":300},headers=headers)
        self.assertEqual(discovery.status_code,200,discovery.text)
        self.assertEqual(discovery.json()["sprint_id"],response["sprint_id"])
        self.assertTrue(discovery.json()["sequence"]["capability"].startswith("v3cap."))
        conflict=self.stage(payload={**self.head,"idempotency_key":"another"})
        self.assertEqual(self.activate(conflict).status_code,409)
        self.assertEqual(self.counts(),[1,1,1])

    def test_api_aliases_idempotency_and_project_auth(self):
        self.assertEqual(self.a.post(self.base+"/sprints/start-from-git",json=self.head).status_code,401)
        self.assertEqual(self.a.post(self.base+"/agents/import",json=self.head,headers={"Authorization":"Bearer bad"}).status_code,403)
        self.assertEqual(self.a.post(self.base+"/actors/import",json={"project_id":"9003","request":self.head},headers=self.headers).status_code,409)
        first=self.a.post(self.base+"/sprints/start-from-git",json=self.head,headers=self.headers)
        self.assertEqual(first.status_code,201,first.text)
        for endpoint in ("/agents/import","/actors/import"):
            replay=self.b.post(self.base+endpoint,json=self.head,headers=self.headers)
            self.assertEqual(replay.status_code,200,replay.text)
            self.assertEqual(replay.json()["sprint_id"],first.json()["sprint_id"])
            self.assertTrue(replay.json()["deduplicated"])
        altered=self.a.post(self.base+"/agents/import",json={**self.head,"ref":"refs/heads/different"},headers=self.headers)
        self.assertEqual(altered.status_code,409)
        self.assertEqual(self.counts(),[1,1,1])

    def test_telegram_json_document_replay_sender_and_explicit_start(self):
        telegram=FakeTelegram(self.policy["telegram"],json.dumps({"project_phone":"9002","request":self.head}).encode())
        a=TestClient(create_app(self.a_intake,telegram))
        b=TestClient(create_app(self.b_intake,telegram))
        path="/api/v1/telegram/agents/sequential"
        headers={"X-Telegram-Bot-Api-Secret-Token":WEBHOOK}
        update={"update_id":987,"message":{"chat":{"id":123},"from":{"id":456},"document":{"file_id":"file","file_name":"sprint.json"}}}
        self.assertEqual(a.post(path,json=update).status_code,403)
        self.assertEqual(a.post(path,json={**update,"message":{**update["message"],"from":{"id":457}}},headers=headers).status_code,403)
        first=a.post(path,json=update,headers=headers)
        self.assertEqual(first.status_code,200,first.text)
        ident=first.json()["pending_sprint"]["id"]
        self.assertEqual(b.post(path,json=update,headers=headers).json()["pending_sprint"]["id"],ident)
        self.assertEqual(self.counts(),[0,0,0])
        command={"update_id":988,"message":{"chat":{"id":123},"from":{"id":456},"text":"/start_sprint 9002 "+ident}}
        result=b.post(path,json=command,headers=headers)
        self.assertEqual(result.status_code,200,result.text)
        self.assertTrue(a.post(path,json=command,headers=headers).json()["deduplicated"])
        self.assertEqual(self.counts(),[1,1,1])
        self.assertEqual(len(telegram.sent),4)
        different=self.stage(payload={**self.head,"idempotency_key":"other-telegram-start"})
        altered={**command,"message":{**command["message"],"text":"/start_sprint 9002 "+different}}
        self.assertEqual(a.post(path,json=altered,headers=headers).status_code,409)
        telegram.document=json.dumps({"project_id":"9003","request":self.head}).encode()
        self.assertEqual(a.post(path,json=update,headers=headers).status_code,409)

    def test_uploaded_manifest_mismatch_and_mode_mismatch_atomic(self):
        manifest={**self.f.manifest,"extra":"wrong uploaded content"}
        ident=self.stage(payload={"request":self.head,"manifest":manifest})
        failed=self.activate(ident)
        self.assertEqual(failed.status_code,409,failed.text)
        self.assertEqual(failed.json()["detail"]["error"],"CLUSTER_UPLOADED_MANIFEST_MISMATCH")
        self.assertEqual(self.activate(ident).json()["detail"]["error"],"CLUSTER_UPLOADED_MANIFEST_MISMATCH")
        wrong=self.a_intake.stage("9002",{**self.head,"idempotency_key":"parallel-mode"},source="telegram",mode="parallel")["id"]
        self.assertEqual(self.activate(wrong).json()["detail"]["error"],"CLUSTER_SPRINT_MODE_CONFLICT")
        self.assertEqual(self.counts(),[0,0,0])

    def test_abrupt_controller_loss_is_recovered_without_reupload(self):
        pending=self.stage(payload={**self.head,"idempotency_key":"not-started"})
        ident=self.stage()
        with patch("nginx_qa.managed_v3_intake.export_prepared_intake",side_effect=SystemExit("simulated abrupt termination")):
            with self.assertRaises(SystemExit):
                self.a_intake.activate("9002",ident)
        self.assertEqual(self.b_intake.detail("9002",ident)["status"],"activating")
        self.assertEqual(self.counts(),[0,0,0])
        # A live activation is never stolen.
        with self.store.lock("intake-9002"):
            self.assertEqual(self.b_intake.recover_once(),0)
        self.assertEqual(self.b_intake.recover_once(),1)
        self.assertEqual(self.b_intake.detail("9002",pending)["status"],"pending")
        self.assertEqual(self.activate(ident).status_code,200)
        self.assertEqual(self.counts(),[1,1,1])
        self.assertEqual(self.b_intake.recover_once(),0)

    def test_malformed_descriptor_and_credential_metadata_are_rejected(self):
        for invalid in ("\ud800","test\x00key",OPERATOR,TOKEN):
            result=self.a.post(self.base+"/pending-sprints",content=json.dumps({**self.head,"idempotency_key":invalid}),headers={**self.headers,"Content-Type":"application/json"})
            self.assertEqual(result.status_code,400,result.text)
        self.assertEqual(self.a.get(self.base+"/pending-sprints",headers=self.headers).json()["sprints"],[])
        self.assertEqual(self.counts(),[0,0,0])

    def test_git_pin_survives_precommit_failure(self):
        ident=self.stage()
        with patch("nginx_qa.managed_v3_intake.export_prepared_intake",side_effect=OSError("test crash before export")):
            first=self.activate(ident,self.a)
        self.assertEqual(first.status_code,503,first.text)
        self.assertEqual(self.counts(),[0,0,0])
        # Alter only Git history, not the on-disk uploaded request.
        self.f.git("commit","--allow-empty","-m","move source ref",cwd=self.f.source)
        self.f.git("push",str(self.f.remote),"main",cwd=self.f.source)
        retry=self.activate(ident,self.b)
        self.assertEqual(retry.status_code,409,retry.text)
        self.assertEqual(retry.json()["detail"]["error"],"CLUSTER_GIT_SOURCE_CHANGED")
        self.assertEqual(self.counts(),[0,0,0])

    def test_branch_lease_collision_rolls_back_all_tables(self):
        a=self.stage();self.assertEqual(self.activate(a).status_code,201)
        b=self.stage(project="9003")
        result=self.activate(b,project="9003")
        self.assertEqual(result.status_code,409,result.text)
        self.assertEqual(result.json()["detail"]["error"],"CLUSTER_BRANCH_OR_SPRINT_LEASE_CONFLICT")
        self.assertEqual(self.counts(),[1,1,1])
        self.assertEqual(self.b_intake.detail("9003",b)["status"],"pending")

    def test_parallel_entries_and_fixed_native_job_are_committed_together(self):
        manifest=json.loads(json.dumps(self.f.manifest))
        manifest["execution"].pop("start_node")
        manifest["execution"].update(mode="parallel",start_nodes=["build","continuity"])
        (self.f.source/self.f.manifest_path).write_text(json.dumps(manifest))
        self.f.git("add",".",cwd=self.f.source)
        self.f.git("commit","-m","parallel manifest",cwd=self.f.source)
        self.f.git("push",str(self.f.remote),"main",cwd=self.f.source)
        policy={"job":"cluster-probe","cpu_percent":50,"memory_bytes":128*1024**2,
                "process_count":16,"wall_time_seconds":60,"max_attempts":2,"port":19090,
                "health_path":"/health","startup_seconds":10,"backoff_seconds":1}
        new_workflow={"nodes":{"build":policy},"outcomes":{"cluster-probe":"DONE"}}
        self.store.cluster.reconfigure("workflow",digest(self.workflow),digest(new_workflow))
        store=RuntimeStore(self.root/"replica-c",self.store.artifacts,cluster=self.store.cluster)
        protocol=AgentProtocol(store,self.credentials,self.root/"unused",new_workflow["nodes"],sessions=self.sessions)
        intake=Intake(store,self.policy,self.root/"work-c",new_workflow,protocol,allow_local_transport=True)
        client=TestClient(create_app(intake))
        result=client.post(self.base+"/sprints/start-from-git",json=self.head,headers=self.headers)
        self.assertEqual(result.status_code,201,result.text)
        self.assertEqual(len(result.json()["initial_assignment_ids"]),2)
        with store.connect() as c:
            entries=c.execute("SELECT phase,spec_json FROM attempts").fetchall()
            self.assertEqual(len(entries),1)
            self.assertEqual(entries[0]["phase"],"ready")
            self.assertEqual(json.loads(entries[0]["spec_json"])["job"],"cluster-probe")
            self.assertEqual(c.execute("SELECT COUNT(*) FROM v3_workflow_due").fetchone()[0],1)

    def test_secret_on_unrelated_git_branch_blocks_entire_admission(self):
        self.f.git("checkout","-b","unrelated",cwd=self.f.source)
        (self.f.source/"fixture-secret.txt").write_text("ghp_"+"A"*36)
        self.f.git("add",".",cwd=self.f.source)
        self.f.git("commit","-m","synthetic credential",cwd=self.f.source)
        self.f.git("push",str(self.f.remote),"unrelated",cwd=self.f.source)
        ident=self.stage()
        result=self.activate(ident)
        self.assertEqual(result.status_code,409,result.text)
        self.assertEqual(result.json()["detail"]["error"],"CLUSTER_GIT_HISTORY_SECRET_BLOCKED")
        self.assertNotIn("ghp_",result.text)
        self.assertEqual(self.counts(),[0,0,0])

    def test_portable_snapshot_includes_pending_and_started_receipts(self):
        from nginx_qa.managed_v3_cluster_transfer import export_snapshot
        ident=self.stage()
        self.assertEqual(self.activate(ident).status_code,201)
        self.stage(payload={**self.head,"idempotency_key":"pending-backup"})
        target=self.root/"snapshot"
        self.assertTrue(export_snapshot(self.store,target,writers_stopped=True)["exported"])
        import sqlite3
        with sqlite3.connect(target/"managed-runtime-v3.sqlite3") as c:
            rows=c.execute("SELECT status FROM v3_intake_requests ORDER BY status").fetchall()
        self.assertEqual(rows,[("activated",),("pending",)])
