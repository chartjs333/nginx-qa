"""Real PostgreSQL placement, state and phone API integration.

Native transport is replaced only by an in-process deterministic pool in these
tests; separate Server Edition qualification exercises the C++ worker.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
import uuid

from fastapi.testclient import TestClient
from nginx_qa.managed_runtime_v3 import RuntimeStore, canonical
from nginx_qa.managed_v3_cluster_db import Authority
from nginx_qa.managed_v3_cluster import ClusterAdapter, Node, physical_spec, db_now
from nginx_qa.native_managed_pool import ManagedAttempt
from nginx_qa.managed_v3_agent import AgentProtocol, ROLE_TOKEN_HEADER, stage_agent_result
from nginx_qa.managed_v3_agent_http import create_app
from nginx_qa.managed_v3_publication import install_bundle
from nginx_qa.managed_v3_workflow import reconcile, status
from nginx_qa.native_supervisor import SupervisorRejected

DSN=os.environ.get("NGINX_QA_TEST_POSTGRES_DSN")


class SimulatedPool:
    def __init__(self, results, bundle, *, complete=False):
        self.results,self.bundle=Path(results),Path(bundle)
        self.runs={}
        self.complete=complete
        self.stops=[]
        (self.results/"slot-a").mkdir(parents=True)
    def pool_status(self):
        busy=next((g for g,r in self.runs.items() if r["phase"] not in ("completed","failed","stopped")),None)
        return {"slots":[{"slot":"slot-a","generation":busy or "-","available":not busy,"reachable":True,
                          "cpu_quota_us":50000,"cpu_period_us":100000,"memory_limit_bytes":128*1024**2,"pids_limit":16}]}
    def prepare(self,spec):
        self.runs.setdefault(spec.generation,{**asdict(spec),"phase":"prepared","slot":"slot-a","checkpoints":[],"checkpoint_sequence":0})
        return dict(self.runs[spec.generation])
    def launch_prepared(self,gen):
        row=self.runs[gen]
        row["phase"]="completed" if self.complete else "running"
        if self.complete:
            shutil.copyfile(self.bundle,self.results/"slot-a"/(gen+".bundle"))
        row["checkpoints"]=[{"seq":1,"event":"started"}]
        row["checkpoint_sequence"]=1
        return dict(row)
    def stop(self,gen):
        if gen not in self.runs:
            raise SupervisorRejected("unknown_run")
        row=self.runs[gen]
        if row["phase"]!="completed":
            row["phase"]="stopped"
        self.stops.append(gen)
        return dict(row)


@unittest.skipUnless(DSN,"real PostgreSQL required")
class ClusterTests(unittest.TestCase):
    def setUp(self):
        from tests import test_managed_v3_native_protocol as fixture_module
        self.fixture=fixture_module.NativeProtocolTests("test_discovery_delivery_ack_nack_renew_and_restart")
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        dsn_file=self.root/"dsn"
        dsn_file.write_text(DSN,encoding="utf-8")
        self.schema="v3test_"+uuid.uuid4().hex
        self.authority=Authority({"schema":self.schema,"authority":str(uuid.uuid4()),"dsn_file":str(dsn_file)})
        self.addCleanup(self.drop_schema)
        self.store=RuntimeStore(self.root/"a",self.root/"artifacts",cluster=self.authority,initialize_cluster=True)
        self.other=RuntimeStore(self.root/"b",self.store.artifacts,cluster=self.authority)
        f=self.fixture
        self.aid,self.project,self.sprint=f.aid,f.project,f.sprint
        sha,head=install_bundle(self.store,f.bundle)
        self.spec=ManagedAttempt(generation="logical-gen",project=self.project,sprint=self.sprint,assignment=self.aid,
                                 process="logical-process",job="build",cpu_percent=50,memory_bytes=256*1024**2,
                                 process_count=32,wall_time_seconds=60,max_attempts=1,port=9876,health_path="/",
                                 artifact=sha,git_head=head,git_branch="fixture",git_cwd=".")
        self.state=f.state
        with self.store.connect() as c:
            c.execute("INSERT INTO packages VALUES(?)",("fixture",))
            c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)",(self.project,self.sprint,canonical(self.state),canonical(f.archive),"fixture"))
        self.adapter=ClusterAdapter(self.authority)

    def drop_schema(self):
        import psycopg
        from psycopg import sql
        with psycopg.connect(DSN,autocommit=True) as c:
            c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(self.schema)))

    def enqueue(self):
        self.state["assignments"][0]["migration_state"]="native"
        self.state["native_attempts"]=[asdict(self.spec)]
        with self.store.connect() as c:
            c.execute("UPDATE sprints SET state_json=? WHERE project=? AND sprint=?",(canonical(self.state),self.project,self.sprint))
            c.execute("""INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase)
                         VALUES(?,?,?,?,?,'ready')""",(self.spec.generation,self.project,self.sprint,self.aid,canonical(asdict(self.spec))))
        self.assertEqual(self.store.dispatch_once(),1)

    def node(self,name,*,complete=False,jobs=("build",)):
        p=self.root/name
        pool=SimulatedPool(p,self.fixture.bundle,complete=complete)
        return Node(self.authority,name,self.store.artifacts,p,jobs,adapter=pool,quota_check=lambda:True)

    def time_out(self):
        with self.authority.connect(placement=True) as c:
            current=db_now(c)
            c.execute("UPDATE v3_cluster_runs SET lease_until=? WHERE generation=?",(current-1,self.spec.generation))
            c.execute("UPDATE v3_cluster_nodes SET expires=?",(current-1,))

    def due(self):
        with self.store.connect() as c:
            c.execute("UPDATE attempts SET next_at=0 WHERE generation=?",(self.spec.generation,))

    def test_control_plane_and_phone_delivery_share_authority(self):
        f=self.fixture
        stage_agent_result(self.store,self.project,self.sprint,self.aid,f.bundle)
        creds={phone:hashlib.sha256(token.encode()).hexdigest() for phone,token in f.tokens.items()}
        headers={ROLE_TOKEN_HEADER:f.tokens["2864"]}
        a=TestClient(create_app(AgentProtocol(self.store,creds,self.root/"unused")))
        b=TestClient(create_app(AgentProtocol(self.other,creds,self.root/"unused")))
        claim=a.post(f.url,json=f.discovery,headers=headers)
        self.assertEqual(claim.status_code,200,claim.text)
        self.assertEqual(b.post(f.url,json=f.discovery,headers=headers).status_code,409)
        receipt=claim.json()["delivery"]["receipt"]
        ack=b.post("/api/v1/queue-deliveries/ack",json={"id":self.aid,"receipt":receipt})
        self.assertEqual(ack.status_code,200,ack.text)
        result=a.post(f.whoami(),json=f.result,headers=headers)
        self.assertEqual(result.status_code,200,result.text)
        self.assertEqual(b.post(f.whoami(),json=f.result,headers=headers).status_code,200)
        with self.other.connect() as c:
            self.assertEqual(c.execute("SELECT COUNT(*) FROM v3_results").fetchone()[0],1)
        self.assertFalse(self.other.path.exists())
        with self.assertRaises(ValueError):
            RuntimeStore(self.root/"wrong",self.store.artifacts,cluster=Authority({
                "schema":self.schema,"authority":str(uuid.uuid4()),"dsn_file":str(self.root/"dsn")}))

    def test_parallel_claims_and_fenced_failover(self):
        self.enqueue()
        a,b=self.node("host-a"),self.node("host-b",complete=True)
        # Both trusted launchers race for the same fixed native intent.
        with ThreadPoolExecutor(2) as ex:
            list(ex.map(lambda n:n.tick(),[a,b]))
        current=self.adapter.reconcile(self.spec.generation)
        self.assertIn(current["phase"],("running","completed"))
        self.assertEqual(current["cluster"]["epoch"],1)
        with self.authority.connect(placement=True) as c:
            self.assertEqual(c.execute("SELECT COUNT(*) FROM v3_cluster_placements").fetchone()[0],1)
        if current["cluster"]["node"]=="host-b":
            # Preserve deterministic failover test even when B wins the race:
            # this run finishes on B, and a separate test covers the loss.
            self.assertEqual(current["phase"],"completed")
        else:
            self._failover(a,b)
        self.due()
        self.other.dispatch_once()
        self.assertEqual(self.other.state(self.project,self.sprint)["execution"][0]["phase"],"completed")
        reconcile(self.other,{"outcomes":{"build":"DONE"}},self.root/"unused")
        with self.store.connect() as c:
            self.assertEqual(c.execute("SELECT COUNT(*) FROM v3_results").fetchone()[0],1)

    def _failover(self,a,b):
        with self.authority.connect(placement=True) as c:
            prior=c.execute("SELECT * FROM v3_cluster_runs WHERE generation=?",(self.spec.generation,)).fetchone()
        self.time_out()
        self.assertEqual(self.adapter.reconcile(self.spec.generation)["phase"],"pending")
        b.tick()
        current=self.adapter.reconcile(self.spec.generation)
        self.assertEqual(current["cluster"]["node"],"host-b")
        self.assertEqual(current["cluster"]["epoch"],2)
        self.assertNotEqual(current["cluster"]["physical"],prior["physical"])
        stale=dict(a.adapter.runs[prior["physical"]])
        self.assertFalse(a.report(prior,stale))
        a.tick()
        self.assertIn(prior["physical"],a.adapter.stops)
        with self.authority.connect(placement=True) as c:
            self.assertEqual(c.execute("SELECT disposition FROM v3_cluster_placements WHERE physical=?",(prior["physical"],)).fetchone()[0],"lost")
        self.assertEqual(self.adapter.reconcile(self.spec.generation)["phase"],"completed")

    def test_node_loss_and_late_result_rejected(self):
        self.enqueue()
        a,b=self.node("host-a"),self.node("host-b",complete=True)
        a.tick()
        self._failover(a,b)
        self.due()
        self.other.dispatch_once()
        result=self.other.state(self.project,self.sprint)["execution"][0]
        self.assertEqual(result["phase"],"completed")
        self.assertEqual(result["snapshot"]["cluster"]["epoch"],2)

    def test_incompatible_host_and_cancellation(self):
        self.enqueue()
        bad=self.node("wrong-host",jobs=("other-job",))
        self.assertEqual(bad.tick(),0)
        self.assertEqual(self.adapter.reconcile(self.spec.generation)["phase"],"pending")
        self.adapter.stop(self.spec.generation)
        good=self.node("good-host")
        self.assertEqual(good.tick(),0)
        self.assertEqual(self.adapter.reconcile(self.spec.generation)["phase"],"stopped")

    def test_pooled_phone_launcher_expiry_and_new_role_grant(self):
        import secrets
        f=self.fixture
        stage_agent_result(self.store,self.project,self.sprint,self.aid,f.bundle)
        keys={worker:"seq."+secrets.token_urlsafe(32) for worker in ("physical-a","physical-b")}
        sessions={"session":{"project":self.project,"sprint":self.sprint,"phones":["2864","2891","2892"],
                             "workers":{name:hashlib.sha256(token.encode()).hexdigest() for name,token in keys.items()}}}
        a=TestClient(create_app(AgentProtocol(self.store,{},self.root/"unused",sessions=sessions)))
        b=TestClient(create_app(AgentProtocol(self.other,{},self.root/"unused",sessions=sessions)))
        ha={ROLE_TOKEN_HEADER:keys["physical-a"]}
        hb={ROLE_TOKEN_HEADER:keys["physical-b"]}
        self.assertEqual(a.get("/api/v1/agents/whoami",headers=ha).status_code,200)
        self.assertEqual(b.get("/api/v1/agents/whoami",headers=hb).status_code,404)
        claim=a.post(f.url,json=f.discovery,headers=ha)
        self.assertEqual(claim.status_code,200,claim.text)
        old=claim.json()
        oldcap={ROLE_TOKEN_HEADER:old["sequence"]["capability"]}
        receipt={"id":self.aid,"receipt":old["delivery"]["receipt"]}
        self.assertEqual(a.post("/api/v1/queue-deliveries/ack",json=receipt,headers=oldcap).status_code,200)
        with self.authority.connect() as c:
            c.execute("UPDATE v3_sequence_hosts SET expires=?",(db_now(c)-1,))
        self.assertEqual(a.post(f.whoami(),json=f.result,headers=oldcap).status_code,403)
        first=b.get("/api/v1/agents/whoami",headers=hb)
        self.assertEqual(first.status_code,200,first.text)
        self.assertEqual(first.json()["cluster_session"],"session")
        second=b.post(f.url,json=f.discovery,headers=hb)
        self.assertEqual(second.status_code,200,second.text)
        new=second.json()
        self.assertNotEqual(new["sequence"]["capability"],old["sequence"]["capability"])
        self.assertTrue(new["execution_authorized"])
        self.assertEqual(a.post(f.whoami(),json=f.result,headers=oldcap).status_code,403)
        hc={ROLE_TOKEN_HEADER:new["sequence"]["capability"]}
        self.assertEqual(b.post(f.whoami(),json=f.result,headers=hc).status_code,200)
        next_claim=b.post(f.url,json=f.discovery,headers=hb)
        self.assertEqual(next_claim.status_code,200,next_claim.text)
        self.assertEqual(next_claim.json()["agent"]["phone"],"2891")
        self.assertEqual(a.get("/api/v1/agents/whoami",headers=ha).status_code,404)
        with self.assertRaises(ValueError):
            AgentProtocol(self.other,{},self.root/"unused",sessions={})

    def test_portable_cluster_snapshot_transfer(self):
        from nginx_qa.managed_v3_cluster_transfer import export_snapshot,import_snapshot
        stage_agent_result(self.store,self.project,self.sprint,self.aid,self.fixture.bundle)
        target=self.root/"portable"
        self.assertTrue(export_snapshot(self.store,target,writers_stopped=True)["exported"])
        second_schema="v3test_"+uuid.uuid4().hex
        second=Authority({"schema":second_schema,"authority":str(uuid.uuid4()),"dsn_file":str(self.root/"dsn")})
        def cleanup():
            import psycopg
            from psycopg import sql
            with psycopg.connect(DSN,autocommit=True) as c:
                c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(second_schema)))
        self.addCleanup(cleanup)
        dst=RuntimeStore(self.root/"restored",self.root/"restored-artifacts",cluster=second,initialize_cluster=True)
        self.assertTrue(import_snapshot(dst,target,writers_stopped=True)["imported"])
        self.assertEqual(dst.state(self.project,self.sprint)["state"],self.state)
        with dst.connect() as c:
            self.assertEqual(c.execute("SELECT COUNT(*) FROM v3_agent_staged").fetchone()[0],1)
        with self.assertRaises(ValueError):
            import_snapshot(dst,target,writers_stopped=True)

    def test_pooled_agents_are_distributed_across_two_projects(self):
        from copy import deepcopy
        import secrets
        from nginx_qa.managed_runtime_v3 import digest
        f=self.fixture
        archive=deepcopy(f.archive)
        archive["identity"]["project_id"]="project-b"
        other_state=deepcopy(self.state)
        other_state.update(project_id="project-b",legacy_state_sha256=digest(archive),archive_sha256=digest(archive))
        with self.store.connect() as c:
            c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)",("project-b",self.sprint,canonical(other_state),canonical(archive),"fixture"))
        keys={worker:"seq."+secrets.token_urlsafe(32) for worker in ("physical-a","physical-b")}
        membership={name:hashlib.sha256(token.encode()).hexdigest() for name,token in keys.items()}
        sessions={name:{"project":project,"sprint":self.sprint,"phones":["2864"],"workers":membership}
                  for name,project in (("first",self.project),("second","project-b"))}
        clients=[TestClient(create_app(AgentProtocol(store,{},self.root/"unused",sessions=sessions)))
                 for store in (self.store,self.other)]
        def claim(item):
            client,key=item
            headers={ROLE_TOKEN_HEADER:key}
            initial=client.get("/api/v1/agents/whoami",headers=headers)
            self.assertEqual(initial.status_code,200,initial.text)
            initial=initial.json()
            claim=client.post(f.url,json={**f.discovery,"project_id":initial["project_id"]},headers=headers)
            self.assertEqual(claim.status_code,200,claim.text)
            return claim.json()
        with ThreadPoolExecutor(2) as ex:
            cards=list(ex.map(claim,zip(clients,keys.values())))
        self.assertEqual({card["project_id"] for card in cards},{self.project,"project-b"})
        self.assertEqual({card["sequence"]["session"] for card in cards},{"first","second"})
        self.assertEqual(len({card["sequence"]["capability"] for card in cards}),2)
        self.assertEqual(clients[0].get("/internal/v3/ready").status_code,200)
        old=digest([{},sessions])
        self.authority.reconfigure("agent-auth",old,"f"*64)
        self.assertEqual(clients[0].get("/internal/v3/ready").status_code,503)

    def test_hard_deadline_fences_even_heartbeating_native_node(self):
        self.enqueue()
        a,b=self.node("host-a"),self.node("host-b",complete=True)
        a.tick()
        with self.authority.connect(placement=True) as c:
            c.execute("UPDATE v3_cluster_runs SET hard_deadline=? WHERE generation=?",(db_now(c)-1,self.spec.generation))
        self.assertEqual(self.adapter.reconcile(self.spec.generation)["phase"],"pending")
        b.tick()
        self.assertEqual(self.adapter.reconcile(self.spec.generation)["cluster"]["epoch"],2)

    def test_queued_native_intent_rechecks_scope_before_launch(self):
        from nginx_qa.scope_runtime_adapters import apply_scope_revision
        self.enqueue()
        f=self.fixture
        archive,_=apply_scope_revision(f.archive,[],assignment_id=self.aid,amendment_id="scope-queued",
            proposal={"instructions":"Do extra verification","retained_restrictions":["No deploy"],
                      "node_ids":["build"],"reviewer_ids":["reviewer-a","reviewer-b"]},
            source={"repository_key":f.repository,"commit":f.head,"path":"scope.json","sha256":"a"*64},
            authorization={"actor":"operator"},expected_scope_revision=0,applied_at="2026-01-01T00:00:00Z")
        # This is a fixture-only controlled legacy snapshot change, equivalent
        # to effective scope changing after the job was queued.
        with self.store.connect() as c:
            c.execute("UPDATE sprints SET archive_json=? WHERE project=? AND sprint=?",
                      (canonical(archive),self.project,self.sprint))
        worker=self.node("host-a")
        worker.tick()
        snap=self.adapter.reconcile(self.spec.generation)
        self.assertEqual(snap["phase"],"prepared")
        self.assertTrue(all(row["phase"]=="stopped" for row in worker.adapter.runs.values()))
        with self.authority.connect(placement=True) as c:
            self.assertEqual(c.execute("SELECT disposition FROM v3_cluster_placements").fetchone()[0],"scope_blocked")


class ClusterInventoryTests(unittest.TestCase):
    def test_job_digest_detects_byte_and_mode_changes(self):
        from nginx_qa.managed_v3_cluster import job_digest
        with tempfile.TemporaryDirectory() as path:
            root=Path(path)
            manifest=root/"jobs.tsv"
            jobs=root/"jobs";jobs.mkdir()
            manifest.write_text("example\t1\t/jobs/task\n")
            task=jobs/"task";task.write_text("first")
            a=job_digest(manifest,jobs)
            task.write_text("second")
            self.assertNotEqual(a,job_digest(manifest,jobs))
            before=job_digest(manifest,jobs)
            if os.name=="posix":
                task.chmod(0o755)
                self.assertNotEqual(before,job_digest(manifest,jobs))
                (jobs/"unsafe").symlink_to(task)
                with self.assertRaises(ValueError):
                    job_digest(manifest,jobs)

    def test_scheduler_respects_native_resource_ceilings(self):
        from types import SimpleNamespace
        from nginx_qa.managed_v3_cluster import fits
        spec=SimpleNamespace(cpu_percent=50,memory_bytes=256*1024**2,process_count=32)
        slot={"available":True,"reachable":True,"cpu_quota_us":50000,"cpu_period_us":100000,
              "memory_limit_bytes":256*1024**2,"pids_limit":32}
        self.assertTrue(fits(spec,slot))
        for field,value in (("cpu_quota_us",100000),("memory_limit_bytes",512*1024**2),("pids_limit",64)):
            self.assertFalse(fits(spec,{**slot,field:value}))
