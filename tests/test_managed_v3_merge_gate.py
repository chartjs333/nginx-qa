"""Real Git/SQLite merge-gate contract; terminal pool receipts are fixture inputs.
Native process isolation/export is qualified independently in Docker.
"""
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from nginx_qa.managed_git_safety import git,git_env
from nginx_qa.managed_runtime_v3 import RuntimeStore,canonical,digest,validate_state
from nginx_qa.managed_v3_publication import install_bundle
from nginx_qa import managed_v3_workflow as flow
from nginx_qa.managed_v3_agent import AgentProtocol

def policy(job, port):
    return {"job":job,"cpu_percent":50,"memory_bytes":16777216,"process_count":8,
            "wall_time_seconds":30,"max_attempts":1,"port":port,"health_path":"/health",
            "startup_seconds":10,"backoff_seconds":0}
CONFIG={"resolver":policy("merge-resolver",18081),"verifier":policy("merge-verifier",18082)}



def approve_fixture_merge(store, project, sprint, root):
    """Contract fixture: inject native terminal receipt, not a live pool run."""
    flow.reconcile_one(store,project,sprint,{},CONFIG)
    gate=flow.status(store,project,sprint)["merge_gates"][0]
    assert gate["phase"]=="verifying",gate
    with store.connect() as c:
        gen=c.execute("SELECT generation FROM attempts WHERE assignment=?",(gate["assignment"],)).fetchone()[0]
        c.execute("UPDATE attempts SET phase='completed',snapshot_json=? WHERE generation=?",
            (canonical({"generation":gen,"slot":"slot-a","phase":"completed","assignment":gate["assignment"],
                        "project":project,"sprint":sprint}),gen))
    results=Path(root)/"fixture-native-results"
    (results/"slot-a").mkdir(parents=True,exist_ok=True)
    shutil.copyfile(store.artifacts/(gate["artifact"]+".bundle"),results/"slot-a"/(gen+".bundle"))
    flow.submit_result(store,project,sprint,gate["assignment"],"DONE",result_root=results)
    for r in flow.status(store,project,sprint)["active_reviews"]:
        flow.review(store,project,sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
    assert flow.reconcile_one(store,project,sprint,{},CONFIG)

class MergeGateTests(unittest.TestCase):
    project="project"
    sprint="sprint"
    env=dict(git_env(),GIT_AUTHOR_NAME="QA fixture",GIT_AUTHOR_EMAIL="qa@example.invalid",
             GIT_COMMITTER_NAME="QA fixture",GIT_COMMITTER_EMAIL="qa@example.invalid")

    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.store=RuntimeStore(self.root/"state",self.root/"artifacts")
        self.results=self.root/"results"
        (self.results/"slot-a").mkdir(parents=True)
        self.repo=self.root/"repo"
        self.repo.mkdir()
        git(self.repo,"init","--initial-branch=base","--template=")
        (self.repo/"shared.txt").write_bytes(b"base\n")
        git(self.repo,"add",".")
        git(self.repo,"commit","-m","base",env=self.env)
        self.base=git(self.repo,"rev-parse","HEAD").stdout.decode().strip()

    def seed(self,conflict,parents=("left","right")):
        assignments=[];workspaces=[];receipts=[];occurrences=[];tokens=[]
        nodes=[]
        for index,name in enumerate(parents):
            git(self.repo,"checkout","-B",name,self.base)
            (self.repo/("shared.txt" if conflict else name+".txt")).write_text(name+"\n")
            git(self.repo,"add",".")
            git(self.repo,"commit","-m",name,env=self.env)
            head=git(self.repo,"rev-parse","HEAD").stdout.decode().strip()
            bundle=self.root/(name+".bundle")
            git(self.repo,"bundle","create",str(bundle),"HEAD")
            artifact,_=install_bundle(self.store,bundle)
            aid="a-"+name; wid="w-"+name; occ="o-"+name; key="r-"+name
            node={"id":name,"agent":{"id":name,"phone":str(2864+index),"name":name,"profile":name},
                  "workspace":{"access":"read"},"tasks":[],"transitions":{"DONE":"join"}}
            nodes.append(node)
            assignments.append({"assignment_id":aid,"node_id":name,"occurrence_id":occ,"status":"completed",
                   "workspace_id":wid,"source_commit":self.base,"initial_head_commit":self.base,
                   "branch_lease_id":None,"migration_state":"historical"})
            workspaces.append({"workspace_id":wid,"assignment_id":aid,"source_commit":self.base,
                "initial_head_commit":self.base,"legacy_branch":None,"artifact":artifact,
                "head":head,"native_branch":name,"cwd":"."})
            receipts.append({"assignment_id":aid,"result_key":key,"result_commit":head,"outcome":"DONE"})
            occurrences.append({"occurrence_id":occ,"node_id":name,"generation":1,"state":"completed","graph_revision":1})
            tokens.append({"token_id":"t-"+name,"source_occurrence_id":occ,"source_node_id":name,
                "source_graph_revision":1,"result_key":key,"target_node_id":"join","target_graph_revision":None,
                "status":"available","consumed_by_occurrence_id":None,"created_at":"2026-01-01T00:00:00Z"})
        nodes.extend([{"id":"join","agent":{"id":"join","phone":"2870","name":"Join","profile":"join"},
               "workspace":{"access":"read","join_strategy":"merge_no_ff"},"tasks":[],
               "activation_policy":"all_parents","join_parent_order":list(parents),"transitions":{"DONE":"done"}},
               {"id":"done","type":"terminal","status":"COMPLETED"}])
        archive={"schema_version":2,"sprint_type":"managed_workspace_v1","sprint_id":self.sprint,
            "identity":{"project_id":self.project},"status":"active","graph_revision":1,
            "graph_revisions":[{"revision":1,"definition":{"nodes":nodes,"execution":{
                "reviewers":[{"id":"review-a","phone":"2891","name":"Reviewer A"},{"id":"review-b","phone":"2892","name":"Reviewer B"}],
                "max_rework_cycles":2}}}],"workflow":{"occurrences":occurrences,"transition_tokens":tokens},
            "result_receipts":receipts,"review_assignments":[],"reviews":[],
            "assignments":[{**a,"graph_revision":1,"rework_cycle":0} for a in assignments],
            "port_leases":[],"repository":{"canonical_remote":"example.invalid/org/repo","mirror_storage_key":"mirror-"+"a"*64}}
        state=validate_state({"schema_version":3,"runtime_kind":"native-isolated-pool","project_id":self.project,
             "sprint_id":self.sprint,"legacy_status":"active","legacy_state_sha256":digest(archive),
             "archive_sha256":digest(archive),"checkpoint_count":0,"checkpoints_sha256":digest([]),
             "active_assignment_ids":[],"assignments":assignments,"workspaces":workspaces,
             "integration_workspaces":[],"branch_leases":[],"native_attempts":[]})
        with self.store.connect() as c:
            c.execute("INSERT INTO packages VALUES(?)",("fixture",))
            c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)",(self.project,self.sprint,canonical(state),canonical(archive),"fixture"))

    def step(self,config=CONFIG):
        return flow.reconcile_one(self.store,self.project,self.sprint,{},config)

    def status(self):
        return flow.status(self.store,self.project,self.sprint)

    def gate(self):
        return self.status()["merge_gates"][0]

    def complete(self, *, resolve=False, invalid=False, automatic=False):
        gate=self.gate(); aid=gate["assignment"]
        with self.store.connect() as c:
            row=c.execute("SELECT generation,spec_json FROM attempts WHERE assignment=?",(aid,)).fetchone()
            gen,spec=row[0],json.loads(row[1])
        source=self.store.artifacts/(gate["artifact"]+".bundle")
        bundle=self.results/"slot-a"/(gen+".bundle")
        if resolve:
            work=self.root/("resolution-"+gen)
            git(self.root,"clone","--no-hardlinks",str(source),str(work))
            git(work,"checkout","-B",spec["git_branch"],gate["head"])
            (work/"shared.txt").write_text("left and right integrated\n" if not invalid else "<<<<<<< left\nleft\n=======\nright\n>>>>>>> right\n")
            git(work,"add","shared.txt")
            git(work,"commit","-m","resolver candidate",env=self.env)
            git(work,"bundle","create",str(bundle),"HEAD")
        else:
            shutil.copyfile(source,bundle)
        with self.store.connect() as c:
            c.execute("UPDATE attempts SET phase='completed',snapshot_json=? WHERE generation=?",
                (canonical({"generation":gen,"slot":"slot-a","phase":"completed","assignment":aid,
                            "project":self.project,"sprint":self.sprint}),gen))
        if automatic:
            return flow.reconcile(self.store,{"integration":CONFIG},self.results)
        return flow.submit_result(self.store,self.project,self.sprint,aid,"DONE",result_root=self.results)

    def reviews(self, reject=False):
        reviews=self.status()["active_reviews"]
        self.assertEqual(len(reviews),2)
        if reject:
            r=reviews[0];flow.review(self.store,self.project,self.sprint,r["assignment_id"],r["reviewer_id"],"REJECT","failed combined test")
            return
        for index,r in enumerate(reviews):
            flow.review(self.store,self.project,self.sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
            if index==0:
                self.assertEqual(self.gate()["phase"],"reviews_pending")
                self.assertFalse(self.step())

    def scope_amendment(self):
        from nginx_qa.scope_runtime_adapters import apply_scope_revision
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            state,archive,domain=flow.load(c,self.project,self.sprint)
            projection=flow.scope_projection(state,domain)
            # The approved amendment was issued while a parent was active.
            projection["assignments"][0]["status"]="active"
            changed,_=apply_scope_revision(projection,[],assignment_id=projection["assignments"][0]["assignment_id"],
                amendment_id="scope-merge",proposal={"instructions":"Check combined code","retained_restrictions":["No deploy"],
                    "node_ids":["left","join"],"reviewer_ids":["review-a","review-b"]},
                source={"repository_key":"example.invalid/org/repo","commit":self.base,"path":"shared.txt","sha256":"a"*64},
                authorization={"actor":"operator"},expected_scope_revision=0,applied_at="2026-01-01T00:00:00Z")
            domain["scope_control"]=changed["scope_control"]
            flow.save(c,state,domain)

    def test_scope_merge_review_ack_and_dispatch(self):
        from nginx_qa.scope_runtime_adapters import acknowledge_scope
        from nginx_qa.legacy_scope_control import LegacyScopeControlError
        self.seed(False)
        self.scope_amendment()
        self.assertTrue(self.step({}))
        self.assertEqual(self.gate()["scope_authorization"]["amendment_id"],"scope-merge")
        self.assertTrue(self.step())
        self.complete()
        for r in self.status()["active_reviews"]:
            with self.store.connect() as c:
                c.execute("BEGIN IMMEDIATE")
                state,archive,domain=flow.load(c,self.project,self.sprint)
                context=flow.scope_binding(domain,r["assignment_id"])["scope_context"]
                with self.assertRaises(LegacyScopeControlError):
                    flow.require_scope(domain,r["assignment_id"],context)
                changed,_=acknowledge_scope(flow.scope_projection(state,domain),r["assignment_id"],context,flow.now())
                domain["scope_control"]=changed["scope_control"]
                flow.save(c,state,domain)
            flow.review(self.store,self.project,self.sprint,r["assignment_id"],r["reviewer_id"],"APPROVE",scope_context=context)
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["phase"],"dispatched")
        with self.store.connect() as c:
            state,_,domain=flow.load(c,self.project,self.sprint)
            join=next(a for a in state["assignments"] if a["node_id"]=="join" and a["status"]=="active")
            self.assertIsNotNone(flow.scope_binding(domain,join["assignment_id"]))

    def test_scope_revocation_prevents_dispatch_and_preserves_tokens(self):
        self.seed(False)
        self.scope_amendment()
        self.step({})
        self.step()
        self.complete()
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            state,_,domain=flow.load(c,self.project,self.sprint)
            # Model revocation at the authorization boundary; old approvals
            # cannot dispatch even if scope is now absent.
            domain["scope_control"]=None
            flow.save(c,state,domain)
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["error"],"INTEGRATION_SCOPE_AUTHORIZATION_REQUIRED")
        self.assertTrue(all(t["status"]=="available" for t in self.status()["tokens"]))
        self.assertEqual(self.status()["active_reviews"],[])
        flow.retry_integration(self.store,self.project,self.sprint,"join")
        self.assertEqual(self.gate()["phase"],"awaiting_verification")
        self.assertTrue(self.step())
        self.complete()
        self.reviews()
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["phase"],"dispatched")

    def test_octopus_parent_vector_is_exact_after_restart(self):
        from nginx_qa.managed_v3_publication import bundle_repo
        self.seed(False,parents=("left","right","third"))
        self.assertTrue(self.step({}))
        parents=self.gate()["parents"]
        self.store=RuntimeStore(self.store.root,self.store.artifacts)
        self.assertTrue(self.step())
        self.complete()
        self.reviews()
        self.assertTrue(self.step())
        gate=self.gate()
        with bundle_repo(self.store.artifacts/(gate["artifact"]+".bundle"),head=gate["head"]) as (repo,head):
            self.assertEqual(git(repo,"rev-list","--parents","-n","1",head).stdout.decode().split()[1:],parents)
        self.assertFalse(self.step())
        self.assertTrue(all(t["status"]=="consumed" for t in self.status()["tokens"]))

    def test_octopus_conflict_needs_exact_parent_order_and_verification(self):
        from nginx_qa.managed_v3_publication import bundle_repo
        self.seed(True,parents=("left","right","third"))
        self.assertTrue(self.step({}))
        self.assertEqual(self.status()["blockers"][0]["reason"],"INTEGRATION_CONFLICT")
        self.assertTrue(all(t["status"]=="available" for t in self.status()["tokens"]))
        with self.store.connect() as c:
            state,_,domain=flow.load(c,self.project,self.sprint)
            selected=flow.ManagedContinuityRuntime._ready_tokens(domain,"join")
            inputs=[flow.input_bundle(self.store,c,state,domain,t["result_key"]) for t in selected]
        parents=[h for _,h in inputs]
        repo=self.root/"manual-octopus"
        git(self.root,"clone","--no-hardlinks",str(self.store.artifacts/(inputs[0][0]+".bundle")),str(repo))
        for index,(artifact,head) in enumerate(inputs[1:],1):
            git(repo,"fetch",str(self.store.artifacts/(artifact+".bundle")),"HEAD:refs/heads/parent-"+str(index))
        (repo/"shared.txt").write_bytes(b"all three reconciled\n")
        git(repo,"add","shared.txt")
        tree=git(repo,"write-tree").stdout.decode().strip()
        def proposal(order,name):
            args=[arg for parent in order for arg in ("-p",parent)]
            head=git(repo,"commit-tree",tree,*args,"-m","Resolved octopus",env=self.env).stdout.decode().strip()
            git(repo,"update-ref","HEAD",head)
            bundle=self.root/name
            git(repo,"bundle","create",str(bundle),"HEAD")
            return bundle,head
        wrong,_=proposal(list(reversed(parents)),"wrong-order.bundle")
        with self.assertRaisesRegex(ValueError,"INTEGRATION_PARENT_VECTOR_MISMATCH"):
            flow.resolve_integration(self.store,self.project,self.sprint,"join",wrong)
        self.assertTrue(all(t["status"]=="available" for t in self.status()["tokens"]))
        correct,head=proposal(parents,"exact-order.bundle")
        self.assertTrue(flow.resolve_integration(self.store,self.project,self.sprint,"join",correct)["verification_required"])
        self.assertTrue(self.step())
        self.complete()
        self.reviews()
        self.assertTrue(self.step())
        gate=self.gate()
        self.assertEqual(gate["head"],head)
        with bundle_repo(self.store.artifacts/(gate["artifact"]+".bundle"),head=head) as (repo,actual):
            self.assertEqual(git(repo,"rev-list","--parents","-n","1",actual).stdout.decode().split()[1:],parents)

    def test_pending_legacy_apply_repair_octopus_restores_exact_record_ids(self):
        import hashlib
        from copy import deepcopy
        from tests.test_managed_import import ManagedImportFixture
        from nginx_qa.sprint_types import canonical_json_sha256,recovery_request_fingerprint,managed_integration_id,managed_integration_workspace_id
        from nginx_qa.managed_v3_publication import bundle_repo
        self.seed(False,parents=("left","right","third"))
        with self.store.connect() as c:
            raw=c.execute("SELECT archive_json FROM sprints").fetchone()[0]
            archive=json.loads(raw)
            graph=ManagedImportFixture.manifest_fixture(hashlib.sha256(b"base\n").hexdigest())
            graph["files"][0]["path"]="shared.txt"
            graph["execution"].pop("start_node")
            graph["execution"].update(mode="parallel",start_nodes=["left","right","third"])
            nodes=deepcopy(archive["graph_revisions"][0]["definition"]["nodes"][:-1])
            for node in nodes:
                node["tasks"]=[{"task_id":"TASK-"+node["id"],"queue":"worker-all","message":"Check source"}]
                node["agent"].pop("profile",None)
            target=nodes[-1]
            target["transitions"]={"DONE":"completed"}
            target["workspace"]["join_strategy"]="require_same_commit"
            graph["nodes"]=nodes+graph["nodes"][1:]
            graph["nodes"][-2]["transitions"]["RESUME"]="left"
            archive["graph_revisions"]=[{"revision":1,"definition":graph,"definition_sha256":canonical_json_sha256(graph)}]
            ids=[t["token_id"] for t in archive["workflow"]["transition_tokens"]]
            join={"target_graph_revision":1,"target_node_id":"join","trigger_token_ids":ids,"integration_id":None}
            context={"context_id":"repair-context","graph_revision":1,"failure_scope":"integration","join_target":join,"reason_code":"JOIN_SOURCE_DIVERGED"}
            changed=deepcopy(target)
            changed["workspace"]["join_strategy"]="merge_no_ff"
            request={"expected_revision":1,"repair_source_commit":self.base,"idempotency_key":"graph-repair","patch":{"future_nodes":[changed]}}
            params={"request":request}
            fingerprint=recovery_request_fingerprint("repair-context",1,"APPLY_REPAIR",None,None,params,join)
            archive["coordinator_contexts"]=[context]
            archive["recovery_records"]=[{"recovery_id":"legacy-repair","context_id":"repair-context","status":"pending",
                "action":"APPLY_REPAIR","graph_revision":1,"parameters":params,"request_fingerprint":fingerprint,
                "join_target":join,"idempotency_key":"apply-repair","coordinator_id":"coordinator"}]
            c.execute("UPDATE sprints SET archive_json=?",(canonical(archive),))
        self.assertTrue(self.step({}))
        recovery=self.status()["legacy_recoveries"][0]
        self.assertEqual(recovery["status"],"pending")
        rid=recovery["produced_record_ids"][0]
        self.assertTrue(self.step({}))
        parents=self.gate()["parents"]
        self.assertTrue(self.step())
        self.complete()
        self.reviews()
        self.assertTrue(self.step())
        restarted=RuntimeStore(self.store.root,self.store.artifacts)
        with restarted.connect() as c:
            state,old,domain=flow.load(c,self.project,self.sprint)
            self.assertEqual(old,archive)
            self.assertEqual(domain["graph_revision"],2)
            recovery=domain["legacy_recoveries"][0]
            self.assertEqual(recovery["status"],"completed")
            iid=managed_integration_id(self.sprint,2,"join",ids)
            wid=managed_integration_workspace_id(self.sprint,2,"join",ids)
            self.assertEqual(recovery["produced_record_ids"],[rid,iid,wid])
            self.assertEqual(state["integration_workspaces"][0]["workspace_artifact_id"],wid)
            gate=domain["merge_gates"][0]
            with bundle_repo(restarted.artifacts/(gate["artifact"]+".bundle"),head=gate["head"]) as (repo,head):
                self.assertEqual(git(repo,"rev-list","--parents","-n","1",head).stdout.decode().split()[1:],parents)
        self.assertFalse(flow.reconcile_one(restarted,self.project,self.sprint,{}))
        self.assertEqual(flow.status(restarted,self.project,self.sprint)["legacy_recoveries"][0],recovery)

    def test_clean_merge_requires_independent_job_and_two_reviews(self):
        self.seed(False)
        self.assertTrue(self.step({}))
        self.assertEqual(self.gate()["phase"],"awaiting_verification")
        self.assertFalse(self.step({}))
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["phase"],"verifying")
        # Original tokens remain available, downstream task absent.
        self.assertTrue(all(t["status"]=="available" for t in self.status()["tokens"]))
        self.store=RuntimeStore(self.store.root,self.store.artifacts)
        self.complete()
        self.reviews()
        self.assertEqual(self.gate()["phase"],"accepted")
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["phase"],"dispatched")
        self.assertTrue(all(t["status"]=="consumed" for t in self.status()["tokens"]))
        self.assertFalse(self.step())

    def test_conflict_routes_to_private_resolver_then_independent_verifier(self):
        self.seed(True)
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["phase"],"awaiting_resolution")
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["phase"],"resolving")
        resolver=self.gate()["assignment"]
        with self.store.connect() as c:
            protocol=AgentProtocol(self.store,{},self.results)
            self.assertFalse(any(entry[4]["assignment_id"]==resolver for entry in protocol._bindings(c,self.project)))
        self.complete(resolve=True)
        self.assertEqual(self.gate()["phase"],"awaiting_verification")
        self.assertTrue(self.step())
        self.assertNotEqual(resolver,self.gate()["assignment"])
        self.complete()
        self.reviews()
        self.assertTrue(self.step())
        self.assertEqual(self.gate()["phase"],"dispatched")
        self.assertEqual(self.status()["publications"],[])
        self.assertTrue(self.gate()["resolution_generation"])
        self.assertTrue(self.gate()["verification_generation"])

    def test_conflict_markers_cannot_be_approved_and_rejection_stops_gate(self):
        self.seed(True);self.step();self.step()
        with self.assertRaises(ValueError):
            self.complete(resolve=True,invalid=True)
        self.assertEqual(self.gate()["phase"],"resolving")
        self.assertEqual(self.status()["active_reviews"],[])
        self.assertTrue(all(t["status"]=="available" for t in self.status()["tokens"]))

    def test_controller_accepts_completed_private_job_without_outcome_mapping(self):
        self.seed(True);self.step();self.step()
        self.complete(resolve=True,automatic=True)
        if self.gate()["phase"]=="awaiting_verification":
            self.step()
        self.assertEqual(self.gate()["phase"],"verifying")
        self.complete(automatic=True)
        self.assertEqual(self.gate()["phase"],"reviews_pending")

    def test_review_rejection_keeps_parent_tokens(self):
        self.seed(False);self.step();self.step();self.complete();self.reviews(reject=True)
        self.assertEqual(self.gate()["phase"],"blocked")
        self.assertFalse(self.step())
        self.assertTrue(all(t["status"]=="available" for t in self.status()["tokens"]))

    def test_missing_or_same_verifier_job_is_fail_closed(self):
        self.seed(False);self.step({})
        with self.assertRaises(ValueError):
            self.step({"resolver":CONFIG["verifier"],"verifier":CONFIG["verifier"]})
        self.assertEqual(self.gate()["phase"],"awaiting_verification")

if __name__=="__main__":
    unittest.main()
