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
        (self.repo/"shared.txt").write_text("base\n")
        git(self.repo,"add",".")
        git(self.repo,"commit","-m","base",env=self.env)
        self.base=git(self.repo,"rev-parse","HEAD").stdout.decode().strip()

    def seed(self,conflict):
        assignments=[];workspaces=[];receipts=[];occurrences=[];tokens=[]
        nodes=[]
        for index,name in enumerate(("left","right")):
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
        nodes.extend([{"id":"join","agent":{"id":"join","phone":"2866","name":"Join","profile":"join"},
               "workspace":{"access":"read","join_strategy":"merge_no_ff"},"tasks":[],
               "activation_policy":"all_parents","join_parent_order":["left","right"],"transitions":{"DONE":"done"}},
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
