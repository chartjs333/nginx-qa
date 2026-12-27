"""Cutover of a real interrupted legacy integration, not host-side replay."""
import json
from pathlib import Path

from nginx_qa.managed_continuity import ManagedContinuityRuntime
from nginx_qa.managed_runtime_v3 import RuntimeStore, export_legacy
from nginx_qa.managed_v3_workflow import reconcile_one, status, load
from tests import test_managed_import as legacy
from tests import test_managed_v3_delivery as delivery
from tests.test_managed_runtime_v3 import APPROVAL


class LegacyRecoveryTests(legacy.ManagedImportFixture):
    parallel_graph=delivery.ManagedWorkflowTests.parallel_graph
    push_manifest=legacy.TransactionalSprintImporterTests.push_manifest

    def test_prepared_integration_migrates_and_restarts_without_duplicate_effects(self):
        self.parallel_graph()
        importer=self.importer()
        sprint=importer.start(self.project_id,self.request).response["sprint_id"]
        state=importer.store.runtime_state(self.project_id,sprint)
        runtime=ManagedContinuityRuntime(importer)
        runtime.drain_outbox(self.project_id,sprint)
        parent_ids=[]
        for a in state["assignments"]:
            w=next(w for w in state["workspaces"] if w["workspace_id"]==a["workspace_id"])
            work=Path(w["expected_root"])
            self.git("config","user.name","Legacy worker",cwd=work)
            self.git("config","user.email","worker@example.invalid",cwd=work)
            filename=a["node_id"]+".txt"
            (work/filename).write_text("legacy result")
            self.git("add",filename,cwd=work)
            self.git("commit","-m","legacy result",cwd=work)
            head=self.git("rev-parse","HEAD",cwd=work)
            self.git("push",str(self.remote),"HEAD:refs/heads/"+w["assigned_branch"],cwd=work)
            body={"assignment_id":a["assignment_id"],"status":"DONE","result":"finished",
                  "from_commit":a["initial_head_commit"],"git_commit":head,"git_branch":w["assigned_branch"]}
            runtime.submit_if_managed(self.project_id,a["agent_phone"],json.dumps(body).encode())
            parent_ids.append(head)
        state=importer.store.runtime_state(self.project_id,sprint)
        # Commit every review receipt, but intentionally interrupt each
        # after durable commit (the legacy crash hook) before reconciliation.
        class SimulatedCrash(RuntimeError):
            pass
        def fault(point,_):
            if point=="after_review_commit":
                raise SimulatedCrash()
        runtime=ManagedContinuityRuntime(importer,fault_injector=fault)
        for r in state["review_assignments"]:
            with self.assertRaises(SimulatedCrash):
                runtime.submit_if_managed(self.project_id,r["reviewer_phone"],
                    json.dumps({"assignment_id":r["assignment_id"],"status":"APPROVE"}).encode())
        state=importer.store.runtime_state(self.project_id,sprint)
        # One real legacy scheduler step persists a PREPARED integration
        # and exact parent ordering; stop before it commits its worktree.
        runtime=ManagedContinuityRuntime(importer)
        if not state["integrations"]:
            self.assertTrue(runtime._schedule_one(self.project_id,sprint,state), (state["status"],state["workflow"]["transition_tokens"]))
        state=importer.store.runtime_state(self.project_id,sprint)
        self.assertEqual(state["integrations"][0]["status"],"PREPARED")
        package=self.base/"package"
        export_legacy(importer.store.database_path,package,{},**APPROVAL)
        root,artifacts=self.base/"v3",self.base/"v3-artifacts"
        store=RuntimeStore(root,artifacts)
        store.import_package(package)
        self.assertTrue(reconcile_one(store,self.project_id,sprint,{}))
        result=store.state(self.project_id,sprint)["state"]
        self.assertEqual(len(result["integration_workspaces"]),1)
        self.assertEqual(result["integration_workspaces"][0]["artifact_status"],"completed")
        self.assertEqual(sum(t["status"]=="consumed" for t in status(store,self.project_id,sprint)["tokens"]),2)
        reopened=RuntimeStore(root,artifacts)
        self.assertFalse(reconcile_one(reopened,self.project_id,sprint,{}))
        self.assertEqual(reopened.state(self.project_id,sprint)["state"],result)
        with reopened.connect() as c:
            _,_,domain=load(c,self.project_id,sprint)
            self.assertEqual(domain["legacy_integrations"][0]["status"],"COMMITTED")
            head=domain["legacy_integrations"][0]["integration_commit"]
            from nginx_qa.managed_v3_publication import bundle_repo
            with bundle_repo(artifacts/(domain["integrations"][0]["artifact"]+".bundle")) as (repo,_):
                self.assertEqual(self.git("rev-list","--parents","-n","1",head,cwd=repo).split()[1:],parent_ids)
