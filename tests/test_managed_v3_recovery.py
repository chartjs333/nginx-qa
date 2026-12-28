"""Cutover of a real interrupted legacy integration, not host-side replay."""
import json
from pathlib import Path

from nginx_qa.managed_continuity import ManagedContinuityRuntime
from nginx_qa.managed_runtime_v3 import RuntimeStore, export_legacy
from nginx_qa.managed_v3_workflow import reconcile_one, status, load
from tests import test_managed_import as legacy
from tests import test_managed_v3_delivery as delivery
from tests.test_managed_runtime_v3 import APPROVAL
from tests.test_managed_v3_merge_gate import approve_fixture_merge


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
        approve_fixture_merge(store,self.project_id,sprint,self.base)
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

    def pending_coordinator(self, action):
        import copy
        graph=copy.deepcopy(self.manifest)
        graph["nodes"][0]["transitions"]["DONE"]="external"
        graph["nodes"].append({"id":"external","type":"terminal","status":"BLOCKED_EXTERNAL","message":"External dependency"})
        self.push_manifest(graph,"external dependency graph")
        importer=self.importer()
        sprint=importer.start(self.project_id,self.request).response["sprint_id"]
        runtime=ManagedContinuityRuntime(importer)
        runtime.drain_outbox(self.project_id,sprint)
        state=importer.store.runtime_state(self.project_id,sprint)
        a=state["assignments"][0]
        w=state["workspaces"][0]
        # Use exact pinned existing HEAD (no artificial repository state).
        runtime.submit_if_managed(self.project_id,a["agent_phone"],json.dumps(
            {"assignment_id":a["assignment_id"],"status":"DONE","result":"external dependency",
             "from_commit":a["initial_head_commit"],"git_commit":a["initial_head_commit"],
             "git_branch":w["assigned_branch"]}).encode())
        for r in importer.store.runtime_state(self.project_id,sprint)["review_assignments"]:
            runtime.submit_if_managed(self.project_id,r["reviewer_phone"],json.dumps(
                {"assignment_id":r["assignment_id"],"status":"APPROVE"}).encode())
        state=importer.store.runtime_state(self.project_id,sprint)
        context=state["coordinator_contexts"][0]
        class SimulatedCrash(RuntimeError):
            pass
        def fault(point,_):
            if point=="after_recovery_pending":
                raise SimulatedCrash()
        runtime=ManagedContinuityRuntime(importer,fault_injector=fault)
        params=({"node_id":a["node_id"],"source_commit":a["source_commit"]} if action=="CONTINUE_NODE" else
                {"reason_code":context["reason_code"],"operator_action":"Wait for external dependency"})
        payload={"assignment_id":context["context_id"],"idempotency_key":"recovery-fixture",
                 "action":action,"parameters":params}
        with self.assertRaises(SimulatedCrash):
            runtime.submit_if_managed(self.project_id,"2860",json.dumps(payload).encode())
        staged=importer.store.runtime_state(self.project_id,sprint)
        self.assertEqual(staged["recovery_records"][0]["status"],"pending")
        package=self.base/"package"
        export_legacy(importer.store.database_path,package,{},**APPROVAL)
        root,artifacts=self.base/"v3",self.base/"v3-artifacts"
        store=RuntimeStore(root,artifacts)
        store.import_package(package)
        self.assertTrue(reconcile_one(store,self.project_id,sprint,{}))
        import hashlib
        from fastapi.testclient import TestClient
        from nginx_qa.managed_v3_agent import AgentProtocol, ROLE_TOKEN_HEADER
        from nginx_qa.managed_v3_agent_http import create_app
        token="synthetic-coordinator-test-token"
        auth={"2860":hashlib.sha256(token.encode()).hexdigest()}
        with TestClient(create_app(AgentProtocol(store,auth,self.base/"results"))) as api:
            url=f"/api/v1/projects/{self.project_id}/agents/2860/whoami"
            answer=api.post(url,json=payload,headers={ROLE_TOKEN_HEADER:token})
            self.assertEqual(answer.status_code,200,answer.text)
            self.assertTrue(answer.json()["deduplicated"])
            changed={**payload,"parameters":{}}
            self.assertEqual(api.post(url,json=changed,headers={ROLE_TOKEN_HEADER:token}).status_code,409)
        return store,sprint,root,artifacts

    def test_pending_continue_node_recovers_once(self):
        store,sprint,root,artifacts=self.pending_coordinator("CONTINUE_NODE")
        after=store.state(self.project_id,sprint)["state"]
        self.assertEqual(len(after["assignments"]),2)
        self.assertEqual(after["assignments"][0]["status"],"completed")
        self.assertEqual(after["assignments"][1]["status"],"active")
        self.assertEqual(after["branch_leases"][0]["status"],"released")
        self.assertEqual(after["branch_leases"][1]["status"],"active")
        self.assertEqual(status(store,self.project_id,sprint)["legacy_recoveries"][0]["status"],"completed")
        reopened=RuntimeStore(root,artifacts)
        self.assertFalse(reconcile_one(reopened,self.project_id,sprint,{}))
        self.assertEqual(reopened.state(self.project_id,sprint)["state"],after)

    def test_pending_block_external_recovers_once(self):
        store,sprint,root,artifacts=self.pending_coordinator("BLOCK_EXTERNAL")
        self.assertTrue(reconcile_one(store,self.project_id,sprint,{}))
        state=store.state(self.project_id,sprint)["state"]
        self.assertEqual(state["legacy_status"],"blocked")
        self.assertEqual(state["active_assignment_ids"],[])
        self.assertEqual(len(state["assignments"]),1)
        self.assertEqual(state["branch_leases"][0]["status"],"released")
        self.assertEqual(status(store,self.project_id,sprint)["legacy_recoveries"][0]["status"],"completed")
        self.assertFalse(reconcile_one(RuntimeStore(root,artifacts),self.project_id,sprint,{}))

    def test_pending_rework_recovers_after_actual_workspace_failure(self):
        from nginx_qa.managed_continuity import _stable_id
        importer=self.importer()
        sprint=importer.start(self.project_id,self.request).response["sprint_id"]
        runtime=ManagedContinuityRuntime(importer)
        runtime.drain_outbox(self.project_id,sprint)
        state=importer.store.runtime_state(self.project_id,sprint)
        a=state["assignments"][0]
        w=state["workspaces"][0]
        runtime.submit_if_managed(self.project_id,a["agent_phone"],json.dumps(
            {"assignment_id":a["assignment_id"],"status":"DONE","result":"finished",
             "from_commit":a["initial_head_commit"],"git_commit":a["initial_head_commit"],
             "git_branch":w["assigned_branch"]}).encode())
        state=importer.store.runtime_state(self.project_id,sprint)
        receipt=state["result_receipts"][0]
        replacement=_stable_id("assignment",sprint,a["occurrence_id"],a["node_id"],a["graph_revision"],
                               "rework_result",1,receipt["result_key"],compact=True)
        # A real filesystem obstruction prevents the legacy workspace
        # from being prepared. No Git, SQLite or isolation method is mocked.
        obstruction=Path(w["expected_root"]).parent/replacement
        obstruction.mkdir()
        junk=obstruction/"not-a-git-repository"
        junk.write_text("obstruction")
        r=state["review_assignments"][0]
        feedback="Fix the result"
        runtime.submit_if_managed(self.project_id,r["reviewer_phone"],json.dumps(
            {"assignment_id":r["assignment_id"],"status":"REJECT","feedback":feedback}).encode())
        state=importer.store.runtime_state(self.project_id,sprint)
        context=next(c for c in state["coordinator_contexts"] if c["reason_code"]=="REWORK_ROUTING_FAILED")
        junk.unlink()
        obstruction.rmdir()
        class SimulatedCrash(RuntimeError):
            pass
        def fault(point,_):
            if point=="after_recovery_pending":
                raise SimulatedCrash()
        runtime=ManagedContinuityRuntime(importer,fault_injector=fault)
        with self.assertRaises(SimulatedCrash):
            runtime.submit_if_managed(self.project_id,"2860",json.dumps(
                {"assignment_id":context["context_id"],"idempotency_key":"rework-fixture","action":"ROUTE_REWORK",
                 "parameters":{"rejected_result_key":receipt["result_key"],"feedback":feedback}}).encode())
        package=self.base/"package"
        export_legacy(importer.store.database_path,package,{},**APPROVAL)
        root,artifacts=self.base/"v3",self.base/"v3-artifacts"
        store=RuntimeStore(root,artifacts)
        store.import_package(package)
        self.assertTrue(reconcile_one(store,self.project_id,sprint,{}))
        after=store.state(self.project_id,sprint)["state"]
        self.assertEqual(after["active_assignment_ids"],[replacement])
        self.assertEqual(after["branch_leases"][0]["status"],"released")
        self.assertEqual(after["branch_leases"][1]["status"],"active")
        self.assertEqual(status(store,self.project_id,sprint)["legacy_recoveries"][0]["status"],"completed")
        self.assertFalse(reconcile_one(RuntimeStore(root,artifacts),self.project_id,sprint,{}))

    def test_failed_import_retry_migrates_pinned_sources_and_replays(self):
        from nginx_qa.managed_import import ManagedImportError
        from nginx_qa.managed_v3_workflow import submit_coordinator
        def fail(point,_):
            if point=="after_validate":
                raise RuntimeError("inject failed import after frozen plan")
        importer=self.importer(fault_injector=fail)
        with self.assertRaises(ManagedImportError):
            importer.start(self.project_id,self.request)
        parent=importer.store.lookup(self.project_id,self.request.idempotency_key)
        sprint=parent["sprint_id"]
        failed=importer.store.runtime_state(self.project_id,sprint)
        self.assertEqual(failed["status"],"failed")
        context=failed["coordinator_contexts"][0]
        package=self.base/"retry-package"
        export_legacy(importer.store.database_path,package,{},**APPROVAL)
        store=RuntimeStore(self.base/"v3",self.base/"v3-artifacts")
        store.import_package(package)
        payload={"action":"RETRY_IMPORT","idempotency_key":"retry-import-one",
                 "parameters":{"failed_attempt_id":parent["attempt_id"],"recovery_idempotency_key":"new-import-one"}}
        response=submit_coordinator(store,self.project_id,sprint,context["context_id"],"coordinator",payload,{})
        self.assertEqual(response["status"],"RECOVERY_COMPLETED")
        self.assertFalse(response["deduplicated"])
        reopened=RuntimeStore(store.root,store.artifacts)
        replay=submit_coordinator(reopened,self.project_id,sprint,context["context_id"],"coordinator",payload,{})
        self.assertTrue(replay["deduplicated"])
        self.assertEqual(replay["produced_record_ids"],response["produced_record_ids"])
        state=reopened.state(self.project_id,sprint)["state"]
        self.assertEqual(state["legacy_status"],"active")
        self.assertEqual(len(state["assignments"]),1)
        self.assertEqual(len(state["branch_leases"]),1)
        with reopened.connect() as c:
            _,archive,domain=load(c,self.project_id,sprint)
            self.assertEqual(archive["status"],"failed")
            self.assertEqual([a["status"] for a in domain["import_attempts"]],["failed","succeeded"])
        changed={**payload,"parameters":{**payload["parameters"],"recovery_idempotency_key":"different"}}
        with self.assertRaises(ValueError):
            submit_coordinator(reopened,self.project_id,sprint,context["context_id"],"coordinator",changed,{})

    def test_native_graph_repair_checks_commit_replays_and_preserves_archive(self):
        import hashlib
        from nginx_qa.managed_v3_repair import repair
        from nginx_qa.managed_continuity import ManagedContinuityError
        importer=self.importer()
        sprint=importer.start(self.project_id,self.request).response["sprint_id"]
        package=self.base/"repair-package"
        export_legacy(importer.store.database_path,package,{},**APPROVAL)
        store=RuntimeStore(self.base/"v3",self.base/"v3-artifacts")
        store.import_package(package)
        patch={"checksum_metadata":[{"path":"service.py","sha256":hashlib.sha256((self.source/"service.py").read_bytes()).hexdigest()}]}
        request={"expected_revision":1,"repair_source_commit":self.commit,"idempotency_key":"graph-repair-one","patch":patch}
        result=repair(store,sprint,request)
        self.assertEqual(result["graph_revision"],2)
        self.assertTrue(repair(RuntimeStore(store.root,store.artifacts),sprint,request)["deduplicated"])
        with self.assertRaises(ManagedContinuityError):
            repair(store,sprint,{**request,"idempotency_key":"stale"})
        with store.connect() as c:
            _,archive,domain=load(c,self.project_id,sprint)
            self.assertEqual(archive["graph_revision"],1)
            self.assertEqual(domain["graph_revision"],2)
            self.assertEqual(len(domain["repairs"]),1)
