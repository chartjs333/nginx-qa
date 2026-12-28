"""Cutover of a real interrupted legacy integration, not host-side replay."""
import json
import unittest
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
        self.assertTrue(reconcile_one(reopened,self.project_id,sprint,{}))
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

    def test_migrates_import_child_already_accepted_on_legacy(self):
        from datetime import datetime,timezone
        from nginx_qa.managed_import import ManagedImportError
        from nginx_qa.sprint_types import recovery_request_fingerprint
        from nginx_qa.managed_v3_workflow import submit_coordinator
        def fail(point,_):
            if point=="after_validate":
                raise RuntimeError("inject failure after frozen plan")
        importer=self.importer(fault_injector=fail)
        with self.assertRaises(ManagedImportError):
            importer.start(self.project_id,self.request)
        parent=importer.store.lookup(self.project_id,self.request.idempotency_key)
        sprint=parent["sprint_id"]
        ctx=importer.store.runtime_state(self.project_id,sprint)["coordinator_contexts"][0]
        params={"failed_attempt_id":parent["attempt_id"],"recovery_idempotency_key":"legacy-child-key"}
        fingerprint=recovery_request_fingerprint(ctx["context_id"],ctx["graph_revision"],"RETRY_IMPORT",parent["attempt_id"],None,params)
        def pending(state,_):
            state["recovery_records"].append({"recovery_id":"fixture-import-recovery","coordinator_id":"coordinator",
                "context_id":ctx["context_id"],"graph_revision":ctx["graph_revision"],"idempotency_key":"fixture-recovery-key",
                "request_fingerprint":fingerprint,"action":"RETRY_IMPORT","parameters":params,"import_attempt_id":parent["attempt_id"],
                "assignment_id":None,"join_target":None,"produced_record_ids":[],"response":None,"normalized_error":None,
                "evidence":{},"status":"pending","created_at":"2026-10-03T10:00:00+00:00","completed_at":None})
        importer.store.mutate_runtime_state(self.project_id,sprint,pending,require_active=False)
        importer.store.begin_retry_import(self.project_id,sprint,"fixture-import-recovery",
            attempt_id_factory=lambda:"fixture-running-child",clock=lambda:datetime(2026,10,3,10,1,tzinfo=timezone.utc))
        package=self.base/"running-retry-package"
        export_legacy(importer.store.database_path,package,{},**APPROVAL)
        store=RuntimeStore(self.base/"v3",self.base/"v3-artifacts")
        store.import_package(package)
        self.assertTrue(reconcile_one(store,self.project_id,sprint,{}))
        self.assertFalse(reconcile_one(RuntimeStore(store.root,store.artifacts),self.project_id,sprint,{}))
        with store.connect() as c:
            state,archive,domain=load(c,self.project_id,sprint)
            self.assertEqual(state["legacy_status"],"active")
            self.assertEqual(domain["import_attempts"][-1]["attempt_id"],"fixture-running-child")
            self.assertEqual(domain["import_attempts"][-1]["status"],"succeeded")
            self.assertEqual(archive["import_attempts"][-1]["status"],"running")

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


class NativeImportRecoveryTests(unittest.TestCase):
    """Pinned native recovery uses real Git/SQLite independently of legacy
    workspace root setup, which is covered by LegacyRecoveryTests."""
    def test_retry_and_repair_atomicity_on_verified_bundles(self):
        self.exercise_retry()
    def test_old_package_without_pinned_plan_or_objects(self):
        self.exercise_retry(old=True)
    def test_old_resume_requires_explicit_frozen_heads(self):
        self.exercise_retry(old=True,resume=True)
    def test_old_exact_head_policy_does_not_infer_ancestry(self):
        self.exercise_retry(old=True,exact=True)
    def test_old_running_attempt_without_plan_fails_atomically_then_retries(self):
        self.exercise_retry(old=True,running=True)
    def test_staging_missing_legacy_plan_wakes_pending_recovery(self):
        self.exercise_retry(old=True,resume=True,pending=True)

    def exercise_retry(self,old=False,resume=False,exact=False,running=False,pending=False):
        import hashlib
        import tempfile
        from nginx_qa.managed_git_safety import git,git_env
        from nginx_qa.managed_runtime_v3 import canonical,digest,validate_state
        from nginx_qa.managed_v3_publication import install_bundle
        from nginx_qa.managed_v3_workflow import submit_coordinator
        from nginx_qa.managed_v3_repair import repair
        from nginx_qa.managed_continuity import ManagedContinuityError
        from nginx_qa.sprint_types import canonical_json_sha256
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);repo=root/"repo";repo.mkdir()
            git(repo,"init","--initial-branch=base","--template=")
            exact_head=None
            if exact:
                git(repo,"commit","--allow-empty","-m","historical assigned branch",env=dict(git_env(),GIT_AUTHOR_NAME="QA",GIT_AUTHOR_EMAIL="qa@example.invalid",GIT_COMMITTER_NAME="QA",GIT_COMMITTER_EMAIL="qa@example.invalid"))
                exact_head=git(repo,"rev-parse","HEAD").stdout.decode().strip()
                exact_bundle=root/"exact.bundle"
                git(repo,"bundle","create",str(exact_bundle),"HEAD")
                git(repo,"checkout","--orphan","source")
            service=b"print('managed')\n"
            (repo/"service.py").write_bytes(service)
            manifest=legacy.ManagedImportFixture.manifest_fixture(hashlib.sha256(service).hexdigest())
            if resume:
                manifest["git"]["existing_branch_policy"]="resume"
            if exact:
                manifest["git"].update(existing_branch_policy="require_exact_head",expected_branch_head=exact_head)
            raw=json.dumps(manifest).encode()
            (repo/"manifest.json").write_bytes(raw)
            git(repo,"add",".")
            git(repo,"commit","-m","fixture",env=dict(git_env(),GIT_AUTHOR_NAME="QA",GIT_AUTHOR_EMAIL="qa@example.invalid",
                GIT_COMMITTER_NAME="QA",GIT_COMMITTER_EMAIL="qa@example.invalid"))
            bundle=root/"source.bundle"
            git(repo,"bundle","create",str(bundle),"HEAD")
            store=RuntimeStore(root/"store",root/"artifacts")
            artifact,head=install_bundle(store,bundle)
            identity={"project_id":"project","repository_id":"main","commit":head,"manifest_path":"manifest.json",
                "manifest_sha256":hashlib.sha256(raw).hexdigest()}
            context={"context_id":"retry-context","graph_revision":1,"reason_code":"SPRINT_PREPARE_FAILED",
                     "failure_scope":"prepare","import_attempt_id":"parent"}
            archive={"schema_version":2,"sprint_type":"managed_workspace_v1","sprint_id":"sprint","identity":identity,
                "workspace_source_commit":head,"status":"failed","graph_revision":1,
                "graph_revisions":[{"revision":1,"definition":manifest,"definition_sha256":canonical_json_sha256(manifest)}],
                "workflow":None,"result_receipts":[],"review_assignments":[],"reviews":[],"assignments":[],"repairs":[],
                "port_leases":[],"coordinator_contexts":[context],
                "import_attempts":[{"attempt_id":"parent","idempotency_key":"initial","identity":identity,"status":"failed"}],
                "repository":{"canonical_remote":"example.invalid/acme/repository","mirror_storage_key":"mirror-"+"a"*64}}
            state=validate_state({"schema_version":3,"runtime_kind":"native-isolated-pool","project_id":"project",
                "sprint_id":"sprint","legacy_status":"failed","legacy_state_sha256":digest(archive),"archive_sha256":digest(archive),
                "checkpoint_count":0,"checkpoints_sha256":digest([]),"active_assignment_ids":[],"assignments":[],"workspaces":[],
                "integration_workspaces":[],"branch_leases":[],"native_attempts":[],"source_artifacts":[{"artifact":artifact,"head":head}],
                "import_recovery":[{"attempt_id":"parent","generation":0,"source_commit":head,
                                    "plans":[{"node_id":"build","initial_head_commit":head}]}]})
            if old:
                state.pop("import_recovery")
                state.pop("source_artifacts")
            if running:
                archive["import_attempts"][0]["status"]="running"
            if pending:
                from nginx_qa.sprint_types import recovery_request_fingerprint
                params={"failed_attempt_id":"parent","recovery_idempotency_key":"child-one"}
                archive["recovery_records"]=[{"recovery_id":"legacy-import-retry","context_id":"retry-context",
                    "coordinator_id":"coordinator","idempotency_key":"retry-one","status":"pending","graph_revision":1,
                    "action":"RETRY_IMPORT","parameters":params,"import_attempt_id":"parent",
                    "request_fingerprint":recovery_request_fingerprint("retry-context",1,"RETRY_IMPORT","parent",None,params,None)}]
            with store.connect() as c:
                c.execute("INSERT INTO packages VALUES(?)",("fixture",))
                c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)",("project","sprint",canonical(state),canonical(archive),"fixture"))
            if running:
                # A package from before plan pinning contains a durable
                # running attempt but no Git artifacts or due-index row.
                reopened=RuntimeStore(store.root,store.artifacts)
                self.assertTrue(reconcile_one(reopened,"project","sprint",{}))
                with reopened.connect() as c:
                    st,_,dom=load(c,"project","sprint")
                    self.assertEqual(st["assignments"],[])
                    self.assertEqual(dom["import_attempts"][0]["recovery_error_code"],"IMPORT_RECOVERY_SOURCE_REQUIRED")
                    context=dom["coordinator_contexts"][-1]
            request={"action":"RETRY_IMPORT","idempotency_key":"retry-one",
                     "parameters":{"failed_attempt_id":"parent","recovery_idempotency_key":"child-one"}}
            wrong={**request,"parameters":{**request["parameters"],"failed_attempt_id":"unknown"}}
            with self.assertRaises(ValueError):
                submit_coordinator(store,"project","sprint",context["context_id"],"coordinator",wrong,{})
            self.assertEqual(store.state("project","sprint")["state"],state)
            if old:
                from nginx_qa.managed_v3_scope import stage_source
                from nginx_qa.managed_v3_import_recovery import stage_plan
                if resume:
                    with self.assertRaisesRegex(ManagedContinuityError,"IMPORT_RECOVERY_PLAN_REQUIRED"):
                        if pending:
                            reconcile_one(store,"project","sprint",{})
                        else:
                            submit_coordinator(store,"project","sprint",context["context_id"],"coordinator",request,{})
                stage_source(store,"project","sprint",bundle)
                if exact:
                    stage_source(store,"project","sprint",exact_bundle)
                if resume:
                    with self.assertRaises(ValueError):
                        stage_plan(store,"project","sprint","parent",{"build":"0"*40})
                    self.assertFalse(stage_plan(store,"project","sprint","parent",{"build":head})["deduplicated"])
                    self.assertTrue(stage_plan(store,"project","sprint","parent",{"build":head})["deduplicated"])
            if pending:
                from nginx_qa.managed_v3_workflow import reconcile
                with store.connect() as c:
                    self.assertEqual(c.execute("SELECT next_at FROM v3_workflow_due").fetchone()[0],0)
                self.assertEqual(reconcile(store,{},root/"results"),1)
            result=submit_coordinator(store,"project","sprint",context["context_id"],"coordinator",request,{})
            self.assertEqual(result["status"],"RECOVERY_COMPLETED")
            self.assertTrue(submit_coordinator(store,"project","sprint",context["context_id"],"coordinator",request,{})["deduplicated"])
            # A crash/restart between the child receipt and activation is a
            # normal recovery state. Inject unavailable artifact during the
            # first activation and restore it before retrying the child.
            self.assertEqual(store.state("project","sprint")["state"]["legacy_status"],"failed")
            source=store.artifacts/(artifact+".bundle")
            unavailable=root/"unavailable.bundle"
            source.rename(unavailable)
            self.assertTrue(reconcile_one(RuntimeStore(store.root,store.artifacts),"project","sprint",{}))
            self.assertEqual(store.state("project","sprint")["state"]["assignments"],[])
            unavailable.rename(source)
            with store.connect() as c:
                _,_,failed_domain=load(c,"project","sprint")
                self.assertEqual(failed_domain["import_attempts"][-1]["status"],"failed")
                retry_context=failed_domain["coordinator_contexts"][-1]
            second={"action":"RETRY_IMPORT","idempotency_key":"retry-two",
                    "parameters":{"failed_attempt_id":result["produced_record_ids"][0],"recovery_idempotency_key":"child-two"}}
            self.assertEqual(submit_coordinator(store,"project","sprint",retry_context["context_id"],"coordinator",second,{})["status"],"RECOVERY_COMPLETED")
            self.assertTrue(reconcile_one(RuntimeStore(store.root,store.artifacts),"project","sprint",{}))
            request={"expected_revision":1,"repair_source_commit":head,"idempotency_key":"repair-one",
                     "patch":{"checksum_metadata":manifest["files"]}}
            self.assertEqual(repair(store,"sprint",request)["graph_revision"],2)
            self.assertTrue(repair(store,"sprint",request)["deduplicated"])
            with self.assertRaises(ManagedContinuityError):
                repair(store,"sprint",{**request,"idempotency_key":"stale"})
            with store.connect() as c:
                current,old,domain=load(c,"project","sprint")
                self.assertEqual(old,archive)
                self.assertEqual(current["legacy_status"],"active")
                self.assertEqual(domain["graph_revision"],2)
                self.assertEqual(len(current["branch_leases"]),1)
                self.assertEqual(len(domain["import_attempts"]),3)
                if exact:
                    self.assertEqual(current["assignments"][0]["initial_head_commit"],exact_head)
                    self.assertEqual(current["assignments"][0]["source_commit"],head)
