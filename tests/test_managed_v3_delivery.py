"""Real Git and SQLite tests of v3 workflow, publication, backup and preflight."""
import json
from contextlib import closing
import copy
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from nginx_qa import managed_v3_workflow as workflow
from nginx_qa import managed_v3_backup as backup
from nginx_qa.managed_cutover_preflight import verify_quiescent
from nginx_qa.managed_git_safety import HistoryBlocked, scan_history
from nginx_qa.managed_runtime_v3 import RuntimeStore, export_legacy, digest
from nginx_qa.managed_v3_publication import publish_once, install_bundle
from tests import test_managed_import as legacy
from tests.test_managed_runtime_v3 import APPROVAL, POLICY
from tests.test_managed_v3_merge_gate import approve_fixture_merge


class ManagedWorkflowTests(legacy.ManagedImportFixture):
    push_manifest=legacy.TransactionalSprintImporterTests.push_manifest

    def migrate(self):
        importer=self.importer()
        sprint=importer.start(self.project_id,self.request).response["sprint_id"]
        initial=importer.store.runtime_state(self.project_id,sprint)
        package=self.base/"package"
        export_legacy(importer.store.database_path,package,{},**APPROVAL)
        store=RuntimeStore(self.base/"v3-store",self.base/"v3-artifacts")
        store.import_package(package)
        return store,sprint,initial

    def result_bundle(self,store,sprint,assignment,change="job output",filename="result.txt"):
        state=store.state(self.project_id,sprint)["state"]
        a=next(x for x in state["assignments"] if x["assignment_id"]==assignment)
        w=next(x for x in state["workspaces"] if x["workspace_id"]==a["workspace_id"])
        target=Path(tempfile.mkdtemp(dir=self.base))
        self.git("clone",str(store.artifacts/(w["artifact"]+".bundle")),str(target/"repo"))
        repo=target/"repo"
        self.git("checkout","-B",w["native_branch"],w["head"],cwd=repo)
        self.git("config","user.name","V3 worker",cwd=repo)
        self.git("config","user.email","worker@example.invalid",cwd=repo)
        (repo/filename).write_text(change)
        self.git("add",filename,cwd=repo)
        self.git("commit","-m","job result",cwd=repo)
        bundle=target/"result.bundle"
        self.git("bundle","create",str(bundle),"HEAD",cwd=repo)
        return bundle,self.git("rev-parse","HEAD",cwd=repo)

    def submit(self,store,sprint,aid,change="job output"):
        bundle,head=self.result_bundle(store,sprint,aid,change)
        result=workflow.submit_result(store,self.project_id,sprint,aid,"DONE",bundle=bundle)
        self.assertFalse(result["replay"])
        self.assertTrue(workflow.submit_result(store,self.project_id,sprint,aid,"DONE",bundle=bundle)["replay"])
        return head,workflow.status(store,self.project_id,sprint)["active_reviews"]

    def test_review_quorum_publication_and_backup_restore(self):
        store,sprint,initial=self.migrate()
        aid=initial["assignments"][0]["assignment_id"]
        head,reviews=self.submit(store,sprint,aid)
        self.assertEqual(len(reviews),2)
        with self.assertRaisesRegex(ValueError,"reviewer identity"):
            workflow.review(store,self.project_id,sprint,reviews[0]["assignment_id"],"wrong","APPROVE")
        first=reviews[0]
        workflow.review(store,self.project_id,sprint,first["assignment_id"],first["reviewer_id"],"APPROVE")
        self.assertTrue(workflow.review(store,self.project_id,sprint,first["assignment_id"],first["reviewer_id"],"APPROVE")["replay"])
        self.assertEqual(store.state(self.project_id,sprint)["state"]["legacy_status"],"active")
        second=reviews[1]
        workflow.review(store,self.project_id,sprint,second["assignment_id"],second["reviewer_id"],"APPROVE")
        self.assertTrue(workflow.reconcile_one(store,self.project_id,sprint,{}))
        self.assertEqual(store.state(self.project_id,sprint)["state"]["legacy_status"],"completed")
        configs={self.canonical_remote:{"url":str(self.remote),"allow_create":True}}
        self.assertEqual(publish_once(store,configs,allow_local=True),1)
        branch=initial["workspaces"][0]["assigned_branch"]
        self.assertEqual(self.git("rev-parse","refs/heads/"+branch,cwd=self.remote),head)
        self.assertEqual(publish_once(store,configs,allow_local=True),0)
        # Simulate remote accepted push / lost acknowledgement before retry.
        with store.connect() as c:
            c.execute("UPDATE v3_publications SET status='retry',next_at=0")
        self.assertEqual(publish_once(store,configs,allow_local=True),1)
        self.assertEqual(workflow.status(store,self.project_id,sprint)["publications"][0]["status"],"published")
        target=self.base/"snapshot"
        with backup.snapshot((store.root,store.artifacts),target):
            with closing(sqlite3.connect(store.path,timeout=.01)) as c:
                with self.assertRaises(sqlite3.OperationalError):
                    c.execute("UPDATE sprints SET state_json='{}'")
        new=(self.base/"restored",self.base/"restored-artifacts")
        backup.restore_snapshot(target,new)
        restored=RuntimeStore(*new)
        self.assertEqual(store.state(self.project_id,sprint),restored.state(self.project_id,sprint))
        self.assertEqual(workflow.status(store,self.project_id,sprint),workflow.status(restored,self.project_id,sprint))
        with self.assertRaisesRegex(ValueError,"empty"):
            backup.restore_snapshot(target,new)

    def test_rework_releases_lease_and_creates_native_attempt(self):
        store,sprint,initial=self.migrate()
        aid=initial["assignments"][0]["assignment_id"]
        head,reviews=self.submit(store,sprint,aid)
        r=reviews[0]
        with self.assertRaises(ValueError):
            workflow.review(store,self.project_id,sprint,r["assignment_id"],r["reviewer_id"],"REJECT")
        workflow.review(store,self.project_id,sprint,r["assignment_id"],r["reviewer_id"],"REJECT","fix tests",
                        policies={"build":POLICY})
        state=store.state(self.project_id,sprint)
        self.assertEqual(len(state["state"]["active_assignment_ids"]),1)
        new=state["state"]["active_assignment_ids"][0]
        self.assertNotEqual(new,aid)
        self.assertEqual(state["state"]["branch_leases"][0]["status"],"released")
        self.assertEqual(state["state"]["branch_leases"][1]["status"],"active")
        self.assertEqual(state["state"]["native_attempts"][0]["git_head"],head)
        self.assertEqual(state["execution"][0]["phase"],"ready")
        with self.assertRaisesRegex(ValueError,"terminal"):
            with backup.snapshot((store.root,store.artifacts),self.base/"snapshot"):
                pass

    def test_native_result_bound_to_terminal_slot_and_backup_blocks_unarchived(self):
        store,sprint,initial=self.migrate()
        aid=initial["assignments"][0]["assignment_id"]
        generation=store.enqueue(self.project_id,sprint,aid,POLICY)["generation"]
        bundle,head=self.result_bundle(store,sprint,aid)
        root=self.base/"native-results"
        for slot in ("slot-a","slot-b"):
            (root/slot).mkdir(parents=True)
        import shutil
        shutil.copyfile(bundle,root/"slot-a"/(generation+".bundle"))
        with store.connect() as c:
            c.execute("UPDATE attempts SET phase='completed',snapshot_json=? WHERE generation=?",
                      (json.dumps({"generation":generation,"slot":"slot-b"}),generation))
        with self.assertRaisesRegex(ValueError,"unarchived|not been archived"):
            with backup.snapshot((store.root,store.artifacts),self.base/"snapshot"):
                pass
        with self.assertRaises(ValueError):
            workflow.submit_result(store,self.project_id,sprint,aid,"DONE",result_root=root)
        with self.assertRaisesRegex(ValueError,"supervisor gate"):
            workflow.submit_result(store,self.project_id,sprint,aid,"DONE",bundle=bundle,result_root=root)
        shutil.copyfile(bundle,root/"slot-b"/(generation+".bundle"))
        workflow.submit_result(store,self.project_id,sprint,aid,"DONE",result_root=root)
        self.assertEqual(len(workflow.status(store,self.project_id,sprint)["active_reviews"]),2)

    def test_publication_network_failure_is_durable_and_retried(self):
        store,sprint,initial=self.migrate()
        self.submit(store,sprint,initial["assignments"][0]["assignment_id"])
        missing=self.base/"not-yet-available.git"
        configurations={self.canonical_remote:{"url":str(missing),"allow_create":True}}
        publish_once(store,configurations,allow_local=True)
        status=workflow.status(store,self.project_id,sprint)["publications"][0]
        self.assertEqual(status["status"],"retry")
        self.assertEqual(status["attempts"],1)
        self.git("clone","--bare",str(self.source),str(missing))
        with store.connect() as c:
            c.execute("UPDATE v3_publications SET next_at=0")
        publish_once(store,configurations,allow_local=True)
        self.assertEqual(workflow.status(store,self.project_id,sprint)["publications"][0]["status"],"published")

    def test_publication_conflict_never_overwrites_remote(self):
        store,sprint,initial=self.migrate()
        aid=initial["assignments"][0]["assignment_id"]
        self.submit(store,sprint,aid)
        branch=initial["workspaces"][0]["assigned_branch"]
        (self.source/"other.txt").write_text("independent change")
        self.git("add","other.txt",cwd=self.source)
        self.git("commit","-m","independent",cwd=self.source)
        other=self.git("rev-parse","HEAD",cwd=self.source)
        self.git("push",str(self.remote),"HEAD:refs/heads/"+branch,cwd=self.source)
        publish_once(store,{self.canonical_remote:{"url":str(self.remote),"allow_create":True}},allow_local=True)
        self.assertEqual(workflow.status(store,self.project_id,sprint)["publications"][0]["status"],"conflict")
        self.assertEqual(self.git("rev-parse","refs/heads/"+branch,cwd=self.remote),other)

    def parallel_graph(self):
        graph=copy.deepcopy(self.manifest)
        graph["execution"].pop("start_node")
        graph["execution"].update(mode="parallel",start_nodes=["build","other"])
        build=graph["nodes"][0]
        build["transitions"]={"DONE":"join"}
        other=copy.deepcopy(build)
        other.update(id="other",agent={"id":"other-agent","name":"Other","phone":"2865"},
                     tasks=[{"task_id":"OTHER","queue":"worker-all","message":"Other"}])
        other["workspace"]["git"]={"assigned_branch":"agent/other","existing_branch_policy":"create"}
        join=copy.deepcopy(build)
        join.update(id="join",agent={"id":"join-agent","name":"Join","phone":"2866"},
                    tasks=[{"task_id":"JOIN","queue":"worker-all","message":"Join"}],
                    transitions={"DONE":"completed"},activation_policy="all_parents",
                    join_parent_order=["build","other"],
                    workspace={"access":"write","join_strategy":"merge_no_ff",
                               "git":{"assigned_branch":"agent/join","existing_branch_policy":"create"}})
        graph["nodes"].extend([other,join])
        self.push_manifest(graph,"parallel graph")

    def test_parallel_join_waits_for_both_and_generates_merge_commit(self):
        self.parallel_graph()
        store,sprint,initial=self.migrate()
        self.assertEqual(len(initial["assignments"]),2)
        commits=[]
        for index,a in enumerate(initial["assignments"]):
            bundle,head=self.result_bundle(store,sprint,a["assignment_id"],filename=a["node_id"]+".txt")
            commits.append(head)
            workflow.submit_result(store,self.project_id,sprint,a["assignment_id"],"DONE",bundle=bundle)
            for r in workflow.status(store,self.project_id,sprint)["active_reviews"]:
                workflow.review(store,self.project_id,sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
            self.assertEqual(workflow.reconcile_one(store,self.project_id,sprint,{}),bool(index))
        approve_fixture_merge(store,self.project_id,sprint,self.base)
        state=store.state(self.project_id,sprint)["state"]
        self.assertEqual(len(state["integration_workspaces"]),1)
        a=next(a for a in state["assignments"] if a["node_id"]=="join" and a["status"]=="active")
        w=next(w for w in state["workspaces"] if w["assignment_id"]==a["assignment_id"])
        from nginx_qa.managed_v3_publication import bundle_repo
        with bundle_repo(store.artifacts/(w["artifact"]+".bundle")) as (repo,head):
            self.assertEqual(set(self.git("rev-list","--parents","-n","1",head,cwd=repo).split()[1:]),set(commits))
        self.assertFalse(workflow.reconcile_one(store,self.project_id,sprint,{}))

    def test_merge_conflict_preserves_tokens_and_requires_all_parents_for_resolution(self):
        self.parallel_graph()
        store,sprint,initial=self.migrate()
        bundles=[]
        for a in initial["assignments"]:
            bundle,head=self.result_bundle(store,sprint,a["assignment_id"],change=a["node_id"])
            bundles.append((bundle,head))
            workflow.submit_result(store,self.project_id,sprint,a["assignment_id"],"DONE",bundle=bundle)
            for r in workflow.status(store,self.project_id,sprint)["active_reviews"]:
                workflow.review(store,self.project_id,sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
        self.assertTrue(workflow.reconcile_one(store,self.project_id,sprint,{}))
        status=workflow.status(store,self.project_id,sprint)
        self.assertEqual(status["merge_gates"][0]["phase"],"awaiting_resolution")
        self.assertEqual(sum(t["status"]=="available" for t in status["tokens"]),2)
        with self.assertRaises(ValueError):
            workflow.resolve_integration(store,self.project_id,sprint,"join",bundles[0][0])
        repo=self.base/"resolution"
        self.git("clone",str(bundles[0][0]),str(repo))
        self.git("checkout","-B","resolve",bundles[0][1],cwd=repo)
        self.git("config","user.name","Test resolver",cwd=repo)
        self.git("config","user.email","resolver@example.invalid",cwd=repo)
        self.git("fetch",str(bundles[1][0]),"HEAD:refs/heads/other",cwd=repo)
        failed=subprocess.run(["git","merge","--no-ff","other"],cwd=repo,capture_output=True)
        self.assertNotEqual(failed.returncode,0)
        (repo/"result.txt").write_text("resolved")
        self.git("add","result.txt",cwd=repo)
        self.git("commit","-m","resolve",cwd=repo)
        bundle=self.base/"resolved.bundle"
        self.git("bundle","create",str(bundle),"HEAD",cwd=repo)
        outcome=workflow.resolve_integration(store,self.project_id,sprint,"join",bundle)
        self.assertEqual(outcome["integration_head"],self.git("rev-parse","HEAD",cwd=repo))
        status=workflow.status(store,self.project_id,sprint)
        self.assertFalse(status["blockers"])
        self.assertEqual(sum(t["status"]=="available" for t in status["tokens"]),2)
        approve_fixture_merge(store,self.project_id,sprint,self.base)
        status=workflow.status(store,self.project_id,sprint)
        self.assertEqual(sum(t["status"]=="consumed" for t in status["tokens"]),2)

    def test_legacy_join_receipt_recovers_exact_commit_from_mirror(self):
        store,sprint,initial=self.migrate()
        from nginx_qa.managed_runtime_v3 import _legacy_result_artifacts
        from nginx_qa.sprint_types import managed_result_key
        from nginx_qa.managed_v3_publication import bundle_repo
        state=store.state(self.project_id,sprint)["state"]
        a=state["assignments"][0]
        head=a["initial_head_commit"]
        key=managed_result_key(a["assignment_id"],"DONE",head)
        initial["result_receipts"]=[{"assignment_id":a["assignment_id"],"result_key":key,"result_commit":head}]
        initial["workflow"]["transition_tokens"]=[{"status":"available","result_key":key}]
        state["workspaces"][0]["artifact"]=None
        artifacts=self.base/"old-results"
        artifacts.mkdir()
        records=_legacy_result_artifacts(initial,state,artifacts)
        self.assertEqual(records[0]["head"],head)
        with bundle_repo(artifacts/(records[0]["artifact"]+".bundle")) as (_,actual):
            self.assertEqual(actual,head)

    def test_rework_cap_blocks_without_new_attempt(self):
        graph=copy.deepcopy(self.manifest)
        graph["execution"]["max_rework_cycles"]=0
        self.push_manifest(graph,"zero rework")
        store,sprint,initial=self.migrate()
        _,reviews=self.submit(store,sprint,initial["assignments"][0]["assignment_id"])
        r=reviews[0]
        workflow.review(store,self.project_id,sprint,r["assignment_id"],r["reviewer_id"],"REJECT","test cap")
        self.assertTrue(workflow.reconcile_one(store,self.project_id,sprint,{}))
        self.assertEqual(store.state(self.project_id,sprint)["state"]["legacy_status"],"blocked")

    def test_secret_on_other_mirror_ref_blocks_export(self):
        self.git("checkout","-b","unrelated",cwd=self.source)
        (self.source/"fixture-secret.txt").write_text("ghp_"+"B"*36)
        self.git("add","fixture-secret.txt",cwd=self.source)
        self.git("commit","-m","synthetic credential",cwd=self.source)
        self.git("push",str(self.remote),"unrelated",cwd=self.source)
        self.git("checkout","main",cwd=self.source)
        importer=self.importer()
        importer.start(self.project_id,self.request)
        report=self.base/"scan.json"
        with self.assertRaises(HistoryBlocked):
            export_legacy(importer.store.database_path,self.base/"package",{},scan_report=report,**APPROVAL)
        data=json.loads(report.read_text())
        self.assertTrue(all(r["clean"] for r in data["bundles"]))
        self.assertTrue(any(not r["clean"] for r in data["mirrors"]))

    def test_deleted_secret_blocks_cutover_without_fencing(self):
        importer=self.importer()
        sprint=importer.start(self.project_id,self.request).response["sprint_id"]
        worktree=Path(importer.store.runtime_state(self.project_id,sprint)["workspaces"][0]["expected_root"])
        self.git("config","user.name","Test",cwd=worktree)
        self.git("config","user.email","test@example.invalid",cwd=worktree)
        # Synthetic token shape, not a live credential.
        token="ghp_"+"A"*36
        (worktree/"temporary.txt").write_text(token)
        self.git("add","temporary.txt",cwd=worktree)
        self.git("commit","-m","add fixture",cwd=worktree)
        self.git("rm","temporary.txt",cwd=worktree)
        self.git("commit","-m","remove fixture",cwd=worktree)
        report=self.base/"scan.json"
        with self.assertRaises(HistoryBlocked):
            export_legacy(importer.store.database_path,self.base/"package",{},scan_report=report,**APPROVAL)
        self.assertNotIn(token,report.read_text())
        self.assertIn("github-token",report.read_text())
        with closing(sqlite3.connect(importer.store.database_path)) as c:
            self.assertFalse(c.execute("SELECT 1 FROM sqlite_master WHERE name='managed_v3_cutover'").fetchone())


class PreflightTests(unittest.TestCase):
    def test_clean_crlf_with_global_normalization_without_ignoring_dirty_files(self):
        from nginx_qa.managed_runtime_v3 import _clean_worktree
        from nginx_qa.managed_git_safety import git,git_env
        import os
        with tempfile.TemporaryDirectory() as name:
            home=Path(name)/"home"
            home.mkdir()
            (home/".gitconfig").write_text("[core]\n\tautocrlf = true\n")
            repo=Path(name)/"repo"
            repo.mkdir()
            git(repo,"init","--initial-branch=main")
            (repo/"file.txt").write_bytes(b"line\n")
            (repo/".gitignore").write_bytes(b"ignored.txt\n")
            git(repo,"add","file.txt",".gitignore")
            git(repo,"-c","user.name=Test","-c","user.email=test@example.invalid","commit","-m","base")
            (repo/"file.txt").write_bytes(b"line\r\n")
            with patch.dict(os.environ,{"HOME":str(home),"USERPROFILE":str(home),"XDG_CONFIG_HOME":str(home)}):
                self.assertTrue(_clean_worktree(repo))
                (repo/"untracked.txt").write_bytes(b"private")
                self.assertFalse(_clean_worktree(repo))
                (repo/"untracked.txt").unlink()
                (repo/"ignored.txt").write_bytes(b"private")
                self.assertFalse(_clean_worktree(repo))
                (repo/"ignored.txt").unlink()
                (repo/"file.txt").write_bytes(b"changed\r\n")
                self.assertFalse(_clean_worktree(repo))

    def test_live_old_pid_and_source_path_block(self):
        with patch("nginx_qa.managed_cutover_preflight._processes",return_value=[(567891,1,"worker","")]):
            with self.assertRaisesRegex(ValueError,"recorded-pid"):
                verify_quiescent("db.sqlite3",[{"processes":[{"pid":567891}]}])
        database=Path(tempfile.gettempdir())/"source"/"db.sqlite3"
        with patch("nginx_qa.managed_cutover_preflight._processes",return_value=[(567891,1,"legacy "+str(database),"")]):
            with self.assertRaisesRegex(ValueError,"source-path"):
                verify_quiescent(database,[])
