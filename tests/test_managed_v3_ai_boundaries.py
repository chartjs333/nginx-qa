"""Real Git conflict boundary and broker/controller escalation contracts."""
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from nginx_qa import managed_v3_ai as ai
from nginx_qa.managed_git_safety import git, git_env
from nginx_qa.managed_runtime_v3 import RuntimeStore, file_digest
from nginx_qa.managed_v3_integration import conflict_seed
from nginx_qa.managed_v3_publication import bundle_repo, install_bundle
from tests import test_managed_v3_merge_gate as fixture


class AIBoundaryTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.store=RuntimeStore(self.root/"store",self.root/"artifacts")
        self.repo=self.root/"repo";self.repo.mkdir()
        git(self.repo,"init","--initial-branch=base","--template=")
        self.env=dict(git_env(),GIT_AUTHOR_NAME="QA",GIT_AUTHOR_EMAIL="qa@example.invalid",
            GIT_COMMITTER_NAME="QA",GIT_COMMITTER_EMAIL="qa@example.invalid")

    def make(self,kind):
        file=self.repo/"file.txt"
        file.write_bytes(b"base line\n"+b"common line\n"*80 if kind=="rename" else b"base\n")
        git(self.repo,"add",".");git(self.repo,"commit","-m","base",env=self.env)
        base=git(self.repo,"rev-parse","HEAD").stdout.decode().strip()
        parents=[]
        for side in ("left","right"):
            git(self.repo,"checkout","-B",side,base)
            if kind=="delete" and side=="left":
                file.unlink()
            elif kind=="rename" and side=="left":
                file.rename(self.repo/"renamed.txt")
            elif kind=="rename":
                # Rename/delete is a real structural conflict.
                file.unlink()
            elif kind=="binary":
                file.write_bytes(b"\x00"+side.encode())
            elif kind=="limit":
                file.write_bytes((side.encode()+b" line\n")*15000)
            else:
                file.write_text(side+"\n")
            git(self.repo,"add","-A");git(self.repo,"commit","-m",side,env=self.env)
            bundle=self.root/(side+".bundle")
            git(self.repo,"bundle","create",str(bundle),"HEAD")
            parents.append(install_bundle(self.store,bundle))
        artifact,head=conflict_seed(self.store,parents)
        req={"head":head,"parents":[h for _,h in parents],"artifact":artifact,
             "conflict":True,"reason":"CONFLICT","feedback":"","round":0}
        return req

    def test_actual_binary_delete_rename_and_oversize_conflicts(self):
        for kind,code in (("binary","AI_BINARY_CONFLICT"),("delete","AI_STRUCTURAL_CONFLICT"),
                          ("rename","AI_STRUCTURAL_CONFLICT"),("limit","AI_CONTEXT_LIMIT")):
            with self.subTest(kind=kind):
                # independent repository per case
                if kind!="binary":
                    self.doCleanups();self.setUp()
                req=self.make(kind)
                path=self.store.artifacts/(req["artifact"]+".bundle")
                before=file_digest(path)
                with bundle_repo(path,head=req["head"]) as (repo,_):
                    with self.assertRaises(ai.ContextBlocked) as caught:
                        ai.context(repo,req)
                    self.assertEqual(caught.exception.code,code)
                self.assertEqual(file_digest(path),before)

    def test_broker_never_calls_model_for_unsupported_context(self):
        import time
        from nginx_qa.managed_runtime_v3 import digest
        req=self.make("binary")
        req.update(gate="synthetic",model="fixture-model",deadline=int(time.time())+90)
        req["id"]=digest(req)
        outbox=self.root/"outbox";outbox.mkdir()
        config={"ai":{"repositories":["example.invalid/repo"],"model":"fixture-model",
            "max_repair_cycles":3,"timeout_seconds":90}}
        with patch.object(ai,"pending",return_value=[("example.invalid/repo",req)]),patch.object(ai,"model_call") as model:
            ai.broker_once(self.store.path,self.store.artifacts,outbox,config,"http://127.0.0.1:1/v1/responses",None,test=True)
            model.assert_not_called()
        self.assertEqual(ai.read_response(req,outbox)["error"],"AI_BINARY_CONFLICT")

    def test_real_qualification_script_contract_with_injected_model(self):
        from tools.qualify_managed_ai_real import qualify
        def fake(req,data,*args):
            content=("# Qualification: both parent settings retained.\n" if req["round"] else "")+'CONFIG = {"timeout": 30, "retries": 3}\n'
            return {"request":req["id"],"model":req["model"],"proposal":{"edits":[{"path":"settings.py","content":content}]}}
        with patch.object(ai,"model_call",side_effect=fake) as model:
            result=qualify("fixture-model","synthetic-key")
        self.assertEqual(result["status"],"passed")
        self.assertEqual(model.call_count,2)

    def test_controller_blocks_without_retry_or_token_consumption(self):
        f=fixture.MergeGateTests();f.setUp();self.addCleanup(f.doCleanups);f.seed(True)
        outbox=f.root/"outbox";outbox.mkdir()
        config={**fixture.CONFIG,"ai":{"repositories":["example.invalid/org/repo"],
                   "model":"fixture-model","max_repair_cycles":5,"timeout_seconds":90}}
        with patch.dict(os.environ,{"NGINX_QA_MANAGED_AI_OUTBOX":str(outbox)}):
            f.step(config);f.step(config)
            original=f.gate();req=original["ai_request"]
            ai.atomic_json(outbox/(req["id"]+".json"),{"request":req["id"],"error":"AI_CONTEXT_LIMIT"})
            self.assertTrue(f.step(config))
            blocked=f.gate()
            self.assertEqual(blocked["phase"],"blocked")
            self.assertEqual(blocked["error"],"AI_CONTEXT_LIMIT")
            self.assertEqual(blocked["escalation"],"OPERATOR_RESOLUTION_REQUIRED")
            self.assertEqual(blocked["head"],original["head"])
            self.assertEqual(blocked["artifact"],original["artifact"])
            self.assertEqual(blocked.get("repair_cycle",0),0)
            self.assertTrue(all(t["status"]=="available" for t in f.status()["tokens"]))
            self.assertFalse(f.step(config))
