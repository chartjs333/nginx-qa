"""Portable appliance contract tests; Docker/PG/browser is a separate real CI job."""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from nginx_qa.temporal_twin import TwinError, canonical, digest
from nginx_qa.temporal_twin_game import Game
from nginx_qa.temporal_twin_native import marker, TASK, RESULT, PHYSIOLOGY_RESULT
from nginx_qa.managed_git_safety import git
from tools.local_temporal_twin import (LocalError, DecisionEngine, DEFAULT_MODEL, TWIN,
    prepare, game_store, token_in, task_repository, add_blob, commit_env, verify_candidate,
    check_calculation, init_game, PHONES, LocalRuntime)
from tools.local_twin_launcher import Launcher, LauncherError, compose_args


class LocalApplianceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()
        self.state=self.root/"state"
        self.secret=self.root/"pg"/"password"

    def test_bootstrap_idempotence_and_unique_secret_roles(self):
        prepare(self.state,self.secret)
        files=[self.state/"game"/name for name in ("authority-id","player.token","source.token","admin.token","policy.json")]
        files+=[self.state/"config"/name for name in ("dsn","authority-id","role-tokens.json","operator-token")]
        original={p:p.read_bytes() for p in files}
        prepare(self.state,self.secret)
        self.assertEqual(original,{p:p.read_bytes() for p in files})
        roles=json.loads((self.state/"config"/"role-tokens.json").read_text())
        self.assertEqual(set(roles),set(PHONES.values()))
        self.assertEqual(len(set(roles.values())),4)
        self.assertEqual(len({token_in(self.state/"game",p) for p in ("player","source","admin")}),3)
        self.secret.chmod(0o600)
        self.secret.write_text("b"*64)
        with self.assertRaisesRegex(LocalError,"LOCAL_DB_SECRET_MISMATCH"):prepare(self.state,self.secret)
        self.assertEqual(original,{p:p.read_bytes() for p in files})

    def test_import_preserves_existing_pending_and_original(self):
        source=self.root/"old";init_game(source)
        store=game_store(source); game=Game(store)
        initial=store.head(TWIN,"actual")["id"]
        row=game.propose_development(TWIN,"player",{"request_id":"pending","base":initial})
        original={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in source.iterdir() if p.is_file()}
        prepare(self.state,self.secret,source)
        copy=game_store(self.state/"game")
        self.assertEqual(copy.head(TWIN,"actual")["id"],initial)
        self.assertEqual(Game(copy).get(TWIN,row["id"])["status"],"pending")
        self.assertEqual(token_in(source,"player"),token_in(self.state/"game","player"))
        self.assertEqual(original,{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in source.iterdir() if p.is_file()})
        with self.assertRaisesRegex(LocalError,"LOCAL_ALREADY_INSTALLED"):prepare(self.state,self.secret,source)

    def test_import_rejects_foreign_submitted_sprint(self):
        source=self.root/"old";init_game(source);g=Game(game_store(source))
        row=g.propose_development(TWIN,"player",{"request_id":"pending","base":g.store.head(TWIN,"actual")["id"]})
        g.bind(TWIN,row["id"],{"project":"9002","sprint":"old","intake":"old","source_commit":"a"*40})
        with self.assertRaisesRegex(LocalError,"LOCAL_IMPORT_ACTIVE_NATIVE_SPRINT"):prepare(self.state,self.secret,source)
        self.assertFalse((self.state/"game").exists())
        self.assertEqual(g.get(TWIN,row["id"])["status"],"submitted")

    def test_template_pinned_dedicated_repo_and_result_validation(self):
        prepare(self.state,self.secret)
        repo,head=task_repository(self.state)
        self.assertEqual(task_repository(self.state),(repo,head))
        g=Game(game_store(self.state/"game"));r=g.propose_development(TWIN,"player",{"request_id":"one","base":g.store.head(TWIN,"actual")["id"]})
        task=marker(g.get(TWIN,r["id"]))
        report=check_calculation(task,task)
        git(repo,"read-tree",head);add_blob(repo,TASK,canonical(task))
        tree=git(repo,"write-tree").stdout.decode().strip()
        source=git(repo,"commit-tree",tree,"-p",head,"-m","task",env=commit_env()).stdout.decode().strip()
        add_blob(repo,RESULT,canonical(task));add_blob(repo,PHYSIOLOGY_RESULT,canonical(report))
        tree=git(repo,"write-tree").stdout.decode().strip()
        candidate=git(repo,"commit-tree",tree,"-p",source,"-m","result",env=commit_env()).stdout.decode().strip()
        self.assertEqual(verify_candidate(repo,candidate,source,task),(task,report))
        add_blob(repo,"unexpected.txt",b"unapproved change")
        tree=git(repo,"write-tree").stdout.decode().strip()
        bad=git(repo,"commit-tree",tree,"-p",candidate,"-m","extra",env=commit_env()).stdout.decode().strip()
        with self.assertRaisesRegex(LocalError,"LOCAL_UNEXPECTED_RESULT_FILES"):verify_candidate(repo,bad,source,task)
        git(repo,"update-ref","refs/heads/evolution-template",bad)
        with self.assertRaisesRegex(LocalError,"LOCAL_TEMPLATE_MOVED"):task_repository(self.state)

    def test_modes_cannot_silently_change_on_pending_scenario(self):
        runtime=object.__new__(LocalRuntime)
        runtime.audit=self.root
        runtime.engine=DecisionEngine("reference")
        runtime.bind_mode("a"*64);runtime.bind_mode("a"*64)
        runtime.engine=DecisionEngine("llm")
        with self.assertRaisesRegex(LocalError,"LOCAL_SCENARIO_MODE_CHANGED"):runtime.bind_mode("a"*64)
        runtime.bind_mode("b"*64)

    def test_local_llm_whitelist_bounded_response_no_fallback(self):
        class Opener:
            def __init__(self,reply):self.reply=reply;self.calls=[]
            def open(self,request,timeout):
                self.calls.append((request.full_url,json.loads(request.data),timeout))
                if isinstance(self.reply,Exception):raise self.reply
                return io.BytesIO(self.reply)
        valid={"done":True,"model":DEFAULT_MODEL,"message":{"content":'{"decision":"REJECT"}'}}
        mock=Opener(canonical(valid).encode())
        engine=DecisionEngine("llm",opener=mock)
        decision=engine.decide("review-a",{"graph":{}},{"validated":False})
        self.assertEqual(decision["decision"],"REJECT")
        self.assertEqual(decision["mode"],"llm")
        self.assertEqual(mock.calls[0][0],"http://llm:11434/api/chat")
        self.assertNotIn("token",canonical(mock.calls[0][1]))
        reference=DecisionEngine("reference",opener=mock)
        self.assertEqual(reference.decide("review-b",{}, {})["mode"],"reference")
        self.assertEqual(len(mock.calls),1)
        with self.assertRaises(TwinError):
            engine.decide("build",{"oversized":"x"*30000},{})
        self.assertEqual(len(mock.calls),1)
        mock.reply=OSError("private error")
        with self.assertRaisesRegex(LocalError,"LOCAL_LLM_UNAVAILABLE"):engine.decide("build",{}, {})
        mock.reply=canonical({**valid,"model":"unknown"}).encode()
        with self.assertRaisesRegex(LocalError,"LOCAL_LLM_MODEL_MISMATCH"):engine.decide("build",{}, {})
        mock.reply=canonical({**valid,"message":{"content":'{"decision":"APPROVE","command":"run"}'}}).encode()
        with self.assertRaisesRegex(LocalError,"LOCAL_LLM_INVALID_DECISION"):engine.decide("build",{}, {})

    def test_decision_evidence_replay_and_conflict(self):
        runtime=object.__new__(LocalRuntime);runtime.audit=self.root;runtime.engine=DecisionEngine("reference")
        self.assertEqual(runtime.choose("build","assignment",{},None,"a"*64),"APPROVE")
        self.assertEqual(runtime.choose("build","assignment",{},None,"a"*64),"APPROVE")
        with self.assertRaisesRegex(LocalError,"LOCAL_DECISION_CONFLICT"):runtime.choose("build","assignment",{},None,"b"*64)

    def test_launcher_starts_only_owned_services_and_no_volume_deletion(self):
        config={"mode":"reference","port":18085,"models":{r:DEFAULT_MODEL for r in ("BUILD","REVIEW_A","REVIEW_B")}}
        commands=[]
        def runner(args,**kwargs):
            commands.append(args)
            return subprocess.CompletedProcess(args,0,stdout="" if kwargs.get("text") else b"",stderr=b"")
        launcher=Launcher(self.root,self.root,config,runner=runner)
        launcher.setup(build=True)
        launcher.stop()
        self.assertTrue(all("down" not in cmd and "-v" not in cmd for cmd in commands))
        self.assertTrue(any("bootstrap" in cmd and "prepare" in cmd for cmd in commands))
        self.assertTrue(any("nginxqa-twin-local" in cmd and "stop" in cmd for cmd in commands))


if __name__=="__main__":
    unittest.main()
