"""Portable appliance contract tests; Docker/PG/browser is a separate real CI job."""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import tarfile
import unittest
from unittest.mock import patch

from nginx_qa.temporal_twin import TwinError, canonical, digest
from nginx_qa.temporal_twin_game import Game
from nginx_qa.temporal_twin_native import marker, TASK, RESULT, PHYSIOLOGY_RESULT
from nginx_qa.managed_git_safety import git
from tools.local_temporal_twin import (LocalError, DecisionEngine, DEFAULT_MODEL, TWIN,
    prepare, game_store, token_in, task_repository, add_blob, commit_env, verify_candidate,
    check_calculation, init_game, PHONES, LocalRuntime, MODEL_REVIEW_CONTRACT, model_review_view)
from tools.local_twin_launcher import Launcher, LauncherError, compose_args, DEFAULT, ROLES, main as launcher_main, save_configuration
from tools.qualify_local_twin_appliance import safe_receipt_summary, main as qualification_main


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
        valid={"done":True,"model":DEFAULT_MODEL,"message":{"content":'{"decision":"REJECT","reason":"INSUFFICIENT_EVIDENCE"}'}}
        mock=Opener(canonical(valid).encode())
        engine=DecisionEngine("llm",opener=mock)
        decision=engine.decide("review-a",{"graph":{}},{"validated":False})
        self.assertEqual(decision["decision"],"REJECT")
        self.assertEqual(decision["mode"],"llm")
        self.assertEqual(decision["reason"],"INSUFFICIENT_EVIDENCE")
        self.assertEqual(decision["contract"],MODEL_REVIEW_CONTRACT)
        self.assertEqual(decision["response_sha256"],hashlib.sha256(mock.reply).hexdigest())
        self.assertEqual(mock.calls[0][0],"http://llm:11434/api/chat")
        from nginx_qa.temporal_twin_llm_limits import REVIEW_CALL_SECONDS
        self.assertEqual(mock.calls[0][2],REVIEW_CALL_SECONDS)
        self.assertEqual(mock.calls[0][1]["options"]["num_ctx"],8192)
        self.assertNotIn("token",canonical(mock.calls[0][1]))
        reference=DecisionEngine("reference",opener=mock)
        self.assertEqual(reference.decide("review-b",{}, {})["mode"],"reference")
        self.assertEqual(len(mock.calls),1)
        with self.assertRaises(TwinError):
            engine.decide("build",{"oversized":"Ж"*15000},{})
        self.assertEqual(len(mock.calls),1)
        mock.reply=OSError("private error")
        with self.assertRaisesRegex(LocalError,"LOCAL_LLM_UNAVAILABLE"):engine.decide("build",{}, {})
        self.assertEqual(engine.last_transport_failure["kind"],"NETWORK")
        self.assertNotIn("private error",repr(engine.last_transport_failure))
        self.assertIsNone(engine.active_review)
        mock.reply=canonical({**valid,"model":"unknown"}).encode()
        with self.assertRaisesRegex(LocalError,"LOCAL_LLM_MODEL_MISMATCH"):engine.decide("build",{}, {})
        mock.reply=canonical({**valid,"message":{"content":'{"decision":"APPROVE","command":"run"}'}}).encode()
        with self.assertRaisesRegex(LocalError,"LOCAL_LLM_INVALID_DECISION"):engine.decide("build",{}, {})

    def test_model_author_creates_only_bounded_idempotent_native_proposal(self):
        from tools.local_temporal_twin import author_correction
        source=self.root/"source";init_game(source)
        runtime=object.__new__(LocalRuntime);runtime.game=Game(game_store(source))
        runtime.audit=self.root;runtime.consent=lambda twin,actor:True
        snap=runtime.game.store.head(TWIN,"actual")
        node=next(iter(snap["graph"]["nodes"]))
        class Opener:
            calls=0
            reply='{"choice":0}'
            def open(self,request,timeout):
                self.calls+=1
                return io.BytesIO(canonical({"done":True,"model":DEFAULT_MODEL,
                    "message":{"content":self.reply}}).encode())
        opener=Opener();runtime.engine=DecisionEngine("llm",opener=opener)
        body={"request_id":"author-test","base":snap["id"],"node":node}
        result=author_correction(runtime,"player",body)
        self.assertEqual(result,author_correction(runtime,"player",body))
        self.assertEqual(opener.calls,1)
        self.assertEqual(result["status"],"pending")
        self.assertEqual(len(result["patch"]),1)
        key,value=next(iter(result["patch"].items()))
        self.assertIn(key,("level","gain"))
        self.assertLessEqual(abs(value-snap["graph"]["nodes"][node]["params"][key]),.10000001)
        self.assertEqual(runtime.game.store.head(TWIN,"actual"),snap)
        self.assertEqual(result["receipt"]["contract"],"synthetic-author-v1")
        opener.reply='{"choice":999}'
        with self.assertRaises(LocalError):
            author_correction(runtime,"player",{**body,"request_id":"bad"})
        runtime.consent=lambda twin,actor:False
        with self.assertRaisesRegex(LocalError,"LOCAL_AUTHOR_CONSENT_REQUIRED"):
            author_correction(runtime,"player",body)
        runtime.engine=DecisionEngine("reference")
        with self.assertRaisesRegex(LocalError,"LOCAL_AUTHOR_REQUIRES_LLM"):
            author_correction(runtime,"player",body)

    def test_llm_contract_matches_real_first_transition(self):
        source=self.root/"old";init_game(source);g=Game(game_store(source))
        row=g.propose_development(TWIN,"player",{"request_id":"one","base":g.store.head(TWIN,"actual")["id"]})
        task=marker(g.get(TWIN,row["id"]));report=check_calculation(task,task)
        self.assertEqual(report["scope"],"coupled-development-lab")
        self.assertFalse(report["validated"])
        self.assertTrue(all(n["quantities"] for n in report["nodes"].values()))
        class Opener:
            def __init__(self):self.requests=[]
            def open(self,request,timeout):
                self.requests.append(request.data)
                return io.BytesIO(canonical({"done":True,"model":DEFAULT_MODEL,
                    "message":{"content":'{"decision":"APPROVE","reason":"CONSISTENT"}'}}).encode())
        opener=Opener();engine=DecisionEngine("llm",opener=opener)
        receipts=[engine.decide(role,task,report) for role in ("build","review-a","review-b")]
        self.assertEqual(len({r["request_sha256"] for r in receipts}),3)
        for raw,receipt in zip(opener.requests,receipts):
            payload=json.loads(raw);system=payload["messages"][0]["content"]
            user=json.loads(payload["messages"][1]["content"])
            self.assertIn("validated=false",system)
            self.assertIn("empty quantities",system)
            self.assertIn("do not approve automatically",system.lower())
            self.assertNotIn("scenario",user["task"])
            self.assertNotIn("request_sha256",user["task"])
            comparison=user["comparison"]
            self.assertEqual(comparison["nodes_id_and_module"]["expected"],comparison["nodes_id_and_module"]["reported"])
            self.assertEqual(comparison["directed_link_endpoints"]["expected"],comparison["directed_link_endpoints"]["reported"])
            self.assertTrue(comparison["nodes_id_and_module"]["equal"])
            self.assertTrue(comparison["directed_link_endpoints"]["equal"])
            rows=user["reference_report"]["node_details"]
            self.assertEqual(user["reference_report"]["quantity_row_fields"],["name","value","unit","formula"])
            decoded=[{**n,"quantities":{k:{"value":v,"unit":u,"formula":f} for k,v,u,f in n["quantities"]}} for n in rows]
            self.assertEqual(decoded,[{"id":i,**n} for i,n in sorted(report["nodes"].items())])
            self.assertIn("Генетическая".encode(),raw)
            self.assertEqual(receipt["request_sha256"],hashlib.sha256(raw).hexdigest())
        invalid={"done":True,"model":DEFAULT_MODEL,
                 "message":{"content":'{"decision":"APPROVE","reason":"GRAPH_MISMATCH"}'}}
        with patch.object(opener,"open",return_value=io.BytesIO(canonical(invalid).encode())):
            with self.assertRaisesRegex(LocalError,"LOCAL_LLM_INVALID_DECISION"):
                engine.decide("build",task,report)

    def test_model_projection_does_not_mask_real_disagreement(self):
        source=self.root/"old";init_game(source);g=Game(game_store(source))
        row=g.propose_development(TWIN,"player",{"request_id":"one","base":g.store.head(TWIN,"actual")["id"]})
        task=marker(g.get(TWIN,row["id"]));report=check_calculation(task,task)
        original=canonical(report)
        view=model_review_view(task,report)
        for name in ("stage","profile","model","nodes_id_and_module","directed_link_endpoints"):
            self.assertTrue(view["comparison"][name]["equal"])
        self.assertEqual(canonical(report),original)
        changed=json.loads(original)
        changed["nodes"].pop("cellular")
        changed["links"]=[]
        changed["stage"]="adult"
        bad=model_review_view(task,changed)["comparison"]
        for name in ("stage","nodes_id_and_module","directed_link_endpoints"):
            self.assertFalse(bad[name]["equal"])

    def test_all_life_stage_prompts_fit_wire_budget(self):
        from nginx_qa.temporal_twin_development import STAGES, topology, COURSE
        from nginx_qa.temporal_twin_organs import organ_graph
        from nginx_qa.temporal_twin_physiology import evaluate, challenge, PROFILES, CURRENT_VERSION
        from tools.local_temporal_twin import MAX_MODEL_REQUEST
        for index,(stage,*_) in enumerate(STAGES):
            nodes,links=topology(index)
            graph={"nodes":[{"id":i,"kind":"organ-model","module":i,"params":{"gain":.6,"level":.5}} for i in sorted(nodes)],
                   "edges":[{"from":a,"to":b,"relation":"signal"} for a,b in sorted(links)]}
            for profile in PROFILES if stage=="adult" else (None,):
                report=evaluate(organ_graph(graph,"2000-01-01T00:00:00.000000Z"),stage,profile,version=CURRENT_VERSION)
                task={"graph":graph,"development":{"course":COURSE,"stage":stage,"transition":"advance"},
                      "physiology_challenge":challenge(report)}
                for role in ("build","review-a","review-b"):
                    with self.subTest(stage=stage,profile=profile,role=role):
                        engine=DecisionEngine("llm")
                        with patch.object(engine.opener,"open",return_value=io.BytesIO(canonical({
                            "done":True,"model":DEFAULT_MODEL,"message":{"content":
                            '{"decision":"APPROVE","reason":"CONSISTENT"}'}}).encode())) as call:
                            engine.decide(role,task,report)
                        wire=call.call_args.args[0].data
                        self.assertLessEqual(len(wire),MAX_MODEL_REQUEST)
                        from nginx_qa.temporal_twin_llm_limits import REVIEW_CONTEXT_RESERVE
                        self.assertGreaterEqual(json.loads(wire)["options"]["num_ctx"],len(wire)+REVIEW_CONTEXT_RESERVE)

    def test_model_refusal_receipt_is_not_retried_or_overridden(self):
        runtime=object.__new__(LocalRuntime);runtime.audit=self.root;runtime.engine=DecisionEngine("llm")
        result={"mode":"llm","model":DEFAULT_MODEL,"decision":"REJECT","reason":"INSUFFICIENT_EVIDENCE",
                "contract":MODEL_REVIEW_CONTRACT,"request_sha256":"a"*64,"response_sha256":"b"*64}
        with patch.object(runtime.engine,"decide",return_value=result) as decide:
            self.assertEqual(runtime.choose("build","assignment",{},None,"a"*64),"REJECT")
            self.assertEqual(runtime.choose("build","assignment",{},None,"a"*64),"REJECT")
            decide.assert_called_once()
        receipt=json.loads(next(self.root.glob("*.json")).read_text())
        summary=safe_receipt_summary([receipt])
        self.assertEqual(summary,[{"role":"build",**result}])
        self.assertNotIn("assignment_sha256",summary[0])
        receipt["receipt"]["reason"]="unbounded private content"
        with self.assertRaises(AssertionError):safe_receipt_summary([receipt])

    def test_decision_evidence_replay_and_conflict(self):
        runtime=object.__new__(LocalRuntime);runtime.audit=self.root;runtime.engine=DecisionEngine("reference")
        self.assertEqual(runtime.choose("build","assignment",{},None,"a"*64),"APPROVE")
        self.assertEqual(runtime.choose("build","assignment",{},None,"a"*64),"APPROVE")
        with self.assertRaisesRegex(LocalError,"LOCAL_DECISION_CONFLICT"):runtime.choose("build","assignment",{},None,"b"*64)

    def test_fresh_default_keeps_existing_model_configuration(self):
        import sys
        self.assertEqual(DEFAULT_MODEL,DEFAULT)
        self.assertEqual(DEFAULT,"llama3.2:3b")
        compose=(Path(__file__).resolve().parents[1]/"compose.twin.local.yaml").read_text()
        for role in ROLES:
            self.assertIn("TWIN_"+role+"_MODEL:-"+DEFAULT,compose)
        home=self.root/"settings";home.mkdir()
        with patch.object(sys,"argv",["launcher","start","--mode","llm"]), patch(
                "tools.local_twin_launcher.private_dir",return_value=home), patch(
                "tools.local_twin_launcher.Launcher") as launcher:
            launcher_main()
            fresh=launcher.call_args.args[2]
            self.assertEqual(fresh["models"],{role:DEFAULT for role in ROLES})
            existing={"mode":"llm","port":8085,"models":{role:"qwen2.5:3b" for role in ROLES}}
            save_configuration(home,existing)
            launcher_main()
            self.assertEqual(launcher.call_args.args[2],existing)

    def test_qualification_selects_explicit_role_models(self):
        import sys
        report=self.root/"report"
        args=["qualify","--confirm-disposable","--mode","llm","--stages","1","--report",str(report),
              "--model","qwen2.5-coder:3b","--review-b-model","llama3.2:3b"]
        with patch.object(sys,"argv",args), patch("tools.qualify_local_twin_appliance.qualify") as qualify:
            qualification_main()
        self.assertEqual(qualify.call_args.args[2:],
                         ("llm",1,{"BUILD":"qwen2.5-coder:3b","REVIEW_A":"qwen2.5-coder:3b","REVIEW_B":"llama3.2:3b"}))

    def test_review_timeout_grace_is_bounded_and_requires_active_role(self):
        from tools.qualify_local_twin_appliance import review_timeout_extension
        active={"active_model_role":"review-b"}
        from nginx_qa.temporal_twin_llm_limits import REVIEW_CALL_SECONDS
        self.assertEqual(review_timeout_extension("llm",active,False),REVIEW_CALL_SECONDS)
        self.assertEqual(review_timeout_extension("llm",active,True),0)
        self.assertEqual(review_timeout_extension("llm",{},False),0)
        self.assertEqual(review_timeout_extension("reference",active,False),0)

    def test_restore_git_config_accepts_windows_init_and_rejects_execution_settings(self):
        from nginx_qa.managed_git_safety import valid_local_bare_config
        base="[core]\n\trepositoryformatversion = 0\n\tfilemode = false\n\tbare = true\n"
        for extra in ("", "\tignorecase = true\n", "\tsymlinks = false\n\tignorecase = true\n",
                      "\tlongpaths = true\n\tlogallrefupdates = false\n"):
            with self.subTest(extra=extra):
                self.assertTrue(valid_local_bare_config((base+extra).replace("\n","\r\n")))
        for extra in ("[include]\npath = evil\n", "\thooksPath = evil\n",
                      "\tbare = true\n", "\tworktree = /tmp\n",
                      "\tignorecase = true\n\tignorecase = false\n",
                      "\tignorecase = true\r\tbare = false\n"):
            with self.subTest(extra=extra):
                self.assertFalse(valid_local_bare_config(base+extra))
        self.assertFalse(valid_local_bare_config(base.replace("bare = true","bare = false")))
        self.assertFalse(valid_local_bare_config(base.replace("filemode = false","")))

    def test_private_archive_roundtrip_and_reject_tamper(self):
        from tools.local_temporal_twin import (BACKUP_ROOTS, RESTORE_MARKER, RESTORE_DUMP,
            restore_state, unpack_backup, restored_file_inventory, read_private, model_config,
            private_write, write_json)
        from tools.local_twin_launcher import backup_configuration
        prepare(self.state,self.secret);task_repository(self.state)
        config=self.state/"tasks.git"/"config"
        config.write_bytes(b"[core]\r\n\trepositoryformatversion = 0\r\n\tfilemode = false\r\n\tbare = true\r\n\tignorecase = true\r\n\tsymlinks = false\r\n")
        (self.state/"artifacts").mkdir()
        (self.state/"artifacts"/".cluster-authority").write_bytes(read_private(self.state/"config"/"authority-id")+b"\n")
        (self.state/"decisions").mkdir()
        private_write(self.state/"managed-postgres.dump",b"test-dump-not-a-real-database")
        inventory=restored_file_inventory(self.state)
        write_json(self.state/"backup-manifest.json",{"format":2,"mode":"reference","models":model_config(),"files":inventory})
        archive=self.root/"backup.tar.gz"
        def pack(path):
            with tarfile.open(path,"w:gz") as t:
                for name in ["backup-manifest.json","managed-postgres.dump",*sorted(BACKUP_ROOTS)]:
                    t.add(self.state/name,arcname=name)
        pack(archive)
        self.assertEqual(backup_configuration(archive)["mode"],"reference")
        dest=self.root/"recovered";secret=self.root/"recovered-pg"/"password"
        restore_state(dest,secret,archive,"reference")
        self.assertTrue((dest/RESTORE_MARKER).is_file())
        self.assertEqual((dest/RESTORE_DUMP).read_bytes(),b"test-dump-not-a-real-database")
        self.assertEqual(token_in(dest/"game","player"),token_in(self.state/"game","player"))
        self.assertEqual(secret.read_bytes(),self.secret.read_bytes())
        with self.assertRaisesRegex(LocalError,"LOCAL_RESTORE_INCOMPLETE"):prepare(dest,secret)
        with self.assertRaisesRegex(LocalError,"LOCAL_RESTORE_DESTINATION_NOT_EMPTY"):restore_state(dest,secret,archive,"reference")
        (self.state/"managed-postgres.dump").write_bytes(b"tampered")
        bad=self.root/"tampered.tar.gz";pack(bad)
        unpack=self.root/"unpack";unpack.mkdir()
        with self.assertRaisesRegex(LocalError,"LOCAL_BACKUP_INTEGRITY"):unpack_backup(bad,unpack)

    def test_backup_rejects_path_traversal_symlink_and_legacy_by_default(self):
        from tools.local_temporal_twin import unpack_backup
        for i,name in enumerate(("../escape","game/../../escape","game/link","/absolute","game/./same")):
            archive=self.root/f"bad-{i}.tar.gz";target=self.root/f"target-{i}";target.mkdir()
            with tarfile.open(archive,"w:gz") as t:
                entry=tarfile.TarInfo(name)
                if name=="game/link":
                    entry.type=tarfile.SYMTYPE;entry.linkname="/tmp/elsewhere"
                    t.addfile(entry)
                else:t.addfile(entry,io.BytesIO(b""))
            with self.assertRaisesRegex(LocalError,"LOCAL_BACKUP_UNSAFE_MEMBER"):unpack_backup(archive,target)
        self.assertFalse((self.root/"escape").exists())
        legacy=self.root/"legacy.tar.gz";target=self.root/"legacy";target.mkdir()
        with tarfile.open(legacy,"w:gz") as t:t.addfile(tarfile.TarInfo("managed-postgres.dump"),io.BytesIO(b""))
        with self.assertRaisesRegex(LocalError,"LOCAL_LEGACY_BACKUP_CONFIRM_REQUIRED"):unpack_backup(legacy,target)

    def test_restore_refuses_existing_db_even_without_game_volume(self):
        config={"mode":"reference","port":18086,"models":{r:DEFAULT_MODEL for r in ROLES}}
        archive=self.root/"archive";archive.write_bytes(b"fake")
        calls=[]
        def runner(args,**kwargs):
            calls.append(args)
            exists=args[:3]==["docker","volume","inspect"] and args[-1].endswith("_twin-postgres")
            return subprocess.CompletedProcess(args,0 if exists or args[:3]!=["docker","volume","inspect"] else 1,
                                                stdout="" if kwargs.get("text") else b"",stderr=b"")
        launcher=Launcher(self.root,self.root,config,runner=runner,project="nginxqa-twin-local-recovered")
        with self.assertRaisesRegex(LauncherError,"existing volumes"):launcher.restore(archive,confirm_empty=True)
        self.assertFalse(any("run" in cmd or "up" in cmd for cmd in calls))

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
