import asyncio
from collections import deque
from contextlib import ExitStack
import copy
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import main
from nginx_qa.execution_observability import append_execution_checkpoint
from nginx_qa.scope_workflow import request_list
from nginx_qa.runtime_sqlite import RuntimeStore, QUEUE_NAMES
from nginx_qa.transactional_registry import RegistryStore, REGISTRY_ENV, MARKER, source_identity
from tools.migrate_registry_sqlite import migrate

DATE = "2026-01-02T12:00:00+00:00"
KEY = "github.com/example/alpha"
OTHER = "github.com/example/beta"


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value,ensure_ascii=False),encoding="utf-8")


def queue_item(id_, **metadata):
    return {"id":id_, "queued_at":DATE, "message":"task", "metadata":metadata}


def task(id_):
    return {"id":id_,"queue":"work","message":"scheduled","metadata":{},"schedule_mode":"pass","created_at":DATE}


def record(id_, event="processed", **meta):
    return {"id":id_,"timestamp":DATE,"event":event,"queue":"work","message":"event",
            "metadata":{"git_context_key":KEY,**meta}}


def project(phone, key, checkpoints=0):
    state = {"revision":1,"status":"active","payload":"x"*65536}
    for i in range(checkpoints):
        state["revision"] = i+1
        append_execution_checkpoint(state.setdefault("execution_audit",{}),
            {"project_id":phone,"sprint_id":"s","execution":state},recorded_at=DATE)
    return {"project_phone":phone,"git_address":"https://"+key+".git",
            "git_context_key":key,"project_name":key.rsplit("/",1)[-1],"agent_assignment":state,
            "private_extension":{"opaque":["preserve"]}}


class SQLiteFixture:
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root/"registry.sqlite"
        self.cfg = self.root/"port_git_map.json"
        self.hist = self.root/"project_sprints.json"
        self.pending = self.root/"pending_project_sprints.json"
        self.log = self.root/"conversation_log.jsonl"
        self.config = {"projects":{KEY:project("9002",KEY,8),OTHER:project("9003",OTHER,10)}}
        write_json(self.cfg,self.config)
        write_json(self.hist,{"schema_version":1,"projects":{KEY:{"current_sprint_id":"s","sprints":[]}}})
        write_json(self.pending,{"schema_version":1,"projects":{
            KEY:{"project_phone":"9002","access_token":"synthetic-alpha","sprints":[{"id":"p","payload":"x"*1000}]},
            OTHER:{"project_phone":"9003","access_token":"synthetic-beta","sprints":[{"id":"q","telegram_update_id":"tg-1","payload":"y"*1000}]}}})
        self.queue_path = self.root/"runtime_state"/"queues"/"work.json"
        self.scheduled_path = self.root/"runtime_state"/"scheduled_tasks.json"
        write_json(self.queue_path,{"schema_version":1,"queue":"work","items":[queue_item("initial")]})
        write_json(self.scheduled_path,{"schema_version":1,"tasks":[task("scheduled")]})
        self.events = [
            record("old","removed_from_backend_queue"), record("protected","removed_from_backend_queue",cycle_id="cycle-1",project_phone="9002"),
            record("request","delivered_to_backend",task_request_scope="scope",request_id="request",queue_item_id="initial",from_phone="2101"),
            record("other",git_context_key=OTHER),
        ]
        self.log.write_text("\n".join(json.dumps(r) for r in self.events)+"\n",encoding="utf-8")
        self.sources = {path:path.read_bytes() for path in [self.cfg,self.hist,self.pending,self.queue_path,self.scheduled_path,self.log]}
        migrate(self.root,self.db,activate=True)
        self.registry = RegistryStore(self.db)
        self.runtime = RuntimeStore(self.registry)
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ,{REGISTRY_ENV:str(self.db)}))
        for key,value in {"git_config_path":self.cfg,"sprint_history_path":self.hist,"pending_sprints_path":self.pending,"history_path":self.log}.items():
            stack.enter_context(patch.object(main,key,value))

    def assert_sources_unchanged(self):
        for path,content in self.sources.items():
            self.assertEqual(path.read_bytes(),content)


class RegistryViewTests(SQLiteFixture,unittest.TestCase):
    def test_selected_write_never_reads_other_project_or_historical_bodies(self):
        expected = copy.deepcopy(self.config["projects"][KEY])
        expected["agent_assignment"]["revision"] += 1
        state = expected["agent_assignment"]
        append_execution_checkpoint(state["execution_audit"],{"project_id":"9002","sprint_id":"s","execution":state},
                                    recorded_at=DATE,scope_requests=request_list(state)["requests"])
        from nginx_qa import transactional_registry as module
        tip_reads = []
        original_read = module.read_record
        def tip(con,digest,sequence):
            tip_reads.append(sequence)
            return original_read(con,digest,sequence)
        with patch.object(RegistryStore,"_read_document",side_effect=AssertionError("full registry read")), \
             patch.object(RegistryStore,"_read_project",side_effect=AssertionError("full project hydration")), \
             patch.object(module,"read_record",side_effect=tip), patch.object(main,"utc_now",return_value=DATE):
            view = main.read_git_config_view_file()
            key,_,entry,_ = main.project_for_group_api(view,"9002",compact_write=True)
            self.assertEqual(key,KEY)
            self.assertNotIn("agent_assignment",view["projects"][OTHER])
            self.assertEqual(entry["agent_assignment"]["execution_audit"]["checkpoints"],[])
            entry["agent_assignment"]["revision"] += 1
            view["projects"][key] = entry
            main.write_git_config_file(view)
            # Repeated no-op writes must not append or hydrate anything.
            main.write_git_config_file(view)
        self.assertEqual(tip_reads,[8])
        self.assertEqual(self.registry.read_project("config",KEY),expected)
        self.assertEqual(self.registry.read_project("config",OTHER),self.config["projects"][OTHER])
        self.assert_sources_unchanged()

    def test_partial_or_stale_replacement_is_rejected(self):
        first = self.registry.read_view("config")
        stale = self.registry.read_view("config")
        first.select(KEY)["project_name"]="new name"
        self.registry.write_config(first,recorded_at=DATE,request_list=request_list)
        with self.assertRaisesRegex(RuntimeError,"changed during scoped read"):
            stale.select(KEY)
        with self.assertRaisesRegex(RuntimeError,"stale"):
            self.registry.write_config(stale,recorded_at=DATE,request_list=request_list)
        broken = self.registry.read_view("config")
        broken["projects"][OTHER]["project_name"] = "wrong"
        with self.assertRaisesRegex(RuntimeError,"unselected"):
            self.registry.write_config(broken,recorded_at=DATE,request_list=request_list)
        self.assertEqual(self.registry.read_project("config",OTHER),self.config["projects"][OTHER])

    def test_pending_scope_keeps_unrelated_payload_and_global_telegram_id(self):
        view = main.read_pending_sprints_view_file(KEY,"9002")
        self.assertEqual(view["projects"][OTHER]["sprints"],[{"telegram_update_id":"tg-1"}])
        self.assertEqual(view["projects"][KEY]["sprints"][0]["payload"],"x"*1000)
        view["projects"][KEY]["sprints"].append({"id":"new"})
        main.write_pending_sprints_file(view)
        self.assertEqual(self.registry.read_project("pending",OTHER)["sprints"][0]["payload"],"y"*1000)
        self.assertEqual(main.project_pending_sprints_file_snapshot(KEY,"9002")["sprints"][-1]["id"],"new")
        self.assert_sources_unchanged()

    def test_archive_reads_only_requested_sprint_and_summaries_skip_checkpoints(self):
        archived = [{"id":sid,"pending_sprint_id":"pending-"+sid,
                     "state":copy.deepcopy(self.config["projects"][key]["agent_assignment"])}
                    for sid,key in (("first",KEY),("second",OTHER))]
        self.registry.write_document("history",{"schema_version":1,"projects":{
            KEY:{"current_sprint_id":"current","sprints":archived}}})
        from nginx_qa import transactional_registry as module
        with patch.object(module,"read_record",side_effect=AssertionError("checkpoint body hydration")):
            root = self.registry.read_history_selection(KEY,current_only=True)
            self.assertEqual(root["sprints"],[])
            summaries = self.registry.read_history_selection(KEY,summarize=lambda r:{"id":r["id"]})
            self.assertEqual(summaries["sprints"],[{"id":"first"},{"id":"second"}])
            pending = self.registry.read_history_selection(KEY,pending_id="pending-second",summarize=lambda r:{"id":r["id"]})
            self.assertEqual(pending["sprints"],[{"id":"second"}])
        slots = []
        read = RegistryStore._read_part
        def observe(store,con,kind,key,slot):
            slots.append(slot)
            return read(store,con,kind,key,slot)
        with patch.object(RegistryStore,"_read_part",observe):
            selected = self.registry.read_history_selection(KEY,sprint_id="second")
        self.assertEqual(selected["sprints"],[archived[1]])
        self.assertEqual(slots,[1])

    def test_metadata_only_config_write_does_not_touch_checkpoint_objects(self):
        with patch.object(RegistryStore,"_read_part",side_effect=AssertionError("project hydration")):
            view = main.read_git_config_view_file()
            view["new_root_field"] = True
            main.write_git_config_file(view)
        self.assertTrue(self.registry.read_document("config")["new_root_field"])
        self.assertEqual(self.registry.read_project("config",KEY),self.config["projects"][KEY])


class RuntimeTests(SQLiteFixture,unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        for name,value in {
            "queues":{key:deque() for key in QUEUE_NAMES},"locks":{key:asyncio.Lock() for key in QUEUE_NAMES},
            "scheduled_tasks":{},"scheduled_timer_tasks":{},"scheduled_tasks_lock":asyncio.Lock(),
        }.items():
            stack.enter_context(patch.object(main,name,value))

    async def asyncTearDown(self):
        await main.shutdown_runtime_state()

    async def test_migration_indexed_history_routes_and_immutable_inputs(self):
        self.assertEqual(main.read_queue_runtime_state("work"),[queue_item("initial")])
        self.assertEqual(main.read_scheduled_runtime_state(),{"scheduled":task("scheduled")})
        self.assertEqual([r["id"] for r in main.read_history_file(2,"2026-01-01","2026-01-03",KEY)],["protected","request"])
        self.assertEqual(main.find_history_record_file("request"),self.events[2])
        self.assertEqual(main.persisted_group_task_request("scope","request")["state"],"delivered")
        self.assertEqual(main.read_cycle_records_file(cycle_id="cycle-1",project_phone="9002")[0]["_cycle_log_sequence"],2)
        self.assertEqual(main.delete_removed_backend_history_record_file("protected")["reason"],"protected_event")
        self.assertTrue(main.delete_removed_backend_history_record_file("old")["deleted"])
        self.assertIsNone(main.find_history_record_file("old"))
        main.write_history_line(record("new",from_phone="2101"))
        self.assertEqual(main.find_history_record_file("new")["id"],"new")
        self.assertEqual([r["id"] for r in main.read_agent_work_history_tail_file({"phone":"2101"},KEY,max_records=1)],["new"])
        self.assert_sources_unchanged()
        with self.registry.transaction() as con:
            self.assertEqual(con.execute("PRAGMA integrity_check").fetchone()[0],"ok")
            self.assertEqual(con.execute("PRAGMA foreign_key_check").fetchall(),[])

    async def test_multi_queue_failure_rolls_back_disk_and_memory(self):
        await main.restore_runtime_state()
        original = {"work":deque(main.queues["work"]),"test":deque(main.queues["test"])}
        main.queues["work"].append(queue_item("new-work"))
        main.queues["test"].append(queue_item("new-test"))
        real = RuntimeStore.write_queues_in
        def fail(con, queues):
            first = next(iter(queues))
            real(con,{first:queues[first]})
            raise RuntimeError("injected interruption")
        with patch.object(RuntimeStore,"write_queues_in",side_effect=fail):
            with self.assertRaisesRegex(RuntimeError,"injected"):
                await main.persist_queue_mutations_locked({"work","test"},original)
        self.assertEqual(main.queues["work"],original["work"])
        self.assertEqual(main.queues["test"],original["test"])
        self.assertEqual(self.runtime.read_queue("work"),[queue_item("initial")])
        self.assertEqual(self.runtime.read_queue("test"),[])

    async def test_queue_and_scheduled_task_restart_and_durable_release_receipt(self):
        await main.restore_runtime_state()
        self.assertIn("scheduled",main.scheduled_tasks)
        item = queue_item("released",scheduled_release=True,scheduled_task_id="scheduled")
        main.write_queue_runtime_state("work",[item])
        # Simulate consumption before history append and before schedule cleanup.
        main.write_queue_runtime_state("work",[])
        self.assertIn("scheduled",main.read_scheduled_runtime_state())
        await main.restore_runtime_state()
        self.assertNotIn("scheduled",main.scheduled_tasks)
        self.assertEqual(main.read_scheduled_runtime_state(),{})
        self.assertEqual(main.read_queue_runtime_state("work"),[])
        self.assertEqual(main.released_scheduled_task_ids_from_history({"scheduled"}),{"scheduled"})
        self.assert_sources_unchanged()

    async def test_real_enqueue_release_dequeue_and_restart(self):
        await main.restore_runtime_state()
        ctx = {"git_context_key":KEY,"git_address":"https://"+KEY+".git"}
        scheduled = await main.schedule_message("worker-all","release",{"from_phone":"0001","to_phone":"2101","conversation_phone":"9002","phone_channel":"worker-all"},schedule={"mode":"pass"},git_context=ctx)
        task_id = scheduled["id"]
        await main.release_scheduled_task(task_id,"test")
        self.assertNotIn(task_id,main.read_scheduled_runtime_state())
        await main.restore_runtime_state()
        self.assertEqual(len(main.queues["worker-all"]),1)
        delivered = await main.dequeue_phone_channel("worker-all","9002","2101",git_context=ctx)
        self.assertEqual(delivered["message"],"release")
        self.assertEqual(main.read_queue_runtime_state("worker-all"),[])
        self.assertIn(task_id,main.released_scheduled_task_ids_from_history({task_id}))
        self.assert_sources_unchanged()

    async def test_changes_to_legacy_runtime_fail_closed(self):
        self.log.write_text("{}",encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError,"sources changed"):
            main.read_history_file(10,"2026-01-01")
        with self.assertRaisesRegex(RuntimeError,"sources changed"):
            main.write_queue_runtime_state("work",[])


class MigrationTests(unittest.TestCase):
    def test_bad_jsonl_fails_without_activation_and_preserves_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_json(root/"port_git_map.json",{"projects":{}})
            log = root/"conversation_log.jsonl"
            log.write_text('{"id":"valid"}\n{bad\n',encoding="utf-8")
            original = log.read_bytes()
            with self.assertRaises(ValueError):
                migrate(root,root/"registry.db",activate=True)
            self.assertFalse((root/MARKER).exists())
            self.assertEqual(log.read_bytes(),original)

    def test_strict_streaming_nested_keys_numbers_and_trailing_content(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = root/"port_git_map.json"
            good = {"top":{"unicode":"Ж"*90000,"number":123456789},"projects":{"a":{"git_address":"x","opaque":"z"*130000},"b":{"nested":[1,2.5,-3e20]}}}
            write_json(cfg,good)
            migrate(root,root/"good.db")
            self.assertEqual(RegistryStore(root/"good.db").read_document("config"),good)
            for n,bad in enumerate(['{"projects":{"p":{},"p":{}}}','{"x":{"y":1,"y":2}}','{"projects":{}} trailing','{"projects":{},"x":NaN}']):
                cfg.write_text(bad,encoding="utf-8")
                with self.assertRaises(ValueError):
                    migrate(root,root/f"bad-{n}.db",activate=True)
                self.assertFalse((root/MARKER).exists())

    def test_upgrade_existing_authority_does_not_reimport_stale_registry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg,hist,pending = (root/name for name in ("port_git_map.json","project_sprints.json","pending_project_sprints.json"))
            original = {"projects":{KEY:project("9002",KEY)}}
            write_json(cfg,original)
            store = RegistryStore(root/"db")
            store.initialize(original,{"schema_version":1,"projects":{}},sources=source_identity(cfg,hist,pending))
            current = copy.deepcopy(original)
            current["projects"][KEY]["agent_assignment"]["revision"] = 17
            store.write_document("config",current)
            with store.transaction(write=True) as con:
                con.execute("DROP TABLE registry_project_metadata")
            write_json(root/MARKER,{"format":"registry-v1","database":str(store.path)})
            result = migrate(root,store.path,upgrade_runtime=True)
            self.assertTrue(result["runtime_upgraded"])
            self.assertEqual(store.read_document("config"),current)
            self.assertEqual(store.read_view("config").select(KEY),current["projects"][KEY])
            with self.assertRaisesRegex(RuntimeError,"already completed"):
                migrate(root,store.path,upgrade_runtime=True)


if __name__ == "__main__":
    unittest.main()
