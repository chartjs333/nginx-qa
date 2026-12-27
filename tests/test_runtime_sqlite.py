import asyncio
from collections import deque
from contextlib import ExitStack
import copy
import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
import subprocess
import sys
from datetime import datetime,timezone,timedelta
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
    def test_sequential_equal_timestamps_preserve_reviewer_fifo(self):
        with self.registry.transaction(write=True) as con:
            for key, kind in (("z-reviewer", "reviewer_bootstrap"),
                              ("a-reviewer", "reviewer_bootstrap"),
                              ("builder", "graph_node")):
                self.runtime.enqueue_in(con, "worker-all", queue_item(
                    key, identity_kind=kind, sequential_identity_queue=True,
                    conversation_phone="9002", git_context_key=KEY))
            items = self.runtime.queue_page_in(con, ("worker-all",),
                {"conversation_phone": "9002"}, limit=3, order="sequential")
        self.assertEqual([item["id"] for _, _, item in items],
                         ["z-reviewer", "a-reviewer", "builder"])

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
            "group_task_submission_lock":asyncio.Lock(),"git_config_lock":asyncio.Lock(),"agents_lock":asyncio.Lock(),
            "agents_path":self.root/"agents.json","runtime_scheduler_task":None,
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
        ctx={"git_context_key":KEY}
        for queue in ("worker-all","tester-all"):
            await main.enqueue(queue,"pending",{"cycle_id":"multi"},git_context=ctx)
        self.assertTrue(all(not q for q in main.queues.values()))
        before=[self.runtime.read_queue(name) for name in ("worker-all","tester-all")]
        real=RuntimeStore.live_history_in
        calls=0
        def fail(con,*args):
            nonlocal calls
            calls+=1
            if calls==2:
                raise RuntimeError("injected interruption")
            return real(con,*args)
        with patch.object(RuntimeStore,"live_history_in",side_effect=fail):
            with self.assertRaisesRegex(RuntimeError,"injected"):
                await main.remove_queued_cycle_items("multi")
        self.assertEqual([self.runtime.read_queue(name) for name in ("worker-all","tester-all")],before)
        self.assertEqual(len(await main.remove_queued_cycle_items("multi")),2)
        self.assertTrue(all(not q for q in main.queues.values()))

    async def test_queue_and_scheduled_task_restart_and_durable_release_receipt(self):
        with patch.object(RuntimeStore,"read_queue",side_effect=AssertionError("full queue read")), \
             patch.object(RuntimeStore,"read_scheduled",side_effect=AssertionError("full scheduled read")):
            await main.restore_runtime_state()
            self.assertFalse(main.scheduled_tasks)
            self.assertFalse(main.scheduled_timer_tasks)
            self.assertTrue(all(not q for q in main.queues.values()))
            first=await main.release_scheduled_task("scheduled","test")
            self.assertIsNotNone(first)
            self.assertIsNone(await main.release_scheduled_task("scheduled","test"))
            # Consume and restart: the durable release receipt prevents replay.
            for _ in range(2):
                delivered=await main.dequeue("work",git_context={},lease_seconds=60)
                self.runtime.settle_delivery(delivered["id"],delivered["delivery"]["receipt"],"ack")
            await main.restore_runtime_state()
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
        self.assertEqual(len(main.queues["worker-all"]),0)
        self.assertEqual(self.runtime.queue_count(("worker-all",)),1)
        delivered = await main.dequeue_phone_channel("worker-all","9002","2101",git_context=ctx,lease_seconds=60)
        self.assertEqual(delivered["message"],"release")
        self.runtime.settle_delivery(delivered["id"],delivered["delivery"]["receipt"],"ack")
        self.assertEqual(main.read_queue_runtime_state("worker-all"),[])
        self.assertIn(task_id,main.released_scheduled_task_ids_from_history({task_id}))
        self.assert_sources_unchanged()

    async def test_page_counts_routing_priority_and_no_full_read(self):
        ctx={"git_context_key":KEY}
        ids=[]
        for i in range(12):
            result=await main.enqueue("worker-all",f"m-{i}",{"conversation_phone":"9002","to_phone":"2101"},git_context=ctx)
            ids.append(result["id"])
        await main.enqueue("worker-all","other",{"conversation_phone":"9002","to_phone":"2102"},git_context={"git_context_key":OTHER})
        self.runtime.promote("worker-all",ids[-1])
        with patch.object(RuntimeStore,"read_queue",side_effect=AssertionError("full queue read")):
            first=await main.get_queues(limit=4,queue="worker-all")
            self.assertEqual(first["queues"]["worker-all"],13)
            self.assertEqual(first["items"]["worker-all"][0]["id"],ids[-1])
            self.assertEqual(len(first["items"]["worker-all"]),4)
            second=await main.get_queues(limit=4,offset=4,queue="worker-all")
            self.assertFalse(set(i["id"] for i in first["items"]["worker-all"]) & set(i["id"] for i in second["items"]["worker-all"]))
            delivered=await main.dequeue_phone_channel("worker-all","9002","2101",git_context=ctx,lease_seconds=60)
            self.assertEqual(delivered["id"],ids[-1])
            self.runtime.settle_delivery(delivered["id"],delivered["delivery"]["receipt"],"ack")
        self.assertEqual(self.runtime.queue_count(("worker-all",),{"context_key":OTHER}),1)

    async def test_scheduler_shutdown_waits_for_inflight_sqlite_read(self):
        for fail_after_release in (False, True):
            with self.subTest(fail_after_release=fail_after_release):
                await self._assert_scheduler_shutdown_drains_read(fail_after_release)

    async def _assert_scheduler_shutdown_drains_read(self, fail_after_release):
        # Cancelling an asyncio.to_thread await does not stop the underlying
        # thread. Hold a real SQLite read transaction open until we explicitly
        # unblock it, reproducing the Windows database-file cleanup race.
        entered = threading.Event()
        release = threading.Event()
        closed = threading.Event()
        calls = 0

        def blocked_ready_ids(now, **kwargs):
            nonlocal calls
            calls += 1
            try:
                with self.registry.transaction() as con:
                    con.execute("SELECT count(*) FROM runtime_scheduled_tasks").fetchone()
                    entered.set()
                    if not release.wait(10):
                        raise TimeoutError("test did not release the scheduler read")
                    if fail_after_release:
                        raise RuntimeError("injected read error during shutdown")
                return []
            finally:
                closed.set()

        with patch.object(self.runtime, "scheduled_ready_ids", blocked_ready_ids):
            main.runtime_scheduler_task = asyncio.create_task(
                main.sqlite_scheduler_loop(self.runtime)
            )
            shutdown = None
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                shutdown = asyncio.create_task(main.shutdown_runtime_state())
                done, _ = await asyncio.wait({shutdown}, timeout=0.1)
                self.assertIsNone(main.runtime_scheduler_task)
                self.assertFalse(done, "shutdown returned while SQLite remained open")
                self.assertFalse(closed.is_set())
            finally:
                release.set()
                self.assertTrue(await asyncio.to_thread(closed.wait, 5))
                if shutdown is not None:
                    await asyncio.wait_for(shutdown, timeout=5)
                else:
                    await main.shutdown_runtime_state()
        self.assertIsNone(main.runtime_scheduler_task)
        self.assertEqual(calls, 1, "cancelled scheduler polled again")

    async def test_cancelled_telegram_lookup_drains_registry_read_before_exit(self):
        entered = threading.Event()
        release = threading.Event()
        closed = threading.Event()

        def blocked_lookup(_record):
            try:
                with self.registry.transaction() as con:
                    con.execute("SELECT count(*) FROM registry_documents").fetchone()
                    entered.set()
                    if not release.wait(10):
                        raise TimeoutError("test did not release the registry read")
                return {"project_phone": "9002"}
            finally:
                closed.set()

        with patch.object(main, "telegram_history_destination",
                          return_value={"token": "synthetic", "chat_id": "synthetic"}), \
             patch.object(main, "telegram_history_project_for_record", blocked_lookup), \
             patch.object(main, "forward_history_record_to_telegram") as send:
            notification = asyncio.create_task(
                main.maybe_forward_history_record_to_telegram(record("notification"))
            )
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                notification.cancel()
                done, _ = await asyncio.wait({notification}, timeout=0.1)
                self.assertFalse(done, "cancelled lookup left its registry read open")
                self.assertFalse(closed.is_set())
            finally:
                release.set()
                self.assertTrue(await asyncio.to_thread(closed.wait, 5))
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(notification, timeout=5)
            send.assert_not_called()

    async def test_pass_trigger_persisted_and_late_schedule_not_released(self):
        ctx={"git_context_key":KEY}
        before=await main.schedule_message("work","before",schedule={"mode":"pass"},git_context=ctx)
        trigger=record("pass-trigger")
        trigger["message"]="STATUS: PASS"
        # No notification or release happens in this simulated interrupted request.
        main.write_history_line(trigger)
        after=await main.schedule_message("work","after",schedule={"mode":"pass"},git_context=ctx)
        await main.restore_runtime_state()
        self.assertFalse(main.scheduled_tasks)
        self.assertNotIn(before["id"],self.runtime.read_scheduled())
        self.assertIn(after["id"],self.runtime.read_scheduled())
        queued=self.runtime.queue_page(("work",),{"context_key":KEY},limit=10)
        self.assertEqual([item["message"] for _,_,item in queued],["before"])
        self.assertEqual(queued[0][2]["metadata"]["scheduled_trigger_record_id"],"pass-trigger")
        self.assertEqual(self.runtime.released({before["id"],after["id"]}),{before["id"]})
        page=await main.get_scheduled_tasks(limit=1)
        self.assertEqual(len(page["tasks"]),1)
        self.assertEqual(page["count"],2)
        self.assertEqual(page["next_offset"],1)

    async def test_protected_phone_poll_and_delete_do_not_consume(self):
        ctx={"git_context_key":KEY}
        queued=await main.enqueue("worker-all","controlled",{"conversation_phone":"9002","to_phone":"2101",
            "scope_controlled":True,"assignment_id":"protected"},git_context=ctx)
        for call in (main.dequeue_phone_channel("worker-all","9002","2101",git_context=ctx,lease_seconds=60),
                     main.delete_queued_item("worker-all",queued["id"],git_context=ctx)):
            with self.assertRaises(main.HTTPException) as error:
                await call
            self.assertEqual(error.exception.status_code,409)
        self.assertEqual(self.runtime.queue_count(("worker-all",)),1)

    async def test_registry_queue_and_history_rollback_together(self):
        ctx={"git_context_key":KEY}
        queued=await main.enqueue("worker-all","grouped",{"group_id":"g"},git_context=ctx)
        initial=self.registry.read_document("config")
        def mutate(con):
            view=main.read_git_config_view_file()
            view.select(KEY)["project_name"]="new name"
            main.write_git_config_file(view)
            _,pos,item=self.runtime.queue_page_in(con,("worker-all",),{"item_id":queued["id"]},limit=1)[0]
            self.runtime.delete_selected_in(con,"worker-all",pos)
            self.runtime.live_history_in(con,*main.runtime_event("delivered_to_worker_phone","worker-all",item["message"],{"queue_item_id":queued["id"]},ctx))
            raise RuntimeError("abort after nested registry, queue and journal mutation")
        with self.assertRaisesRegex(RuntimeError,"abort"):
            await main.call_sqlite_dispatch_atomic(self.runtime,mutate)
        self.assertEqual(self.registry.read_document("config"),initial)
        self.assertEqual(self.runtime.queue_count(("worker-all",)),1)
        self.assertEqual(len(list(self.runtime.history(record_id="not-found"))),0)
        with self.registry.transaction() as con:
            self.assertEqual(con.execute("SELECT count(*) FROM runtime_history WHERE body_json LIKE '%delivered_to_worker_phone%'").fetchone()[0],0)

    async def test_page_only_decodes_requested_payloads(self):
        from nginx_qa import runtime_sqlite as module
        for i in range(25):
            await main.enqueue("work","x"*10000,git_context={"git_context_key":KEY if i%2 else OTHER})
        actual=module._decoded;decoded=[]
        def observe(body,digest):
            value=actual(body,digest);decoded.append(value["id"]);return value
        with patch.object(module,"_decoded",side_effect=observe):
            count,rows=self.runtime.queue_listing(("work",),{"context_key":KEY},limit=3,offset=2)
            self.assertEqual(count,12)
            self.assertEqual(decoded,[item["id"] for _,_,item in rows])
            self.assertEqual(len(decoded),3)

    async def test_enqueue_and_release_failure_is_atomic(self):
        ctx={"git_context_key":KEY}
        scheduled=await main.schedule_message("work","release",schedule={"mode":"pass"},git_context=ctx)
        with patch.object(RuntimeStore,"live_history_in",side_effect=RuntimeError("journal unavailable")):
            with self.assertRaisesRegex(RuntimeError,"journal"):
                await main.enqueue("work","failed",git_context=ctx)
            with self.assertRaisesRegex(RuntimeError,"journal"):
                await main.release_scheduled_task(scheduled["id"],"test")
        self.assertIn(scheduled["id"],self.runtime.read_scheduled())
        self.assertEqual(self.runtime.queue_count(("work",)),1)
        self.assertEqual(self.runtime.released({scheduled["id"]}),set())
        await main.release_scheduled_task(scheduled["id"],"test")
        self.assertEqual(self.runtime.queue_count(("work",)),2)

    async def test_changes_to_legacy_runtime_fail_closed(self):
        self.log.write_text("{}",encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError,"sources changed"):
            main.read_history_file(10,"2026-01-01")
        with self.assertRaisesRegex(RuntimeError,"sources changed"):
            main.write_queue_runtime_state("work",[])


WORKER_SCRIPT = r"""
import asyncio,json,os,sys
from pathlib import Path
import main
from nginx_qa.runtime_sqlite import time_key
from datetime import datetime,timezone
root=Path(sys.argv[1]);mode=sys.argv[2];worker=int(sys.argv[3])
main.git_config_path=root/"port_git_map.json"
main.history_path=root/"conversation_log.jsonl"
main.sprint_history_path=root/"project_sprints.json"
main.pending_sprints_path=root/"pending_project_sprints.json"
main.agents_path=root/"agents.json"
ctx={"git_context_key":"github.com/example/alpha"}
async def run():
    ids=[]
    if mode=="produce":
        for i in range(30):
            result=await main.enqueue("worker-all",f"{worker}:{i}",{"conversation_phone":"9002","to_phone":"2101"},git_context=ctx)
            ids.append(result["id"])
    elif mode=="consume":
        while True:
            try:
                result=await main.dequeue_phone_channel("worker-all","9002","2101",git_context=ctx,lease_seconds=60)
                main._runtime_sqlite().settle_delivery(result["id"],result["delivery"]["receipt"],"ack")
                ids.append(result["id"])
            except main.HTTPException as exc:
                if exc.status_code==404: break
                raise
    elif mode=="dedup":
        for i in range(8):
            result=await main.enqueue_idempotent_group_task("worker-all","9002","same",
                {"from_phone":"0001","to_phone":"2101","request_id":"same","task_request_scope":"mp",
                 "task_request_fingerprint":"same-fingerprint"},None,ctx)
            ids.append(result["id"])
    elif mode=="schedule":
        store=main._runtime_sqlite()
        while store.scheduled_ready_ids(time_key(datetime.now(timezone.utc)),limit=64):
            await main.poll_sqlite_scheduler_once(store)
    print("RESULT "+json.dumps(ids))
asyncio.run(run())
"""


class MultiprocessRuntimeTests(SQLiteFixture,unittest.TestCase):
    def workers(self,mode,n=4):
        children=[subprocess.Popen([sys.executable,"-c",WORKER_SCRIPT,str(self.root),mode,str(i)],
                                    stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) for i in range(n)]
        values=[]
        try:
            for child in children:
                out,err=child.communicate(timeout=90)
                self.assertEqual(child.returncode,0,err+out)
                values.extend(json.loads(next(line[7:] for line in out.splitlines() if line.startswith("RESULT "))))
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill();child.communicate()
        return values

    def test_four_processes_enqueue_and_take_without_loss_or_duplicates(self):
        produced=self.workers("produce")
        self.assertEqual(len(set(produced)),120)
        self.assertEqual(self.runtime.queue_count(("worker-all",)),120)
        consumed=self.workers("consume")
        self.assertEqual(len(consumed),120)
        self.assertEqual(set(consumed),set(produced))
        self.assertEqual(self.runtime.queue_count(("worker-all",)),0)
        with self.registry.transaction() as con:
            self.assertEqual(con.execute("SELECT count(*) FROM runtime_history WHERE body_json LIKE '%delivered_to_worker_phone%'").fetchone()[0],120)
        self.assert_sources_unchanged()

    def test_four_processes_deduplicate_same_request(self):
        ids=self.workers("dedup")
        self.assertEqual(len(ids),32)
        self.assertEqual(len(set(ids)),1)
        self.assertEqual(self.runtime.queue_count(("worker-all",)),1)

    def test_killed_writer_rolls_back_registry_queue_and_scheduler(self):
        # Uncatchable process exit after SQL writes but before COMMIT.
        code=r"""
import os,sys
from pathlib import Path
import main
root=Path(sys.argv[1])
main.git_config_path=root/"port_git_map.json";main.history_path=root/"conversation_log.jsonl"
main.sprint_history_path=root/"project_sprints.json";main.pending_sprints_path=root/"pending_project_sprints.json"
main.agents_path=root/"agents.json"
store=main._runtime_sqlite()
def claim(con):
    view=main.read_git_config_view_file()
    view.select("github.com/example/alpha")["project_name"]="never committed"
    main.write_git_config_file(view)
    q,pos,item=store.queue_page_in(con,("work",),limit=1)[0]
    store.delete_selected_in(con,q,pos)
    con.execute("DELETE FROM runtime_scheduled_tasks WHERE task_id='scheduled'")
    store.live_history_in(con,*main.runtime_event("delivered_to_backend","work",item["message"],{},{}))
    os._exit(73)
main.sqlite_dispatch_atomic(store,claim)
"""
        result=subprocess.run([sys.executable,"-c",code,str(self.root)],capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,73,result.stderr)
        self.assertEqual(self.registry.read_document("config"),self.config)
        self.assertEqual(self.runtime.read_queue("work"),[queue_item("initial")])
        self.assertEqual(self.runtime.read_scheduled(),{"scheduled":task("scheduled")})
        self.assertEqual(self.runtime.queue_count(("work",)),1)
        with self.registry.transaction() as con:
            self.assertEqual(con.execute("PRAGMA integrity_check").fetchone()[0],"ok")
            self.assertEqual(con.execute("SELECT count(*) FROM runtime_history").fetchone()[0],len(self.events))

    def test_four_schedulers_release_overdue_tasks_once(self):
        ids=set()
        for i in range(137):
            value=task(f"due-{i}")
            value.update(schedule_mode="delay",due_at=DATE,metadata={"git_context_key":KEY})
            self.runtime.schedule_event(value,main.runtime_event("scheduled_for_delay","work",value["message"],{"scheduled_event":"created"},{}))
            ids.add(value["id"])
        self.workers("schedule")
        self.assertEqual(self.runtime.released(ids),ids)
        with self.registry.transaction() as con:
            self.assertEqual(con.execute("SELECT count(*) FROM runtime_scheduled_tasks").fetchone()[0],1) # original PASS task
        self.assertEqual(self.runtime.queue_count(("work",)),138) # original queue item plus 137 releases
        records=[item["metadata"].get("scheduled_task_id") for item in self.runtime.read_queue("work") if item["metadata"].get("scheduled_release")]
        self.assertEqual(len(records),len(set(records)))
        self.assertEqual(set(records),ids)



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

    def test_upgrade_paged_preserves_authoritative_rows_and_rejects_old_binary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);db=root/"registry.db"
            write_json(root/"port_git_map.json",{"projects":{}})
            queue_path=root/"runtime_state"/"queues"/"work.json"
            write_json(queue_path,{"schema_version":1,"queue":"work","items":[queue_item("stale")]})
            with patch.object(RuntimeStore,"upgrade_paged_in",return_value=None),patch.object(RuntimeStore,"upgrade_delivery_in",return_value=None),patch.object(RuntimeStore,"upgrade_required_ack_in",return_value=None),patch.object(RuntimeStore,"check_authority",return_value=None):
                migrate(root,db,activate=True)
            registry=RegistryStore(db)
            runtime=RuntimeStore(registry)
            runtime.write_queues({"work":[queue_item("current")]})
            runtime.write_scheduled({"current-task":task("current-task")})
            result=migrate(root,db,upgrade_paged=True)
            self.assertTrue(result["paged_upgraded"])
            self.assertEqual(runtime.read_queue("work"),[queue_item("current")])
            self.assertIn("current-task",runtime.read_scheduled())
            self.assertIn("stale",queue_path.read_text())
            with registry.transaction() as con:
                self.assertEqual(con.execute("SELECT value FROM authority WHERE key='runtime_ready'").fetchone(),("4",))
            with self.assertRaisesRegex(RuntimeError,"bulk runtime replacement"):
                runtime.write_queues({"work":[]})
            with self.assertRaisesRegex(RuntimeError,"schema version"):
                migrate(root,db,upgrade_paged=True)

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
