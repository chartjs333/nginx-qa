"""Crash recovery, bounded delivery and background process arbitration."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

import main
from nginx_qa.process_coordinator import ProcessLeaderLock
from nginx_qa.runtime_sqlite import DeliveryConflict, RuntimeStore
from nginx_qa.transactional_registry import RegistryStore
from nginx_qa.decision_notification_runtime import DecisionNotificationService
from nginx_qa.decision_notifications import EmailConfig
from tools.migrate_registry_sqlite import migrate
from tests.test_runtime_sqlite import SQLiteFixture, queue_item, write_json, KEY


def event_factory(queue, item):
    return main.runtime_event(main.QUEUE_DEFINITIONS[queue]["get_event"], queue,
                              item["message"], {"queue_item_id":item["id"], **item["metadata"]}, {})


class DeliveryTests(SQLiteFixture, unittest.TestCase):
    def claim(self, seconds=60, route="queue"):
        return self.runtime.take_event(("work",), {}, event_factory, lease_seconds=seconds, route=route)

    def test_ack_is_idempotent_and_raw_token_never_persisted(self):
        _, item, _, count, delivery = self.claim()
        receipt = delivery["receipt"]
        self.assertEqual(count, 1)
        self.assertIsNone(self.claim())
        with self.assertRaises(ValueError):
            self.claim(None)
        self.assertEqual(self.runtime.settle_delivery(item["id"], receipt, "ack")["status"], "acked")
        self.assertEqual(self.runtime.settle_delivery(item["id"], receipt, "ack")["status"], "acked")
        with self.assertRaises(DeliveryConflict):
            self.runtime.settle_delivery(item["id"], receipt, "renew", seconds=60)
        self.assertEqual(self.runtime.queue_count(("work",)),0)
        with self.registry.transaction() as con:
            rows=con.execute("SELECT receipt_hash,status FROM runtime_delivery_receipts").fetchall()
            self.assertEqual(rows,[(hashlib.sha256(receipt.encode()).hexdigest(),"acked")])
            self.assertEqual(con.execute("SELECT count(*) FROM runtime_history WHERE body_json LIKE ?",("%"+receipt+"%",)).fetchone()[0],0)
        self.assert_sources_unchanged()

    def test_nack_delay_renew_expiry_route_and_stale_ack(self):
        with patch.object(RuntimeStore,"now_us",return_value=1_000_000) as clock:
            first=self.claim(2)[4]
            self.runtime.settle_delivery("initial",first["receipt"],"renew",seconds=10)
            clock.return_value=5_000_000
            self.assertIsNone(self.claim())
            self.runtime.settle_delivery("initial",first["receipt"],"nack",seconds=3)
            self.assertEqual(self.runtime.settle_delivery("initial",first["receipt"],"nack",seconds=3)["status"],"nacked")
            self.assertIsNone(self.claim())
            clock.return_value=8_000_000
            with self.assertRaises(ValueError):
                self.claim(None)
            self.assertIsNone(self.claim(1,"group"))
            second=self.claim(1)[4]
            self.assertEqual(second["attempt"],2)
            with self.assertRaises(DeliveryConflict):
                self.runtime.settle_delivery("initial",first["receipt"],"ack")
            clock.return_value=9_000_000
            with self.assertRaises(DeliveryConflict):
                self.runtime.settle_delivery("initial",second["receipt"],"ack")
            third=self.claim()[4]
            self.assertEqual(third["attempt"],3)
            self.assertNotEqual(second["receipt"],third["receipt"])
            with self.assertRaises(DeliveryConflict):
                self.runtime.settle_delivery("wrong-id",third["receipt"],"ack")
            self.runtime.settle_delivery("initial",third["receipt"],"ack")

    def test_cancel_revokes_receipt_and_failed_history_rolls_back_claim(self):
        with patch.object(RuntimeStore,"live_history_in",side_effect=RuntimeError("broken journal")):
            with self.assertRaisesRegex(RuntimeError,"broken journal"):
                self.claim()
        with self.registry.transaction() as con:
            self.assertEqual(con.execute("SELECT count(*) FROM runtime_delivery_receipts").fetchone()[0],0)
        delivery=self.claim()[4]
        with self.registry.transaction(write=True) as con:
            self.runtime.delete_selected_in(con,"work",0)
        with self.assertRaises(DeliveryConflict):
            self.runtime.settle_delivery("initial",delivery["receipt"],"ack")
        with self.registry.transaction() as con:
            self.assertEqual(con.execute("SELECT status FROM runtime_delivery_receipts").fetchone()[0],"cancelled")

    def test_concurrent_ack_nack_only_one_terminal_action_wins(self):
        from concurrent.futures import ThreadPoolExecutor
        import threading
        receipt=self.claim()[4]["receipt"]
        barrier=threading.Barrier(2)
        def settle(action):
            barrier.wait()
            try:
                return self.runtime.settle_delivery("initial",receipt,action)["status"]
            except DeliveryConflict:
                return "conflict"
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(settle,["ack","nack"]))
        self.assertEqual(results.count("conflict"),1)
        if "nacked" in results:
            self.assertEqual(self.claim()[4]["attempt"],2)
        else:
            self.assertEqual(self.runtime.queue_count(("work",)),0)

    def test_process_dies_after_claim_then_other_process_redelivers(self):
        code = """
import json,os,sys
from nginx_qa.runtime_sqlite import RuntimeStore
from nginx_qa.transactional_registry import RegistryStore
from tests.test_runtime_delivery import event_factory
store=RuntimeStore(RegistryStore(sys.argv[1]))
delivery=store.take_event(('work',),{},event_factory,lease_seconds=1)[4]
print(json.dumps(delivery),flush=True)
os._exit(17)
"""
        process=subprocess.run([sys.executable,"-c",code,str(self.db)],capture_output=True,text=True,timeout=30)
        self.assertEqual(process.returncode,17,process.stderr)
        first=json.loads(process.stdout)
        # The subprocess committed before exiting; wait for its exact deadline.
        time.sleep(1.1)
        second=self.claim()[4]
        self.assertEqual(second["attempt"],2)
        with self.assertRaises(DeliveryConflict):
            self.runtime.settle_delivery("initial",first["receipt"],"ack")
        self.assertEqual(self.runtime.settle_delivery("initial",second["receipt"],"ack")["status"],"acked")

    def test_offline_upgrade_v2_preserves_live_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); db=root/"registry.sqlite"
            write_json(root/"port_git_map.json",{"projects":{}})
            with patch.object(RuntimeStore,"upgrade_delivery_in",return_value=None),patch.object(RuntimeStore,"upgrade_required_ack_in",return_value=None),patch.object(RuntimeStore,"check_authority",return_value=None):
                migrate(root,db,activate=True)
            registry=RegistryStore(db)
            with registry.transaction(write=True) as con:
                RuntimeStore.enqueue_in(con,"work",queue_item("v2-current"))
            self.assertTrue(migrate(root,db,upgrade_deliveries=True)["deliveries_upgraded"])
            store=RuntimeStore(registry)
            self.assertEqual(store.read_queue("work"),[queue_item("v2-current")])
            self.assertEqual(store.take_event(("work",),{},event_factory,lease_seconds=1)[4]["attempt"],1)
            with self.assertRaisesRegex(RuntimeError,"schema version"):
                migrate(root,db,upgrade_deliveries=True)


    def test_offline_upgrade_v3_preserves_active_receipt_and_fences_old_workers(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); db=root/"registry.sqlite"
            write_json(root/"port_git_map.json",{"projects":{}})
            with patch.object(RuntimeStore,"upgrade_required_ack_in",return_value=None),patch.object(RuntimeStore,"check_authority",return_value=None):
                migrate(root,db,activate=True)
            registry=RegistryStore(db); store=RuntimeStore(registry)
            with registry.transaction(write=True) as con:
                RuntimeStore.enqueue_in(con,"work",queue_item("v3-current"))
            delivery=store.take_event(("work",),{},event_factory,lease_seconds=60)[4]
            self.assertTrue(migrate(root,db,upgrade_required_ack=True)["required_ack_upgraded"])
            self.assertEqual(store.settle_delivery("v3-current",delivery["receipt"],"ack")["status"],"acked")
            with registry.transaction() as con:
                self.assertEqual(con.execute("SELECT value FROM authority WHERE key='runtime_ready'").fetchone(),("4",))


class ApiDeliveryTests(SQLiteFixture, unittest.IsolatedAsyncioTestCase):
    async def test_ack_http_and_required_mode(self):
        import httpx
        with patch.object(main,"git_context_for_phone",AsyncMock(return_value={})), \
                patch.object(main,"notify_runtime_history",AsyncMock()), \
                patch.dict(os.environ,{"NGINX_QA_REQUIRE_QUEUE_ACK":"0"}):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),base_url="http://test") as client:
                self.assertEqual((await client.get("/work/9002")).status_code,428)
                self.assertEqual((await client.get("/work/9002?lease_seconds=0")).status_code,422)
                claimed=await client.get("/work/9002?lease_seconds=60")
                self.assertEqual(claimed.status_code,200,claimed.text)
                self.assertIn("no-store",claimed.headers["cache-control"])
                payload=claimed.json()
                self.assertEqual(payload["id"],"initial")
                self.assertEqual((await client.get("/work/9002?lease_seconds=60")).status_code,404)
                body={"id":payload["id"],"receipt":payload["delivery"]["receipt"]}
                self.assertEqual((await client.post("/api/v1/queue-deliveries/renew",json={**body,"lease_seconds":120})).status_code,200)
                self.assertEqual((await client.post("/api/v1/queue-deliveries/ack",json=body)).status_code,200)
                self.assertEqual((await client.post("/api/v1/queue-deliveries/ack",json=body)).json()["status"],"acked")
                self.assertEqual((await client.post("/api/v1/queue-deliveries/nack",json=body)).status_code,409)


class BackgroundTests(unittest.IsolatedAsyncioTestCase):
    async def test_kernel_releases_crashed_owner_and_contender_starts_once(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/"owner.lock"
            code="""import time,sys
from nginx_qa.process_coordinator import ProcessLeaderLock
lock=ProcessLeaderLock(sys.argv[1]); assert lock.try_acquire()
print('ready',flush=True)
while True: time.sleep(1)
"""
            child=subprocess.Popen([sys.executable,"-c",code,str(path)],stdout=subprocess.PIPE,text=True)
            lock=ProcessLeaderLock(path)
            try:
                self.assertEqual(await asyncio.to_thread(child.stdout.readline),"ready\n")
                self.assertFalse(lock.try_acquire())
                stop=asyncio.Event()
                with patch.object(main,"start_managed_background",AsyncMock()) as start:
                    contender=asyncio.create_task(main.managed_background_contender(lock,{},None,stop))
                    await asyncio.sleep(.05)
                    start.assert_not_awaited()
                    child.kill();await asyncio.to_thread(child.wait)
                    await asyncio.wait_for(contender,4)
                    start.assert_awaited_once()
                    self.assertTrue(lock.owned)
                    self.assertFalse(ProcessLeaderLock(path).try_acquire())
            finally:
                if child.poll() is None:
                    child.kill();child.wait()
                child.stdout.close()
                lock.release()
            successor=ProcessLeaderLock(path)
            self.assertTrue(successor.try_acquire())
            successor.release()

    async def test_email_scan_single_owner_while_outbox_consumers_continue(self):
        with tempfile.TemporaryDirectory() as directory:
            config=EmailConfig(enabled=True,pending_decisions=True,database_path=Path(directory)/"email.sqlite")
            entered,finish=asyncio.Event(),asyncio.Event()
            async def scan():
                entered.set()
                await finish.wait()
                return []
            one=DecisionNotificationService(config,scan,lambda _:True)
            two=DecisionNotificationService(config,AsyncMock(return_value=[]),lambda _:True)
            with patch.object(one.worker,"run_once",return_value={"status":"idle"}), \
                 patch.object(two.worker,"run_once",return_value={"status":"idle"}) as run:
                first=asyncio.create_task(one.tick_once())
                await asyncio.wait_for(entered.wait(),5)
                await two.tick_once()
                two._scan.assert_not_awaited()
                run.assert_called_once()
                finish.set()
                await first
                await two.tick_once()
                two._scan.assert_awaited_once()
