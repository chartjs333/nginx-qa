import asyncio
import json
import tempfile
import unittest
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import main


class QueuePersistenceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        temp_path = Path(self.temp_dir.name)
        self.original_values = {
            "history_path": main.history_path,
            "queues": main.queues,
            "locks": main.locks,
            "scheduled_tasks": main.scheduled_tasks,
            "scheduled_timer_tasks": main.scheduled_timer_tasks,
            "scheduled_tasks_lock": main.scheduled_tasks_lock,
        }
        main.history_path = temp_path / "conversation_log.jsonl"
        main.queues = {
            queue_name: deque()
            for queue_name in main.QUEUE_DEFINITIONS
        }
        main.locks = {
            queue_name: asyncio.Lock()
            for queue_name in main.QUEUE_DEFINITIONS
        }
        main.scheduled_tasks = {}
        main.scheduled_timer_tasks = {}
        main.scheduled_tasks_lock = asyncio.Lock()

    async def asyncTearDown(self) -> None:
        await main.shutdown_runtime_state()
        for name, value in self.original_values.items():
            setattr(main, name, value)
        self.temp_dir.cleanup()

    async def simulate_restart(self) -> None:
        await main.shutdown_runtime_state()
        main.queues = {
            queue_name: deque()
            for queue_name in main.QUEUE_DEFINITIONS
        }
        main.scheduled_tasks = {}
        main.scheduled_timer_tasks = {}
        await main.restore_runtime_state()

    async def test_queue_survives_restore_and_dequeue_is_persisted(self) -> None:
        git_context = {
            "git_context_key": "github.com/example/delta",
            "git_address": "https://github.com/example/delta.git",
        }
        queued = await main.enqueue_phone_channel(
            "worker-all",
            "9008",
            "Persistent task",
            {"from_phone": "0001", "to_phone": "2101"},
            git_context=git_context,
        )

        state_path = main.queue_runtime_state_path("worker-all")
        self.assertTrue(state_path.exists())
        persisted = main.read_queue_runtime_state("worker-all")
        self.assertEqual([item["id"] for item in persisted], [queued["id"]])

        main.queues = {
            queue_name: deque()
            for queue_name in main.QUEUE_DEFINITIONS
        }
        await main.restore_runtime_state()
        self.assertEqual(len(main.queues["worker-all"]), 1)
        self.assertEqual(main.queue_item_message(main.queues["worker-all"][0]), "Persistent task")

        delivered = await main.dequeue_phone_channel(
            "worker-all",
            "9008",
            "2101",
            git_context=git_context,
        )
        self.assertEqual(delivered["id"], queued["id"])
        self.assertEqual(main.read_queue_runtime_state("worker-all"), [])

        await main.restore_runtime_state()
        self.assertEqual(len(main.queues["worker-all"]), 0)

    async def test_restored_queue_keeps_git_projects_isolated(self) -> None:
        delta_context = {
            "git_context_key": "github.com/example/delta",
            "git_address": "https://github.com/example/delta.git",
        }
        other_context = {
            "git_context_key": "github.com/example/other",
            "git_address": "https://github.com/example/other.git",
        }
        await main.enqueue_phone_channel(
            "worker-all",
            "9008",
            "Delta task",
            {"from_phone": "0001", "to_phone": "2101"},
            git_context=delta_context,
        )
        await main.enqueue_phone_channel(
            "worker-all",
            "9008",
            "Other project task",
            {"from_phone": "0001", "to_phone": "2101"},
            git_context=other_context,
        )

        main.queues["worker-all"].clear()
        await main.restore_runtime_state()
        delivered = await main.dequeue_phone_channel(
            "worker-all",
            "9008",
            "2101",
            git_context=delta_context,
        )
        self.assertEqual(delivered["message"], "Delta task")
        self.assertEqual(len(main.queues["worker-all"]), 1)
        self.assertEqual(
            main.queue_item_message(main.queues["worker-all"][0]),
            "Other project task",
        )

        main.queues["worker-all"].clear()
        await main.restore_runtime_state()
        self.assertEqual(len(main.queues["worker-all"]), 1)
        self.assertEqual(
            main.queue_item_message(main.queues["worker-all"][0]),
            "Other project task",
        )

    async def test_failed_disk_write_rolls_back_enqueue(self) -> None:
        with patch.object(
            main,
            "write_queue_runtime_state",
            side_effect=OSError("disk unavailable"),
        ):
            with self.assertRaises(OSError):
                await main.enqueue(
                    "work",
                    "Must not remain only in memory",
                    git_context={
                        "git_context_key": "github.com/example/delta",
                        "git_address": "https://github.com/example/delta.git",
                    },
                )
        self.assertEqual(len(main.queues["work"]), 0)

    async def test_scheduled_task_survives_restore(self) -> None:
        scheduled = await main.schedule_message(
            "worker-all",
            "Release after PASS",
            {"from_phone": "0001", "to_phone": "2101"},
            schedule={"mode": "pass"},
            git_context={
                "git_context_key": "github.com/example/delta",
                "git_address": "https://github.com/example/delta.git",
            },
        )
        task_id = scheduled["id"]
        self.assertIn(task_id, main.read_scheduled_runtime_state())

        main.scheduled_tasks.clear()
        await main.restore_runtime_state()
        self.assertIn(task_id, main.scheduled_tasks)

        await main.cancel_scheduled_task(task_id)
        self.assertNotIn(task_id, main.read_scheduled_runtime_state())

    async def test_overdue_scheduled_task_releases_once_after_restart(self) -> None:
        scheduled = await main.schedule_message(
            "worker-all",
            "Overdue task",
            {"from_phone": "0001", "to_phone": "2101"},
            schedule={"mode": "delay", "delay_minutes": 5},
            git_context={
                "git_context_key": "github.com/example/delta",
                "git_address": "https://github.com/example/delta.git",
            },
        )
        task_id = scheduled["id"]
        async with main.scheduled_tasks_lock:
            main.scheduled_tasks[task_id]["due_at"] = (
                datetime.now(timezone.utc) - timedelta(seconds=1)
            ).isoformat()
            await main.persist_scheduled_tasks_locked()

        await self.simulate_restart()
        # The legacy timer removes its in-memory schedule before asynchronously
        # persisting the queue item and schedule cleanup. Wait for BOTH durable
        # operations, not merely disappearance from the in-memory mapping.
        async def wait_for_release():
            while True:
                matching = [
                    item for item in await asyncio.to_thread(
                        main.read_queue_runtime_state, "worker-all")
                    if main.queue_item_metadata(item).get("scheduled_task_id") == task_id
                ]
                remaining = await asyncio.to_thread(main.read_scheduled_runtime_state)
                if matching and task_id not in remaining:
                    return matching
                await asyncio.sleep(0.01)
        matching = await asyncio.wait_for(wait_for_release(), timeout=10)
        self.assertNotIn(task_id, main.scheduled_tasks)
        self.assertEqual(len(matching), 1)

        queued_id = main.queue_item_id(matching[0])
        await self.simulate_restart()
        matching_after_restart = [
            item
            for item in main.queues["worker-all"]
            if main.queue_item_metadata(item).get("scheduled_task_id") == task_id
        ]
        self.assertEqual(
            [main.queue_item_id(item) for item in matching_after_restart],
            [queued_id],
        )

    async def test_restore_reconciles_release_persisted_before_schedule_cleanup(self) -> None:
        scheduled = await main.schedule_message(
            "worker-all",
            "Crash-window task",
            {"from_phone": "0001", "to_phone": "2101"},
            schedule={"mode": "pass"},
            git_context={
                "git_context_key": "github.com/example/delta",
                "git_address": "https://github.com/example/delta.git",
            },
        )
        task_id = scheduled["id"]
        await main.enqueue(
            "worker-all",
            "Crash-window task",
            {
                "from_phone": "0001",
                "to_phone": "2101",
                "scheduled_release": True,
                "scheduled_task_id": task_id,
            },
            git_context={
                "git_context_key": "github.com/example/delta",
                "git_address": "https://github.com/example/delta.git",
            },
        )

        await self.simulate_restart()

        self.assertNotIn(task_id, main.scheduled_tasks)
        self.assertNotIn(task_id, main.read_scheduled_runtime_state())
        matching = [
            item
            for item in main.queues["worker-all"]
            if main.queue_item_metadata(item).get("scheduled_task_id") == task_id
        ]
        self.assertEqual(len(matching), 1)

    def test_legacy_snapshot_reads_retry_transient_access_denials(self) -> None:
        timestamp = datetime.now(timezone.utc).isoformat()
        item = {"id": "queue-item", "queued_at": timestamp,
                "message": "durable payload", "metadata": {}}
        task = {"id": "scheduled-item", "queue": "worker-all",
                "schedule_mode": "pass", "created_at": timestamp,
                "message": "durable scheduled payload", "metadata": {}}
        main.write_queue_runtime_state("worker-all", [item])
        main.write_scheduled_runtime_state({task["id"]: task})
        original_open = Path.open
        for path, read, expected in (
            (main.queue_runtime_state_path("worker-all"),
             lambda: main.read_queue_runtime_state("worker-all"), [item]),
            (main.scheduled_runtime_state_path(),
             main.read_scheduled_runtime_state, {task["id"]: task}),
        ):
            with self.subTest(path=path):
                opens = 0

                def temporarily_denied(candidate, *args, **kwargs):
                    nonlocal opens
                    if candidate == path:
                        opens += 1
                        if opens <= 2:
                            raise PermissionError("simulated atomic replacement")
                    return original_open(candidate, *args, **kwargs)

                with patch.object(Path, "open", temporarily_denied):
                    self.assertEqual(read(), expected)
                self.assertEqual(opens, 3)

    def test_legacy_snapshot_does_not_hide_permanent_access_denial(self) -> None:
        path = main.scheduled_runtime_state_path()
        with patch.object(Path, "open", side_effect=PermissionError("access denied")):
            with self.assertRaises(PermissionError):
                main.read_json_file_atomic(path, timeout_seconds=0)

    def test_corrupt_queue_state_fails_closed(self) -> None:
        state_path = main.queue_runtime_state_path("worker-all")
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(json.dumps({"schema_version": 1}), encoding="utf-8")
        with self.assertRaises(RuntimeError):
            main.read_queue_runtime_state("worker-all")


if __name__ == "__main__":
    unittest.main()
