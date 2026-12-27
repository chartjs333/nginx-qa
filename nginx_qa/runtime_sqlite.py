"""Durable legacy queue, scheduled-task and conversation-log storage.

The caller owns the same application locks as before. All SQL mutations use
RegistryStore.transaction; no operation touches legacy files after activation.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from .transactional_registry import _identity, _json

QUEUE_NAMES = ("work", "test", "work-design", "test-design", "worker-all",
               "tester-all", "consultant-all")


def runtime_sources(history_path, queue_paths, scheduled_path):
    return [_identity(history_path), _identity(scheduled_path),
            *[_identity(queue_paths[name]) for name in sorted(queue_paths)]]


def time_key(value):
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    delta = value - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds


def _encoded(value):
    body = _json(value)
    return body, hashlib.sha256(body.encode("utf-8")).hexdigest()


def _decoded(body, digest):
    if hashlib.sha256(body.encode("utf-8")).hexdigest() != digest:
        raise RuntimeError("runtime SQLite record digest mismatch")
    return json.loads(body)


class RuntimeStore:
    def __init__(self, registry):
        self.registry = registry

    @staticmethod
    def install(con):
        for sql in (
            """CREATE TABLE runtime_queue_items(
                queue TEXT NOT NULL, position INTEGER NOT NULL CHECK(position>=0),
                body_json TEXT NOT NULL, body_sha256 TEXT NOT NULL,
                PRIMARY KEY(queue,position))""",
            """CREATE TABLE runtime_scheduled_tasks(
                task_id TEXT PRIMARY KEY, body_json TEXT NOT NULL, body_sha256 TEXT NOT NULL)""",
            """CREATE TABLE runtime_release_receipts(task_id TEXT PRIMARY KEY)""",
            """CREATE TABLE runtime_history(
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                record_id TEXT, timestamp_us INTEGER, context_key TEXT NOT NULL,
                request_scope TEXT NOT NULL, request_id TEXT NOT NULL,
                released_task_id TEXT NOT NULL, cycle_id TEXT NOT NULL,
                project_phone TEXT NOT NULL, removable INTEGER NOT NULL CHECK(removable IN (0,1)),
                byte_size INTEGER NOT NULL, body_json TEXT NOT NULL, body_sha256 TEXT NOT NULL)""",
            "CREATE INDEX runtime_history_id ON runtime_history(record_id,sequence)",
            "CREATE INDEX runtime_history_date ON runtime_history(timestamp_us,sequence)",
            "CREATE INDEX runtime_history_context ON runtime_history(context_key,timestamp_us,sequence)",
            "CREATE INDEX runtime_history_request ON runtime_history(request_scope,request_id,sequence)",
            "CREATE INDEX runtime_history_release ON runtime_history(released_task_id)",
            "CREATE INDEX runtime_history_cycle ON runtime_history(cycle_id,sequence)",
            "CREATE INDEX runtime_history_project_cycle ON runtime_history(project_phone,cycle_id,sequence)",
        ):
            con.execute(sql)

    def check_authority(self, history_path, queue_paths, scheduled_path):
        with self.registry.transaction() as con:
            values = dict(con.execute("SELECT key,value FROM authority WHERE key LIKE 'runtime_%'"))
        if values.get("runtime_ready") != "1":
            raise RuntimeError("runtime SQLite migration required; stop writers and upgrade offline")
        if json.loads(values["runtime_sources"]) != runtime_sources(history_path, queue_paths, scheduled_path):
            raise RuntimeError("legacy runtime sources changed after migration")

    @staticmethod
    def _queue_name(name):
        if name not in QUEUE_NAMES:
            raise ValueError("unknown runtime queue")
        return name

    @classmethod
    def write_queues_in(cls, con, queues):
        for name, items in queues.items():
            cls._queue_name(name)
            for position, item in enumerate(items):
                body, digest = _encoded(item)
                con.execute("""INSERT INTO runtime_queue_items VALUES(?,?,?,?)
                    ON CONFLICT(queue,position) DO UPDATE SET body_json=excluded.body_json,
                    body_sha256=excluded.body_sha256 WHERE body_sha256<>excluded.body_sha256""",
                    (name, position, body, digest))
                meta = item.get("metadata") if isinstance(item, dict) else None
                if isinstance(meta, dict) and meta.get("scheduled_release") is True:
                    task_id = str(meta.get("scheduled_task_id") or "").strip()
                    if task_id:
                        con.execute("INSERT OR IGNORE INTO runtime_release_receipts VALUES(?)", (task_id,))
            con.execute("DELETE FROM runtime_queue_items WHERE queue=? AND position>=?", (name, len(items)))

    def write_queues(self, queues):
        with self.registry.transaction(write=True) as con:
            self.write_queues_in(con, queues)

    def read_queue(self, name):
        self._queue_name(name)
        with self.registry.transaction() as con:
            return [_decoded(body, digest) for body, digest in con.execute(
                "SELECT body_json,body_sha256 FROM runtime_queue_items WHERE queue=? ORDER BY position", (name,))]

    @staticmethod
    def write_scheduled_in(con, tasks):
        existing = {row[0] for row in con.execute("SELECT task_id FROM runtime_scheduled_tasks")}
        for key, task in tasks.items():
            if key != str(task["id"]):
                raise ValueError("scheduled task key mismatch")
            body, digest = _encoded(task)
            con.execute("""INSERT INTO runtime_scheduled_tasks VALUES(?,?,?)
                ON CONFLICT(task_id) DO UPDATE SET body_json=excluded.body_json,
                body_sha256=excluded.body_sha256 WHERE body_sha256<>excluded.body_sha256""", (key, body, digest))
            existing.discard(key)
        con.executemany("DELETE FROM runtime_scheduled_tasks WHERE task_id=?", ((key,) for key in existing))

    def write_scheduled(self, tasks):
        with self.registry.transaction(write=True) as con:
            self.write_scheduled_in(con, tasks)

    def read_scheduled(self):
        with self.registry.transaction() as con:
            return {key: _decoded(body, digest) for key, body, digest in con.execute(
                "SELECT task_id,body_json,body_sha256 FROM runtime_scheduled_tasks ORDER BY task_id")}

    @staticmethod
    def append_history_in(con, record, indexes, *, sequence=None):
        body, digest = _encoded(record)
        record_id = record.get("id")
        if not isinstance(record_id, str):
            record_id = None
        timestamp_us, context, scope, request, release, cycle, phone, removable = indexes
        con.execute("""INSERT INTO runtime_history(sequence,record_id,timestamp_us,context_key,
            request_scope,request_id,released_task_id,cycle_id,project_phone,removable,byte_size,body_json,body_sha256)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (sequence, record_id, timestamp_us, context, scope, request, release, cycle, phone, int(removable),
             len(body.encode("utf-8")) + 1, body, digest))
        if release:
            con.execute("INSERT OR IGNORE INTO runtime_release_receipts VALUES(?)", (release,))

    def append_history(self, record, indexes):
        with self.registry.transaction(write=True) as con:
            self.append_history_in(con, record, indexes)

    def released(self, task_ids):
        if not task_ids:
            return set()
        with self.registry.transaction() as con:
            return {task_id for task_id in task_ids if con.execute(
                "SELECT 1 FROM runtime_release_receipts WHERE task_id=?", (task_id,)).fetchone()}

    def history(self, *, start=None, end=None, context="", limit=None, reverse=False,
                cycle=None, phone="", max_bytes=None, record_id=None, request=None):
        """Yield rows on a consistent read transaction; only indexed criteria are used."""
        clauses, params = [], []
        def add(clause, param):
            clauses.append(clause)
            params.append(param)
        if start is not None:
            add("timestamp_us>=?", start)
        if end is not None:
            add("timestamp_us<?", end)
        if context:
            add("context_key=?", context)
        if cycle is not None:
            clauses.append("cycle_id<>''")
            if cycle:
                add("cycle_id=?", cycle)
        if phone:
            add("project_phone=?", phone)
        if record_id is not None:
            add("record_id=?", record_id)
        if request is not None:
            add("request_scope=?", request[0])
            add("request_id=?", request[1])
        sql = "SELECT sequence,byte_size" + (",body_json,body_sha256" if max_bytes is None else "") + " FROM runtime_history"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY sequence " + ("DESC" if reverse else "ASC")
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        with self.registry.transaction() as con:
            size = 0
            for row in con.execute(sql, params):
                seq, byte_size = row[:2]
                size += byte_size
                if max_bytes is not None:
                    if size > max_bytes:
                        break
                    body, digest = con.execute("SELECT body_json,body_sha256 FROM runtime_history WHERE sequence=?", (seq,)).fetchone()
                else:
                    body, digest = row[2:]
                yield seq, _decoded(body, digest)

    def find(self, record_id):
        rows = self.history(record_id=record_id, limit=1)
        try:
            return next(rows, (None, None))[1]
        finally:
            rows.close()

    def latest_request(self, scope, request_id):
        rows = self.history(request=(scope, request_id), reverse=True, limit=1)
        try:
            return next(rows, (None, None))[1]
        finally:
            rows.close()

    def delete_removed(self, record_id):
        with self.registry.transaction(write=True) as con:
            # Validate matching records before deleting and never delete protected events.
            protected = False
            for body, digest, removable in con.execute(
                    "SELECT body_json,body_sha256,removable FROM runtime_history WHERE record_id=?", (record_id,)):
                _decoded(body, digest)
                protected |= not removable
            deleted = con.execute("DELETE FROM runtime_history WHERE record_id=? AND removable=1", (record_id,)).rowcount > 0
            remaining = con.execute("SELECT count(*) FROM runtime_history").fetchone()[0]
            return {"deleted": deleted, "remaining": remaining,
                    "reason": "protected_event" if protected else "not_found"}
