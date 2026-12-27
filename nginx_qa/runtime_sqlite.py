"""Authoritative paged runtime queues, scheduled tasks and conversation log.

Each ordinary operation is a bounded SQL read or an atomic writer transaction.
The v1 snapshot writers exist only for offline compatibility and migration.
No operational queue/task collection is hydrated after v2 activation.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import secrets
from pathlib import Path
import os
import time

from .transactional_registry import _identity, _json, _registry_atomic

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


class DeliveryConflict(RuntimeError):
    """The receipt is unknown, expired, cancelled, or already closed differently."""


class _ExclusiveDeliveryRequired(Exception):
    """Retry a compound task claim with the exclusive registry writer lock."""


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
        if values.get("runtime_ready") != "4":
            raise RuntimeError("runtime SQLite mandatory ACK migration required; stop writers and upgrade offline")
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
                    body_sha256=excluded.body_sha256 WHERE runtime_queue_items.body_sha256<>excluded.body_sha256""",
                    (name, position, body, digest))
                meta = item.get("metadata") if isinstance(item, dict) else None
                if isinstance(meta, dict) and meta.get("scheduled_release") is True:
                    task_id = str(meta.get("scheduled_task_id") or "").strip()
                    if task_id:
                        con.execute("INSERT OR IGNORE INTO runtime_release_receipts VALUES(?)", (task_id,))
            con.execute("DELETE FROM runtime_queue_items WHERE queue=? AND position>=?", (name, len(items)))

    def write_queues(self, queues):
        with self.registry.transaction(write=True) as con:
            if con.execute("SELECT value FROM authority WHERE key='runtime_ready'").fetchone() in (("2",), ("3",), ("4",)):
                raise RuntimeError("bulk runtime replacement forbidden on paged runtime")
            self.write_queues_in(con, queues)

    def read_queue(self, name):
        self._queue_name(name)
        with self.registry.transaction() as con:
            return [_decoded(body, digest) for body, digest in con.execute(
                "SELECT body_json,body_sha256 FROM runtime_queue_items WHERE queue=? ORDER BY rank,position", (name,))]

    @staticmethod
    def write_scheduled_in(con, tasks):
        existing = {row[0] for row in con.execute("SELECT task_id FROM runtime_scheduled_tasks")}
        for key, task in tasks.items():
            if key != str(task["id"]):
                raise ValueError("scheduled task key mismatch")
            body, digest = _encoded(task)
            con.execute("""INSERT INTO runtime_scheduled_tasks VALUES(?,?,?)
                ON CONFLICT(task_id) DO UPDATE SET body_json=excluded.body_json,
                body_sha256=excluded.body_sha256 WHERE runtime_scheduled_tasks.body_sha256<>excluded.body_sha256""", (key, body, digest))
            existing.discard(key)
        con.executemany("DELETE FROM runtime_scheduled_tasks WHERE task_id=?", ((key,) for key in existing))

    def write_scheduled(self, tasks):
        with self.registry.transaction(write=True) as con:
            if con.execute("SELECT value FROM authority WHERE key='runtime_ready'").fetchone() in (("2",), ("3",), ("4",)):
                raise RuntimeError("bulk runtime replacement forbidden on paged runtime")
            self.write_scheduled_in(con, tasks)

    def read_scheduled(self):
        with self.registry.transaction() as con:
            return {key: _decoded(body, digest) for key, body, digest in con.execute(
                "SELECT task_id,body_json,body_sha256 FROM runtime_scheduled_tasks ORDER BY task_id")}

    # v2 upgrades the SQLite rows in-place offline; v1 processes reject ready=2.
    QUEUE_COLUMNS = ("item_id","context_key","conversation_phone","to_phone","group_id",
                     "to_agent_id","request_scope","request_id","cycle_id","scope_controlled",
                     "queued_at","identity_kind","assignment_id","sequential_identity")
    QUEUE_ORDER = {"fifo":"rank,position","group":"queued_at,item_id,queue,position",
                   "sequential":"(identity_kind<>'reviewer_bootstrap'),queued_at,queue,rank,position,item_id"}

    @staticmethod
    def _context(metadata):
        from main import git_context_key_from_metadata
        return git_context_key_from_metadata(metadata)

    @classmethod
    def _queue_projection(cls,item):
        m = item["metadata"]
        def val(key):
            return str(m.get(key) or "").strip()
        return (item["id"],cls._context(m),val("conversation_phone"),val("to_phone"),
                val("group_id"),val("to_agent_id"),val("task_request_scope"),val("request_id"),
                val("cycle_id"),int(m.get("scope_controlled") is True),item["queued_at"],
                val("identity_kind"),val("assignment_id"),int(m.get("sequential_identity_queue") is True))

    @classmethod
    def _task_projection(cls,task):
        due = None
        if task["schedule_mode"] == "delay":
            due = time_key(datetime.fromisoformat(task["due_at"].strip().replace("Z","+00:00")))
        return task["schedule_mode"],cls._context(task["metadata"]),due,task["created_at"]

    @classmethod
    def upgrade_paged_in(cls,con):
        if con.execute("SELECT value FROM authority WHERE key='runtime_ready'").fetchone() != ("1",):
            raise RuntimeError("paged runtime upgrade requires runtime schema version 1")
        con.execute("ALTER TABLE runtime_queue_items ADD COLUMN rank INTEGER NOT NULL DEFAULT 0")
        for col in cls.QUEUE_COLUMNS:
            kind = "INTEGER NOT NULL DEFAULT 0" if col in {"scope_controlled","sequential_identity"} else "TEXT NOT NULL DEFAULT ''"
            con.execute(f"ALTER TABLE runtime_queue_items ADD COLUMN {col} {kind}")
        from main import validate_persisted_queue_item,validate_persisted_scheduled_task
        for name in QUEUE_NAMES:
            after = -1
            while True:
                rows = con.execute("""SELECT position FROM runtime_queue_items
                    WHERE queue=? AND position>? ORDER BY position LIMIT 64""",(name,after)).fetchall()
                if not rows:
                    break
                for pos, in rows:
                    body,digest=con.execute("SELECT body_json,body_sha256 FROM runtime_queue_items WHERE queue=? AND position=?",(name,pos)).fetchone()
                    item = validate_persisted_queue_item(_decoded(body,digest),name)
                    con.execute("UPDATE runtime_queue_items SET rank=?, "+",".join(c+"=?" for c in cls.QUEUE_COLUMNS)+
                                " WHERE queue=? AND position=?",(pos,*cls._queue_projection(item),name,pos))
                    sid = str(item["metadata"].get("scheduled_task_id") or "").strip()
                    if sid:
                        con.execute("INSERT OR IGNORE INTO runtime_release_receipts VALUES(?)",(sid,))
                after = rows[-1][0]
        con.execute("CREATE TABLE runtime_queue_counters(queue TEXT PRIMARY KEY,next_position INTEGER NOT NULL,item_count INTEGER NOT NULL CHECK(item_count>=0))")
        for name in QUEUE_NAMES:
            con.execute("INSERT INTO runtime_queue_counters VALUES(?,(SELECT COALESCE(MAX(position),-1)+1 FROM runtime_queue_items WHERE queue=?),(SELECT count(*) FROM runtime_queue_items WHERE queue=?))",(name,name,name))
        for name,cols in (("fifo","queue,rank,position"),("context","queue,context_key,rank,position"),
            ("phone","queue,conversation_phone,to_phone,context_key,rank,position"),
            ("item","queue,item_id,context_key"),("group","group_id,to_agent_id,queued_at,item_id"),
            ("group_list","group_id,queued_at,item_id"),("request","request_scope,request_id"),
            ("cycle","cycle_id,queue,rank"),("actor","context_key,to_agent_id,to_phone"),
            ("project","conversation_phone,context_key,queued_at,item_id")):
            con.execute(f"CREATE INDEX runtime_queue_{name} ON runtime_queue_items({cols})")
        for col,typ in (("mode","TEXT NOT NULL DEFAULT ''"),("context_key","TEXT NOT NULL DEFAULT ''"),
                         ("due_us","INTEGER"),("created_at","TEXT NOT NULL DEFAULT ''"),("trigger_sequence","INTEGER")):
            con.execute(f"ALTER TABLE runtime_scheduled_tasks ADD COLUMN {col} {typ}")
        after = None
        while True:
            rows = con.execute("SELECT task_id FROM runtime_scheduled_tasks "+
                ("WHERE task_id>? " if after is not None else "")+"ORDER BY task_id LIMIT 64",
                (after,) if after is not None else ()).fetchall()
            if not rows:
                break
            for key, in rows:
                body,digest=con.execute("SELECT body_json,body_sha256 FROM runtime_scheduled_tasks WHERE task_id=?",(key,)).fetchone()
                task = validate_persisted_scheduled_task(_decoded(body,digest))
                if key != task["id"]:
                    raise RuntimeError("scheduled task key mismatch")
                con.execute("UPDATE runtime_scheduled_tasks SET mode=?,context_key=?,due_us=?,created_at=? WHERE task_id=?",(*cls._task_projection(task),key))
            after = rows[-1][0]
        for name,cols in (("due","mode,due_us,task_id"),("pass","mode,context_key,trigger_sequence,task_id"),
                          ("trigger","trigger_sequence,task_id"),("list","context_key,created_at,task_id")):
            con.execute(f"CREATE INDEX runtime_scheduled_{name} ON runtime_scheduled_tasks({cols})")
        cls.reconcile_in(con)
        con.execute("UPDATE authority SET value='2' WHERE key='runtime_ready'")

    @staticmethod
    def upgrade_delivery_in(con):
        if con.execute("SELECT value FROM authority WHERE key='runtime_ready'").fetchone() != ("2",):
            raise RuntimeError("delivery upgrade requires runtime schema version 2")
        for column, definition in (
            ("ack_required", "INTEGER NOT NULL DEFAULT 0"),
            ("lease_route", "TEXT NOT NULL DEFAULT ''"),
            ("delivery_attempt", "INTEGER NOT NULL DEFAULT 0"),
            ("receipt_hash", "TEXT"),
            ("lease_until_us", "INTEGER"),
            ("available_after_us", "INTEGER NOT NULL DEFAULT 0"),
        ):
            con.execute(f"ALTER TABLE runtime_queue_items ADD COLUMN {column} {definition}")
        con.execute("""CREATE TABLE runtime_delivery_receipts(
            receipt_hash TEXT PRIMARY KEY, queue TEXT NOT NULL, position INTEGER NOT NULL,
            item_id TEXT NOT NULL, attempt INTEGER NOT NULL, route TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('leased','acked','nacked','expired','cancelled')),
            created_us INTEGER NOT NULL, expires_us INTEGER NOT NULL, closed_us INTEGER)""")
        con.execute("CREATE INDEX runtime_delivery_item ON runtime_delivery_receipts(queue,position,attempt)")
        con.execute("CREATE UNIQUE INDEX runtime_queue_receipt ON runtime_queue_items(receipt_hash) WHERE receipt_hash IS NOT NULL")
        con.execute("CREATE INDEX runtime_queue_reliable ON runtime_queue_items(queue,ack_required,lease_route,rank,position)")
        con.execute("UPDATE authority SET value='3' WHERE key='runtime_ready'")

    @staticmethod
    def upgrade_required_ack_in(con):
        if con.execute("SELECT value FROM authority WHERE key='runtime_ready'").fetchone() != ("3",):
            raise RuntimeError("mandatory ACK upgrade requires runtime schema version 3")
        con.execute("CREATE INDEX runtime_delivery_receipts_task ON runtime_delivery_receipts(queue,item_id,position DESC,attempt DESC)")
        con.execute("CREATE INDEX runtime_queue_sequential_lease ON runtime_queue_items(context_key,conversation_phone,lease_route,ack_required,queued_at,item_id)")
        con.execute("UPDATE authority SET value='4' WHERE key='runtime_ready'")

    def sequential_receipt_status(self, queue, item_id):
        with self.registry.transaction() as con:
            row=con.execute("""SELECT status FROM runtime_delivery_receipts
                WHERE queue=? AND item_id=? AND route='sequential'
                ORDER BY position DESC,attempt DESC LIMIT 1""",(queue,item_id)).fetchone()
            return row[0] if row else None

    @staticmethod
    def now_us():
        return time_key(datetime.now(timezone.utc))

    @staticmethod
    def _lease_seconds(value, *, allow_zero=False):
        if type(value) is not int or not (0 if allow_zero else 1) <= value <= 3600:
            raise ValueError("delivery duration must be between %s and 3600 seconds" % (0 if allow_zero else 1))
        return value

    @staticmethod
    def _receipt_hash(receipt):
        if not isinstance(receipt, str) or not 32 <= len(receipt) <= 128 or not receipt.isascii() or not all(c.isalnum() or c in "-_" for c in receipt):
            raise DeliveryConflict("invalid or stale delivery receipt")
        return hashlib.sha256(receipt.encode("utf-8")).hexdigest()

    @classmethod
    def delivery_page_in(cls, con, queues, filters=None, *, lease_seconds=None,
                         route="queue", extra="", extra_params=(), **kwargs):
        # Every operational reader must lease. Only explicit administrative
        # cancellation may delete an outstanding row without a receipt.
        cls._lease_seconds(lease_seconds)
        now = cls.now_us()
        eligible = ("ack_required=0 OR (lease_route=? AND available_after_us<=? "
                    "AND (receipt_hash IS NULL OR lease_until_us<=?))")
        params = (route, now, now)
        if extra:
            eligible = "(" + extra + ") AND (" + eligible + ")"
            params = (*extra_params, *params)
        return cls.queue_page_in(con, queues, filters, extra=eligible, extra_params=params, **kwargs)

    @classmethod
    def claim_delivery_in(cls, con, queue, pos, item, lease_seconds, route):
        cls._lease_seconds(lease_seconds)
        now = cls.now_us()
        old, attempt, deadline, required, old_route, available = con.execute(
            """SELECT receipt_hash,delivery_attempt,lease_until_us,ack_required,lease_route,available_after_us
               FROM runtime_queue_items WHERE queue=? AND position=?""", (queue,pos)).fetchone()
        if required and (old_route != route or available > now or (old and deadline > now)):
            raise DeliveryConflict("task already leased")
        if old:
            con.execute("""UPDATE runtime_delivery_receipts SET status='expired',closed_us=?
                WHERE receipt_hash=? AND status='leased'""", (now,old))
        receipt = secrets.token_urlsafe(32)
        digest = cls._receipt_hash(receipt)
        attempt += 1
        expires = now + lease_seconds * 1000000
        con.execute("""INSERT INTO runtime_delivery_receipts
            VALUES(?,?,?,?,?,?,'leased',?,?,NULL)""", (digest,queue,pos,item["id"],attempt,route,now,expires))
        con.execute("""UPDATE runtime_queue_items SET ack_required=1,lease_route=?,delivery_attempt=?,
            receipt_hash=?,lease_until_us=?,available_after_us=0 WHERE queue=? AND position=?""",
            (route,attempt,digest,expires,queue,pos))
        return {"receipt":receipt,"attempt":attempt,
                "expires_at":datetime.fromtimestamp(expires / 1000000, timezone.utc).isoformat(),
                "lease_seconds":lease_seconds}

    @classmethod
    def deliver_selected_in(cls, con, queue, pos, item, event, lease_seconds=None, route="queue"):
        delivery = cls.claim_delivery_in(con,queue,pos,item,lease_seconds,route)
        record, indexes, trigger = event
        record.setdefault("metadata", {})["delivery_attempt"] = delivery["attempt"]
        record["metadata"]["delivery_ack_required"] = True
        event = record, indexes, trigger and delivery["attempt"] == 1
        cls.live_history_in(con,*event)
        return delivery

    def settle_delivery(self, item_id, receipt, action, *, seconds=0):
        if action not in ("ack","nack","renew"):
            raise ValueError("unknown delivery action")
        if action != "ack":
            self._lease_seconds(seconds,allow_zero=action=="nack")
        digest = self._receipt_hash(receipt)
        with self.registry.transaction(write=True, independent_delivery=True) as con:
            postgres = getattr(con, "postgres", False)
            receipt_sql = """SELECT queue,position,item_id,attempt,status,expires_us
                FROM runtime_delivery_receipts WHERE receipt_hash=?"""
            row = con.execute(receipt_sql, (digest,)).fetchone()
            if postgres and row and (item_id is None or row[2] == item_id):
                # Claims also lock the queue row before changing the receipt.
                # Lock order prevents expiry/ACK deadlocks, then re-read status.
                con.execute("SELECT position FROM runtime_queue_items WHERE queue=? AND position=? FOR UPDATE",
                            row[:2]).fetchone()
                row = con.execute(receipt_sql + " FOR UPDATE", (digest,)).fetchone()
            now = self.now_us()
            if not row or (item_id is not None and row[2] != item_id):
                raise DeliveryConflict("invalid or stale delivery receipt")
            queue,pos,stored_id,attempt,status,expires = row
            result = {"id":stored_id,"queue":queue,"attempt":attempt}
            terminal = {"ack":"acked","nack":"nacked"}.get(action)
            if terminal and status == terminal:
                return {**result,"status":terminal}
            if status != "leased" or expires <= now:
                raise DeliveryConflict("delivery receipt expired or already closed")
            current = con.execute("SELECT receipt_hash FROM runtime_queue_items WHERE queue=? AND position=?",
                                  (queue,pos)).fetchone()
            if current != (digest,):
                raise DeliveryConflict("invalid or stale delivery receipt")
            if action == "renew":
                expires = max(expires, now + seconds * 1000000)
                con.execute("UPDATE runtime_delivery_receipts SET expires_us=? WHERE receipt_hash=?",(expires,digest))
                con.execute("UPDATE runtime_queue_items SET lease_until_us=? WHERE queue=? AND position=?",(expires,queue,pos))
                return {**result,"status":"leased","expires_at":datetime.fromtimestamp(expires/1000000,timezone.utc).isoformat()}
            con.execute("UPDATE runtime_delivery_receipts SET status=?,closed_us=? WHERE receipt_hash=?",
                        (terminal,now,digest))
            if action == "ack":
                self.delete_selected_in(con,queue,pos)
            else:
                con.execute("""UPDATE runtime_queue_items SET receipt_hash=NULL,lease_until_us=NULL,
                    available_after_us=? WHERE queue=? AND position=?""", (now + seconds*1000000,queue,pos))
            return {**result,"status":terminal}

    @staticmethod
    def reconcile_in(con):
        con.execute("DELETE FROM runtime_scheduled_tasks WHERE task_id IN (SELECT task_id FROM runtime_release_receipts)")

    @staticmethod
    def _bounded(limit):
        if not isinstance(limit,int) or not 1<=limit<=1000:
            raise ValueError("runtime page limit must be between 1 and 1000")
        return limit

    @classmethod
    def _queue_where(cls,queues,filters=None,*,extra="",extra_params=()):
        names = tuple(queues)
        if not names:
            raise ValueError("empty queue selection")
        for name in names:
            cls._queue_name(name)
        sql = "queue IN ("+",".join("?" for _ in names)+")"
        params = list(names)
        for col,value in (filters or {}).items():
            if col not in cls.QUEUE_COLUMNS and col!="position":
                raise ValueError("unknown queue filter")
            sql += " AND "+col+"=?"
            params.append(value)
        if extra:
            sql += " AND ("+extra+")"
            params.extend(extra_params)
        return sql,params

    @classmethod
    def _queue_row(cls,row):
        queue,pos,body,digest,*projection = row
        item = _decoded(body,digest)
        if tuple(projection) != cls._queue_projection(item):
            raise RuntimeError("runtime queue routing projection mismatch")
        return queue,pos,item

    @classmethod
    def queue_page_in(cls,con,queues,filters=None,*,limit=100,offset=0,order="fifo",extra="",extra_params=(),lock_rows=False):
        where,params = cls._queue_where(queues,filters,extra=extra,extra_params=extra_params)
        if not isinstance(offset,int) or offset<0:
            raise ValueError("negative queue offset")
        sql="SELECT queue,position FROM runtime_queue_items WHERE "+where+" ORDER BY "+cls.QUEUE_ORDER[order]+" LIMIT ? OFFSET ?"
        if lock_rows and getattr(con, "postgres", False):
            sql += " FOR UPDATE SKIP LOCKED"
        keys=con.execute(sql,(*params,cls._bounded(limit),offset)).fetchall()
        row_sql="SELECT queue,position,body_json,body_sha256,"+",".join(cls.QUEUE_COLUMNS)+" FROM runtime_queue_items WHERE queue=? AND position=?"
        return [cls._queue_row(con.execute(row_sql,key).fetchone()) for key in keys]

    def queue_page(self,queues,filters=None,**kwargs):
        with self.registry.transaction() as con:
            return self.queue_page_in(con,queues,filters,**kwargs)

    @classmethod
    def queue_count_in(cls,con,queues,filters=None):
        where,params = cls._queue_where(queues,filters)
        if not filters:
            return con.execute("SELECT CAST(COALESCE(SUM(item_count),0) AS BIGINT) FROM runtime_queue_counters WHERE "+where,params).fetchone()[0]
        return con.execute("SELECT count(*) FROM runtime_queue_items WHERE "+where,params).fetchone()[0]

    def queue_count(self,queues,filters=None):
        with self.registry.transaction() as con:
            return self.queue_count_in(con,queues,filters)

    def queue_listing(self,queues,filters=None,**kwargs):
        with self.registry.transaction() as con:
            return self.queue_count_in(con,queues,filters),self.queue_page_in(con,queues,filters,**kwargs)

    @classmethod
    def enqueue_in(cls,con,name,item,*,front=False):
        cls._queue_name(name)
        pos = con.execute("SELECT next_position FROM runtime_queue_counters WHERE queue=?" +
                          (" FOR UPDATE" if getattr(con, "postgres", False) else ""), (name,)).fetchone()[0]
        con.execute("UPDATE runtime_queue_counters SET next_position=next_position+1,item_count=item_count+1 WHERE queue=?",(name,))
        rank = con.execute("SELECT "+("COALESCE(MIN(rank),1)-1" if front else "COALESCE(MAX(rank),-1)+1")+
                           " FROM runtime_queue_items WHERE queue=?",(name,)).fetchone()[0]
        body,digest = _encoded(item)
        con.execute("INSERT INTO runtime_queue_items(queue,position,body_json,body_sha256,rank,"+
                    ",".join(cls.QUEUE_COLUMNS)+") VALUES("+",".join("?" for _ in range(5+len(cls.QUEUE_COLUMNS)))+")",
                    (name,pos,body,digest,rank,*cls._queue_projection(item)))
        return pos

    @classmethod
    def delete_selected_in(cls,con,queue,pos):
        con.execute("""UPDATE runtime_delivery_receipts SET status='cancelled',closed_us=?
            WHERE receipt_hash=(SELECT receipt_hash FROM runtime_queue_items WHERE queue=? AND position=?)
            AND status='leased'""",(cls.now_us(),queue,pos))
        if con.execute("DELETE FROM runtime_queue_items WHERE queue=? AND position=?",(queue,pos)).rowcount!=1:
            raise RuntimeError("selected queue item no longer exists")
        con.execute("UPDATE runtime_queue_counters SET item_count=item_count-1 WHERE queue=?",(queue,))

    def promote(self,queue,item_id):
        with self.registry.transaction(write=True) as con:
            first=self.queue_page_in(con,(queue,),{"item_id":item_id},limit=1)
            if first:
                rank=con.execute("SELECT MIN(rank)-1 FROM runtime_queue_items WHERE queue=?",(queue,)).fetchone()[0]
                con.execute("UPDATE runtime_queue_items SET rank=? WHERE queue=? AND position=?",(rank,queue,first[0][1]))

    @classmethod
    def live_history_in(cls,con,record,indexes,trigger_pass=False):
        sequence=cls.append_history_in(con,record,indexes)
        if trigger_pass:
            context=indexes[1]
            sql="UPDATE runtime_scheduled_tasks SET trigger_sequence=? WHERE mode='pass' AND trigger_sequence IS NULL"
            con.execute(sql+(" AND context_key=?" if context else ""),(sequence,context) if context else (sequence,))
        return record

    def append_live_history(self,record,indexes,trigger_pass=False):
        with self.registry.transaction(write=True) as con:
            return self.live_history_in(con,record,indexes,trigger_pass)

    @staticmethod
    def _plain_queue_event(queue,item,event):
        # Only unscoped ordinary work may bypass the exclusive registry lock.
        # PASS, scheduling, managed/group/sequential transitions, request
        # idempotency and cycle events keep the compound transaction boundary.
        if queue not in {"work", "test", "work-design", "test-design"} or event[2]:
            return False
        metadata = item.get("metadata", {})
        if any(metadata.get(k) for k in ("scope_controlled", "sequential_identity_queue",
                "identity_kind", "assignment_id", "group_id", "to_agent_id", "cycle_id",
                "task_request_scope", "request_id", "scheduled_task_id", "scheduled_release")):
            return False
        return not any(event[1][2:6])

    def enqueue_event(self,queue,item,event,*,front=False):
        parallel = hasattr(self.registry, "authority_id") and self._plain_queue_event(queue,item,event)
        with self.registry.transaction(write=True, independent_delivery=parallel) as con:
            self.enqueue_in(con,queue,item,front=front)
            self.live_history_in(con,*event)
            return self.queue_count_in(con,(queue,))

    def take_event(self,queues,filters,event_factory,*,protect=None,order="fifo",extra="",extra_params=(),lease_seconds=None,route="queue"):
        options = dict(protect=protect, order=order, extra=extra, extra_params=extra_params,
                       lease_seconds=lease_seconds, route=route)
        result = self._take_event_once(queues, filters, event_factory, **options)
        # Only opted-in PostgreSQL deployments use Redis as a wakeup transport.
        # The task is always claimed via the ordinary SQL transaction.
        if result is not None or not hasattr(self.registry, "authority_id"):
            return result
        # Compound dispatch joins an outer registry transaction and may hold
        # file/advisory/row locks. Never wait on Redis underneath that barrier;
        # the caller can safely retry SQL after releasing its transaction.
        if getattr(_registry_atomic, "connection", None) is not None:
            return None
        from .redis_wakeup import URL_ENV, wait_hint_sync
        url = os.environ.get(URL_ENV, "")
        wait = min(5.0, max(0.0, float(os.environ.get("NGINX_QA_REDIS_WAIT_SECONDS", "0"))))
        if not url or not wait or len(queues) != 1:
            return None
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            wait_hint_sync(self.registry, queues[0], url, deadline - time.monotonic())
            result = self._take_event_once(queues, filters, event_factory, **options)
            if result is not None:
                return result
        return None

    def _take_event_once(self,queues,filters,event_factory,*,protect=None,order="fifo",extra="",extra_params=(),lease_seconds=None,route="queue"):
        options = dict(protect=protect,order=order,extra=extra,extra_params=extra_params,
                       lease_seconds=lease_seconds,route=route)
        parallel = (hasattr(self.registry, "authority_id") and protect is None and
                    route == "queue" and order == "fifo" and not extra and len(queues) == 1 and
                    queues[0] in {"work", "test", "work-design", "test-design"})
        if parallel:
            try:
                return self._claim_event(queues,filters,event_factory,parallel=True,**options)
            except _ExclusiveDeliveryRequired:
                pass
        return self._claim_event(queues,filters,event_factory,parallel=False,**options)

    def _claim_event(self,queues,filters,event_factory,*,parallel,protect,order,extra,extra_params,lease_seconds,route):
        with self.registry.transaction(write=True, independent_delivery=parallel) as con:
            if protect is not None:
                guarded=self.queue_page_in(con,queues,{**filters,"scope_controlled":1},limit=1,extra=extra,extra_params=extra_params)
                if guarded:
                    protect(guarded[0][2])
            rows=self.delivery_page_in(con,queues,filters,limit=1,order=order,extra=extra,extra_params=extra_params,lease_seconds=lease_seconds,route=route,lock_rows=parallel)
            if not rows:
                return None
            queue,pos,item=rows[0]
            event=event_factory(queue,item)
            if parallel and not self._plain_queue_event(queue,item,event):
                raise _ExclusiveDeliveryRequired()
            delivery=self.deliver_selected_in(con,queue,pos,item,event,lease_seconds,route)
            result=(queue,item,event[0],self.queue_count_in(con,(queue,)))
            return (*result,delivery) if delivery is not None else result

    def cancel_event(self,queues,filters,event_factory,*,protect=None):
        """Administrative cancellation is not a destructive agent read."""
        with self.registry.transaction(write=True) as con:
            if protect is not None:
                guarded=self.queue_page_in(con,queues,{**filters,"scope_controlled":1},limit=1)
                if guarded:
                    protect(guarded[0][2])
            rows=self.queue_page_in(con,queues,filters,limit=1)
            if not rows:
                return None
            queue,pos,item=rows[0]
            event=event_factory(queue,item)
            self.delete_selected_in(con,queue,pos)
            self.live_history_in(con,*event)
            return queue,item,event[0],self.queue_count_in(con,(queue,))

    def remove_matching(self,queues,filters,callback,*,extra="",extra_params=()):
        results=[]
        with self.registry.transaction(write=True) as con:
            for name in sorted(queues):
                while True:
                    rows=self.queue_page_in(con,(name,),filters,limit=1,extra=extra,extra_params=extra_params)
                    if not rows:
                        break
                    queue,pos,item=rows[0]
                    summary,event=callback(queue,item)
                    self.delete_selected_in(con,queue,pos)
                    self.live_history_in(con,*event)
                    results.append((summary,event[0]["id"]))
        return results

    @classmethod
    def task_row(cls,row):
        key,body,digest,mode,context,due,created,trigger=row
        task=_decoded(body,digest)
        if task["id"]!=key or cls._task_projection(task)!=(mode,context,due,created):
            raise RuntimeError("runtime scheduled task projection mismatch")
        return task,trigger

    TASK_SELECT="SELECT task_id,body_json,body_sha256,mode,context_key,due_us,created_at,trigger_sequence FROM runtime_scheduled_tasks"

    def schedule_event(self,task,event):
        with self.registry.transaction(write=True) as con:
            body,digest=_encoded(task)
            con.execute("""INSERT INTO runtime_scheduled_tasks(task_id,body_json,body_sha256,mode,context_key,due_us,created_at)
                VALUES(?,?,?,?,?,?,?)""",(task["id"],body,digest,*self._task_projection(task)))
            self.live_history_in(con,*event)

    def scheduled_listing(self,context="",*,limit=100,offset=0):
        if not isinstance(offset,int) or offset<0:
            raise ValueError("negative scheduled offset")
        where=" WHERE context_key=?" if context else ""
        params=(context,) if context else ()
        with self.registry.transaction() as con:
            count=con.execute("SELECT count(*) FROM runtime_scheduled_tasks"+where,params).fetchone()[0]
            keys=con.execute("SELECT task_id FROM runtime_scheduled_tasks"+where+
                " ORDER BY due_us IS NULL,due_us,created_at,task_id LIMIT ? OFFSET ?",(*params,self._bounded(limit),offset)).fetchall()
            tasks=[self.task_row(con.execute(self.TASK_SELECT+" WHERE task_id=?",key).fetchone())[0] for key in keys]
            return count,tasks

    def scheduled_ready_ids(self,now_us,*,limit=64,trigger_only=False):
        with self.registry.transaction() as con:
            ids=[]
            if not trigger_only:
                ids=[r[0] for r in con.execute("""SELECT task_id FROM runtime_scheduled_tasks
                    WHERE mode='delay' AND due_us<=? ORDER BY due_us,task_id LIMIT ?""",(now_us,max(1,self._bounded(limit)//2)))]
            if len(ids)<limit:
                ids.extend(r[0] for r in con.execute("""SELECT task_id FROM runtime_scheduled_tasks
                    WHERE trigger_sequence IS NOT NULL ORDER BY trigger_sequence,task_id LIMIT ?""",(self._bounded(limit)-len(ids),)))
            if not trigger_only and len(ids)<limit:
                selected=set(ids)
                for (key,) in con.execute("""SELECT task_id FROM runtime_scheduled_tasks
                    WHERE mode='delay' AND due_us<=? ORDER BY due_us,task_id LIMIT ?""",(now_us,limit)):
                    if key not in selected:
                        ids.append(key)
                        if len(ids)==limit:
                            break
            return ids

    def transition_scheduled(self,task_id,callback,*,cancel=False,ready_at=None):
        # A candidate ID is only a hint; re-check inside the write transaction.
        with self.registry.transaction(write=True) as con:
            row=con.execute(self.TASK_SELECT+" WHERE task_id=?",(task_id,)).fetchone()
            if row is None:
                return None
            task,trigger_sequence=self.task_row(row)
            if con.execute("SELECT 1 FROM runtime_release_receipts WHERE task_id=?",(task_id,)).fetchone():
                con.execute("DELETE FROM runtime_scheduled_tasks WHERE task_id=?",(task_id,))
                return None
            trigger=None
            if trigger_sequence is not None:
                rec=con.execute("SELECT body_json,body_sha256 FROM runtime_history WHERE sequence=?",(trigger_sequence,)).fetchone()
                if not rec:
                    raise RuntimeError("scheduled PASS trigger record missing")
                trigger=_decoded(*rec)
            if ready_at is not None and not (trigger is not None or (row[5] is not None and row[5]<=ready_at)):
                return None
            item,event=callback(task,trigger)
            result=None
            if not cancel:
                self.enqueue_in(con,task["queue"],item)
                con.execute("INSERT INTO runtime_release_receipts VALUES(?)",(task_id,))
                result=self.queue_count_in(con,(task["queue"],))
            self.live_history_in(con,*event)
            con.execute("DELETE FROM runtime_scheduled_tasks WHERE task_id=?",(task_id,))
            return task,item,event[0],result

    @staticmethod
    def append_history_in(con, record, indexes, *, sequence=None):
        body, digest = _encoded(record)
        record_id = record.get("id")
        if not isinstance(record_id, str):
            record_id = None
        timestamp_us, context, scope, request, release, cycle, phone, removable = indexes
        values = (sequence, record_id, timestamp_us, context, scope, request, release, cycle, phone, int(removable),
                  len(body.encode("utf-8")) + 1, body, digest)
        sql = """INSERT INTO runtime_history(sequence,record_id,timestamp_us,context_key,
            request_scope,request_id,released_task_id,cycle_id,project_phone,removable,byte_size,body_json,body_sha256)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)"""
        if getattr(con, "postgres", False):
            if sequence is None:
                sql = sql.replace("(sequence,", "(").replace("VALUES(?,", "VALUES(")
                values = values[1:]
            inserted = con.execute(sql + " RETURNING sequence", values).fetchone()[0]
        else:
            inserted = con.execute(sql, values).lastrowid
        if release:
            con.execute("INSERT OR IGNORE INTO runtime_release_receipts VALUES(?)", (release,))
        return inserted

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
            for row in getattr(con, "stream", con.execute)(sql, params):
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
                protected |= not removable or con.execute("""SELECT 1 FROM runtime_scheduled_tasks s JOIN runtime_history h ON h.sequence=s.trigger_sequence WHERE h.record_id=? LIMIT 1""",(record_id,)).fetchone() is not None
            deleted = con.execute("DELETE FROM runtime_history WHERE record_id=? AND removable=1 AND sequence NOT IN (SELECT trigger_sequence FROM runtime_scheduled_tasks WHERE trigger_sequence IS NOT NULL)", (record_id,)).rowcount > 0
            remaining = con.execute("SELECT count(*) FROM runtime_history").fetchone()[0]
            return {"deleted": deleted, "remaining": remaining,
                    "reason": "protected_event" if protected else "not_found"}
