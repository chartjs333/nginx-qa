"""Opt-in authoritative SQLite registry, with project/sprint partitions and CAS.

Existing aggregate APIs remain compatible; selective readers need not hydrate
unrelated projects or archived checkpoints. Writes replace only changed parts
and checkpoint references in a single transaction. Legacy files are immutable
migration inputs after cutover, never fallback authorities.
"""
from __future__ import annotations

from contextlib import contextmanager, closing
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading

_registry_atomic = threading.local()

from .checkpoint_store import canonical, install_checkpoint_schema, put_record, read_record
from .execution_observability import (append_execution_checkpoint, checkpoint_payload,
                                      _checkpoint_digest, _hash, _revision)

REGISTRY_ENV = "NGINX_QA_REGISTRY_SQLITE"
POSTGRES_ENV = "NGINX_QA_REGISTRY_POSTGRES_DSN"
MARKER = ".nginx-qa-registry-authority.json"
KINDS = ("config", "history", "pending")
ACTIVE_LEDGER_PATH = '["agent_assignment","execution_audit","checkpoints"]'


def _stat(path):
    try:
        s = path.stat()
        return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]
    except FileNotFoundError:
        return None


def _identity(path):
    return [str(Path(path).resolve()), _stat(Path(path))]


def _digest_text(value):
    return hashlib.sha256(value.encode()).hexdigest()


def _json(value):
    # Preserve insertion order for existing project/sprint traversal semantics.
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _path(tokens):
    return json.dumps(list(tokens), ensure_ascii=True, separators=(",", ":"))


def _split(value, tokens=(), ledgers=None):
    """Separate checkpoint arrays, copying no checkpoint payload into active JSON."""
    if ledgers is None:
        ledgers = {}
    if isinstance(value, dict):
        result = {}
        for key, child in value.items():
            current = (*tokens, key)
            if key == "checkpoints" and tokens and tokens[-1] == "execution_audit" and isinstance(child, list):
                ledgers[_path(current)] = child
                result[key] = []
            else:
                result[key] = _split(child, current, ledgers)
        return result
    if isinstance(value, list):
        return [_split(child, (*tokens, i), ledgers) for i, child in enumerate(value)]
    return value


# Only fields consumed by cross-project identity / ownership / group discovery.
# Project payloads, imports, checkpoints, results and arbitrary extension fields
# stay in their partition until a caller explicitly selects the project.
_CONFIG_METADATA = frozenset({
    "git_address", "git_context_key", "project_name", "project_phone", "phone",
    "created_at", "updated_at", "fastapi_port", "groups", "group_relationships",
    "customer_reporting", "credential_reference", "repositories", "telegram_history_forwarding",
})


def _project_summary(kind, body):
    if not isinstance(body, dict):
        return body
    if kind == "config":
        return {key:value for key,value in body.items() if key in _CONFIG_METADATA}
    if kind == "pending":
        result = {key:value for key,value in body.items()
                  if key in {"project_phone", "access_token", "updated_at"}}
        # The Telegram update identifier is globally unique. Preserve the
        # index evidence without importing all unrelated proposal payloads.
        records = body.get("sprints")
        if isinstance(records, list):
            result["sprints"] = [{"telegram_update_id": r["telegram_update_id"]}
                                 for r in records if isinstance(r, dict) and "telegram_update_id" in r]
        return result
    return {key:value for key,value in body.items() if key == "current_sprint_id"}


class RegistryView(dict):
    """Request-owned metadata document with explicit partition hydration.

    Never use as a full export. Unselected entries are read-only projections;
    writes fail closed if an unselected entry is removed or edited. Existing
    dict-based mutations can replace selected entries and add new entries.
    """
    def __init__(self, store, kind, root, version, notification_metadata_ready=False):
        super().__init__(root)
        self.store = store
        self.kind = kind
        self.version = version
        self.notification_metadata_ready = notification_metadata_ready
        self.original = deepcopy(root.get("projects", {}))
        self.selected = set()
        self.compact = set()
        self.compact_writes = set()

    def select(self, key, *, include_checkpoints=True, compact_write=False):
        if compact_write:
            include_checkpoints = False
        projects = self.get("projects", {})
        if key not in projects:
            return None
        if key not in self.original:
            return projects[key]
        if key not in self.selected or (key in self.compact and include_checkpoints) or (compact_write and key in self.compact and key not in self.compact_writes):
            with self.store.transaction() as con:
                if self.store._version(con, self.kind) != self.version:
                    raise RuntimeError("registry document changed during scoped read")
                if compact_write:
                    if self.kind != "config":
                        raise RuntimeError("compact writes are only supported for active config")
                    paths = {r[0] for r in con.execute("SELECT path FROM registry_ledgers WHERE kind='config' AND project_key=? AND slot=-1", (key,))}
                    # Unknown nested ledgers require the full compatibility path.
                    include_checkpoints = bool(paths - {ACTIVE_LEDGER_PATH})
                value = (self.store._read_project(con, self.kind, key) if include_checkpoints
                         else self.store._compact_part(con, self.kind, key, -1))
                summary = _project_summary(self.kind,value)
                # Old v4 projections did not include Telegram forwarding.
                # Their original integrity contract is preserved until an
                # explicit bounded backfill; updated rows may already have it.
                if (self.kind == "config" and not self.notification_metadata_ready
                        and isinstance(summary, dict) and isinstance(self.original[key], dict)
                        and "telegram_history_forwarding" not in self.original[key]):
                    summary.pop("telegram_history_forwarding", None)
                if summary != self.original[key]:
                    raise RuntimeError("registry project metadata differs from its partition")
            if not include_checkpoints:
                self.compact.add(key)
                if compact_write:
                    self.compact_writes.add(key)
            else:
                self.compact.discard(key)
                self.compact_writes.discard(key)
            self.selected.add(key)
            projects[key] = value
        return projects[key]

    def select_matching(self, *, context_key="", project_phone=""):
        matches = [key for key, entry in self.get("projects", {}).items()
                   if key == context_key or (project_phone and isinstance(entry, dict)
                   and str(entry.get("project_phone") or "").strip() == str(project_phone).strip())]
        for key in matches:
            self.select(key)
        return self


def select_project(document, key, *, include_checkpoints=True, compact_write=False):
    if isinstance(document, RegistryView):
        return document.select(key, include_checkpoints=include_checkpoints, compact_write=compact_write)
    return document.get("projects", {}).get(key)


class RegistryStore:
    def __init__(self, path):
        self.path = Path(path).resolve()

    @property
    def transaction_identity(self):
        return self.path

    def connect(self, *, create=False):
        if not create and not self.path.is_file():
            raise RuntimeError("authoritative registry database missing")
        con = sqlite3.connect(self.path, isolation_level=None, timeout=30)
        con.execute("PRAGMA foreign_keys=ON")
        con.execute("PRAGMA synchronous=FULL")
        con.execute("PRAGMA cache_size=-8192")
        return con

    @contextmanager
    def atomic(self):
        """Join same-thread registry/runtime writes into one SQLite transaction.
        The caller must acquire every legacy file lock BEFORE entering.
        """
        if getattr(_registry_atomic, "connection", None) is not None:
            raise RuntimeError("nested registry atomic transaction")
        with self.transaction(write=True) as con:
            _registry_atomic.connection = (self.transaction_identity, con)
            try:
                yield con
            finally:
                _registry_atomic.connection = None

    @contextmanager
    def transaction(self, *, write=False, create=False, independent_delivery=False):
        active = getattr(_registry_atomic, "connection", None)
        if active is not None:
            if active[0] != self.transaction_identity:
                raise RuntimeError("cannot join a different registry authority")
            con = active[1]
            if write:
                # An inner exception can be handled without committing a
                # partial inner mutation to the outer transaction.
                con.execute("SAVEPOINT registry_nested")
                try:
                    yield con
                    con.execute("RELEASE registry_nested")
                except BaseException:
                    con.execute("ROLLBACK TO registry_nested")
                    con.execute("RELEASE registry_nested")
                    raise
            else:
                yield con
            return
        with closing(self.connect(create=create)) as con:
            con.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            try:
                yield con
                con.commit()
            except BaseException:
                con.rollback()
                raise

    @staticmethod
    def _install(con):
        install_checkpoint_schema(con)
        for sql in (
            "CREATE TABLE authority(key TEXT PRIMARY KEY,value TEXT NOT NULL)",
            "CREATE TABLE registry_documents(kind TEXT PRIMARY KEY,root_json TEXT NOT NULL)",
            """CREATE TABLE registry_parts(
              kind TEXT NOT NULL,project_key TEXT NOT NULL,slot INTEGER NOT NULL,
              position INTEGER NOT NULL,body_json TEXT NOT NULL,body_sha256 TEXT NOT NULL,
              phone TEXT,name TEXT,sprint_id TEXT,title TEXT,status TEXT,
              PRIMARY KEY(kind,project_key,slot))""",
            """CREATE TABLE registry_checkpoint_refs(
              kind TEXT NOT NULL,project_key TEXT NOT NULL,slot INTEGER NOT NULL,
              path TEXT NOT NULL,sequence INTEGER NOT NULL CHECK(sequence>0),
              object_digest TEXT NOT NULL,
              PRIMARY KEY(kind,project_key,slot,path,sequence),
              FOREIGN KEY(kind,project_key,slot) REFERENCES registry_parts(kind,project_key,slot) ON DELETE CASCADE,
              FOREIGN KEY(object_digest) REFERENCES execution_checkpoint_objects(digest))""",
            """CREATE TABLE registry_ledgers(
              kind TEXT NOT NULL,project_key TEXT NOT NULL,slot INTEGER NOT NULL,path TEXT NOT NULL,
              count INTEGER NOT NULL CHECK(count>=0),refs_sha256 TEXT NOT NULL,
              PRIMARY KEY(kind,project_key,slot,path),
              FOREIGN KEY(kind,project_key,slot) REFERENCES registry_parts(kind,project_key,slot) ON DELETE CASCADE)""",
            """CREATE TABLE registry_checkpoint_occurrences(
              kind TEXT NOT NULL,project_key TEXT NOT NULL,slot INTEGER NOT NULL,path TEXT NOT NULL,
              sequence INTEGER NOT NULL,object_digest TEXT NOT NULL,
              PRIMARY KEY(kind,project_key,slot,path,sequence,object_digest),
              FOREIGN KEY(object_digest) REFERENCES execution_checkpoint_objects(digest))""",
            """CREATE TRIGGER registry_occurrences_no_update BEFORE UPDATE ON registry_checkpoint_occurrences
                BEGIN SELECT RAISE(ABORT,'immutable checkpoint occurrence'); END""",
            """CREATE TRIGGER registry_occurrences_no_delete BEFORE DELETE ON registry_checkpoint_occurrences
                BEGIN SELECT RAISE(ABORT,'immutable checkpoint occurrence'); END""",
            """CREATE INDEX registry_phone ON registry_parts(kind,phone)
                WHERE slot=-1""",
            """CREATE INDEX registry_sprint ON registry_parts(kind,project_key,sprint_id)
                WHERE slot>=0""",
        ):
            con.execute(sql)

    @staticmethod
    def install_views(con):
        con.execute("""CREATE TABLE IF NOT EXISTS registry_project_metadata(
            kind TEXT NOT NULL,project_key TEXT NOT NULL,body_json TEXT NOT NULL,
            body_sha256 TEXT NOT NULL,PRIMARY KEY(kind,project_key))""")
        # Upgrade one project at a time. No checkpoint hydration or full registry.
        for kind, key in con.execute("""SELECT kind,project_key FROM registry_parts WHERE slot=-1
            AND NOT EXISTS (SELECT 1 FROM registry_project_metadata m
                WHERE m.kind=registry_parts.kind AND m.project_key=registry_parts.project_key)"""):
            body = RegistryStore._compact_part(con, kind, key, -1)
            RegistryStore._write_summary(con, kind, key, body)
        RegistryStore.refresh_notification_projection(con)

    @staticmethod
    def refresh_notification_projection(con):
        """Bounded backfill of the derived forwarding metadata, never checkpoints."""
        key = "projection:telegram-history"
        if con.execute("SELECT value FROM authority WHERE key=?", (key,)).fetchone() == ("1",):
            return
        # Only project keys are materialized; fetch one body per iteration.
        keys = con.execute("SELECT project_key FROM registry_parts WHERE kind='config' AND slot=-1").fetchall()
        for (project_key,) in keys:
            body = RegistryStore._compact_part(con, "config", project_key, -1)
            old_body, old_digest = con.execute("""SELECT body_json,body_sha256 FROM registry_project_metadata
                WHERE kind='config' AND project_key=?""", (project_key,)).fetchone()
            if _digest_text(old_body) != old_digest:
                raise RuntimeError("registry project metadata missing or corrupt")
            old = json.loads(old_body)
            expected = _project_summary("config", body)
            legacy = dict(expected) if isinstance(expected, dict) else expected
            if isinstance(legacy, dict):
                legacy.pop("telegram_history_forwarding", None)
            if old != expected and old != legacy:
                raise RuntimeError("registry project metadata differs from its partition")
            RegistryStore._write_summary(con, "config", project_key, body)
        con.execute("INSERT INTO authority VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key,"1"))
        if keys:
            RegistryStore._bump(con, "config")

    @staticmethod
    def _write_summary(con, kind, key, body):
        encoded = _json(_project_summary(kind, body))
        con.execute("""INSERT INTO registry_project_metadata VALUES(?,?,?,?)
            ON CONFLICT(kind,project_key) DO UPDATE SET body_json=excluded.body_json,
            body_sha256=excluded.body_sha256 WHERE registry_project_metadata.body_sha256<>excluded.body_sha256""",
            (kind,key,encoded,_digest_text(encoded)))

    @staticmethod
    def _version(con, kind):
        row = con.execute("SELECT value FROM authority WHERE key=?", ("revision:"+kind,)).fetchone()
        return int(row[0]) if row else 0

    @classmethod
    def _bump(cls, con, kind):
        version = cls._version(con, kind)+1
        con.execute("INSERT INTO authority VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ("revision:"+kind,str(version)))
        return version

    def initialize(self, config, history, *, sources, pending=None):
        if pending is None:
            pending = {"schema_version": 1, "projects": {}}
        if self.path.exists():
            raise FileExistsError("registry database already exists")
        # Reserve a fresh database path without replacing any file.
        fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        try:
            with closing(self.connect()) as con:
                con.execute("PRAGMA journal_mode=WAL")
            with self.transaction(write=True) as con:
                self._install(con)
                self.install_views(con)
                self._write_document(con, "config", config)
                self._write_document(con, "history", history)
                self._write_document(con, "pending", pending)
                con.execute("INSERT INTO authority VALUES('sources',?)", (_json(sources),))
                con.execute("INSERT INTO authority VALUES('format','registry-v1')")
                # Compare the exact JSON value, including checkpoints.
                if (self._read_document(con, "config") != config
                        or self._read_document(con, "history") != history
                        or self._read_document(con, "pending") != pending):
                    raise RuntimeError("registry migration round-trip mismatch")
                con.execute("INSERT INTO authority VALUES('ready','1')")
        except BaseException:
            # Leave failed files for inspection; absence of ready marker makes
            # them unusable. Never remove the original sources.
            raise

    def check_authority(self, config_path, history_path, pending_path=None):
        with self.transaction() as con:
            values = dict(con.execute("SELECT key,value FROM authority"))
        if values.get("format") != "registry-v1" or values.get("ready") != "1":
            raise RuntimeError("registry database is not qualified")
        if json.loads(values["sources"]) != source_identity(config_path, history_path, pending_path):
            raise RuntimeError("legacy registry sources changed since offline migration")

    @staticmethod
    def _metadata(kind, slot, body):
        if not isinstance(body, dict):
            return (None,) * 5
        if slot == -1 and kind == "config":
            return (_json(body.get("project_phone")), _json(body.get("project_name")), None, None, None)
        if slot >= 0 and kind == "history":
            return (None, None, _json(body.get("id")), _json(body.get("title")), _json(body.get("status")))
        return (None,) * 5

    def _write_part(self, con, kind, key, slot, position, value, *, preserve=()):
        ledgers = {}
        body = _split(value, ledgers=ledgers)
        body_json = _json(body)
        body_hash = _digest_text(body_json)
        current = con.execute("""SELECT position,body_sha256 FROM registry_parts
                            WHERE kind=? AND project_key=? AND slot=?""", (kind,key,slot)).fetchone()
        if current != (position, body_hash):
            con.execute("""INSERT INTO registry_parts VALUES(?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(kind,project_key,slot) DO UPDATE SET position=excluded.position,
                body_json=excluded.body_json,body_sha256=excluded.body_sha256,phone=excluded.phone,
                name=excluded.name,sprint_id=excluded.sprint_id,title=excluded.title,status=excluded.status""",
                (kind,key,slot,position,body_json,body_hash,*self._metadata(kind,slot,body)))
        if slot == -1:
            self._write_summary(con, kind, key, body)
        paths = {r[0] for r in con.execute("""
            SELECT path FROM registry_ledgers WHERE kind=? AND project_key=? AND slot=?
        """, (kind,key,slot))}
        for path, records in ledgers.items():
            if path in preserve:
                if records or path not in paths:
                    raise RuntimeError("invalid preserved checkpoint ledger")
                paths.discard(path)
                continue
            seen_ids = set()
            manifest = hashlib.sha256()
            for sequence, record in enumerate(records, 1):
                digest = put_record(con, record, sequence)
                manifest.update(digest.encode("ascii"))
                con.execute("INSERT OR IGNORE INTO registry_checkpoint_occurrences VALUES(?,?,?,?,?,?)",
                            (kind,key,slot,path,sequence,digest))
                checkpoint_id = record["checkpoint_id"]
                if checkpoint_id in seen_ids:
                    raise RuntimeError("duplicate checkpoint identity in registry ledger")
                seen_ids.add(checkpoint_id)
                con.execute("""INSERT INTO registry_checkpoint_refs VALUES(?,?,?,?,?,?)
                    ON CONFLICT(kind,project_key,slot,path,sequence) DO UPDATE SET object_digest=excluded.object_digest
                    WHERE registry_checkpoint_refs.object_digest<>excluded.object_digest""",
                    (kind,key,slot,path,sequence,digest))
            con.execute("""DELETE FROM registry_checkpoint_refs
                WHERE kind=? AND project_key=? AND slot=? AND path=? AND sequence>?""",
                (kind,key,slot,path,len(records)))
            con.execute("""INSERT INTO registry_ledgers VALUES(?,?,?,?,?,?)
                ON CONFLICT(kind,project_key,slot,path) DO UPDATE SET count=excluded.count,refs_sha256=excluded.refs_sha256
                WHERE registry_ledgers.count<>excluded.count OR registry_ledgers.refs_sha256<>excluded.refs_sha256""",
                (kind,key,slot,path,len(records),manifest.hexdigest()))
            paths.discard(path)
        # Obsolete *references* can leave the active tree (e.g. new sprint),
        # but immutable content objects are never deleted.
        for path in paths:
            con.execute("DELETE FROM registry_checkpoint_refs WHERE kind=? AND project_key=? AND slot=? AND path=?",
                        (kind,key,slot,path))
            con.execute("DELETE FROM registry_ledgers WHERE kind=? AND project_key=? AND slot=? AND path=?",
                        (kind,key,slot,path))

    def _write_document(self, con, kind, document):
        if kind not in KINDS or not isinstance(document, dict):
            raise ValueError("invalid registry document")
        root = dict(document)
        projects = root.get("projects", {})
        if not isinstance(projects, dict):
            raise ValueError("registry projects must be an object")
        if "projects" in root:
            root["projects"] = {}
        root_json = _json(root)
        con.execute("""INSERT INTO registry_documents VALUES(?,?)
            ON CONFLICT(kind) DO UPDATE SET root_json=excluded.root_json WHERE registry_documents.root_json<>excluded.root_json""",
            (kind,root_json))
        old = {(r[0],r[1]) for r in con.execute("SELECT project_key,slot FROM registry_parts WHERE kind=?", (kind,))}
        for position, (key, value) in enumerate(projects.items()):
            if not isinstance(key, str):
                raise ValueError("registry project key must be text")
            body = value
            if kind == "history" and isinstance(value, dict) and isinstance(value.get("sprints"), list):
                body = dict(value)
                body["sprints"] = []
                for slot, sprint in enumerate(value["sprints"]):
                    self._write_part(con, kind, key, slot, slot, sprint)
                    old.discard((key,slot))
            self._write_part(con, kind, key, -1, position, body)
            old.discard((key,-1))
        for key, slot in old:
            con.execute("DELETE FROM registry_parts WHERE kind=? AND project_key=? AND slot=?", (kind,key,slot))
            if slot == -1:
                con.execute("DELETE FROM registry_project_metadata WHERE kind=? AND project_key=?", (kind,key))
        self._bump(con,kind)

    @staticmethod
    def _compact_part(con, kind, key, slot):
        row = con.execute("""SELECT body_json,body_sha256 FROM registry_parts
                            WHERE kind=? AND project_key=? AND slot=?""", (kind,key,slot)).fetchone()
        if row is None:
            return None
        if _digest_text(row[0]) != row[1]:
            raise RuntimeError("registry part digest mismatch")
        return json.loads(row[0])

    def _read_part(self, con, kind, key, slot):
        body = self._compact_part(con, kind, key, slot)
        if body is None:
            return None
        ledgers = {path:(count,digest) for path,count,digest in con.execute("""SELECT path,count,refs_sha256 FROM registry_ledgers
            WHERE kind=? AND project_key=? AND slot=? ORDER BY path""", (kind,key,slot))}
        expected_paths = {}
        _split(body, ledgers=expected_paths)
        if set(ledgers) != set(expected_paths):
            raise RuntimeError("registry checkpoint ledger manifest mismatch")
        for path,(count,expected_digest) in ledgers.items():
            manifest = hashlib.sha256()
            node = body
            for token in json.loads(path):
                node = node[token]
            if not isinstance(node, list) or node:
                raise RuntimeError("registry checkpoint anchor invalid")
            for sequence, digest in con.execute("""SELECT sequence,object_digest FROM registry_checkpoint_refs
                WHERE kind=? AND project_key=? AND slot=? AND path=? ORDER BY sequence""",
                (kind,key,slot,path)):
                if sequence != len(node)+1:
                    raise RuntimeError("registry checkpoint sequence gap")
                manifest.update(digest.encode("ascii"))
                node.append(read_record(con,digest,sequence))
            if len(node) != count or manifest.hexdigest() != expected_digest:
                raise RuntimeError("registry checkpoint ledger manifest mismatch")
        return body

    def _read_project(self, con, kind, key):
        value = self._read_part(con, kind, key, -1)
        if kind == "history" and isinstance(value, dict) and isinstance(value.get("sprints"), list):
            value["sprints"] = [self._read_part(con,kind,key,slot) for slot, in con.execute(
                "SELECT slot FROM registry_parts WHERE kind=? AND project_key=? AND slot>=0 ORDER BY slot",
                (kind,key))]
        return value

    def _read_document(self, con, kind):
        row = con.execute("SELECT root_json FROM registry_documents WHERE kind=?", (kind,)).fetchone()
        if row is None:
            raise RuntimeError("registry document missing")
        root = json.loads(row[0])
        if "projects" in root:
            root["projects"] = {key: self._read_project(con,kind,key) for key, in con.execute(
                "SELECT project_key FROM registry_parts WHERE kind=? AND slot=-1 ORDER BY position",
                (kind,))}
        return root

    def read_document(self, kind):
        with self.transaction() as con:
            return self._read_document(con,kind)

    def read_config_compact(self):
        with self.transaction() as con:
            row = con.execute("SELECT root_json FROM registry_documents WHERE kind='config'").fetchone()
            if row is None:
                raise RuntimeError("registry config missing")
            root = json.loads(row[0])
            if "projects" in root:
                root["projects"] = {key:self._compact_part(con,"config",key,-1) for key, in con.execute(
                    "SELECT project_key FROM registry_parts WHERE kind='config' AND slot=-1 ORDER BY position")}
            return root

    def read_project(self, kind, key):
        with self.transaction() as con:
            return self._read_project(con,kind,key)

    def read_history_selection(self, key, *, sprint_id=None, current_only=False,
                               summarize=None, pending_id=None, skip_current=False):
        """Archive metadata, one exact sprint, or streaming lightweight summaries."""
        with self.transaction() as con:
            project = self._compact_part(con,"history",key,-1)
            if not isinstance(project,dict) or not isinstance(project.get("sprints"),list):
                return project
            if current_only or (skip_current and project.get("current_sprint_id") == sprint_id):
                return project
            if sprint_id is not None:
                # Indexed exact case; retain legacy string/whitespace matching for
                # old ID encodings on the download path.
                candidate = con.execute("""SELECT slot FROM registry_parts
                    WHERE kind='history' AND project_key=? AND slot>=0 AND sprint_id=?
                    ORDER BY slot LIMIT 1""",(key,_json(sprint_id))).fetchone()
                if candidate is None:
                    candidate = next(((slot,) for slot,sid in con.execute(
                        "SELECT slot,sprint_id FROM registry_parts WHERE kind='history' AND project_key=? AND slot>=0 ORDER BY slot",(key,))
                        if sid is not None and str(json.loads(sid) or "").strip()==str(sprint_id).strip()),None)
                if candidate is not None:
                    project["sprints"] = [self._read_part(con,"history",key,candidate[0])]
                return project
            if summarize is None:
                raise ValueError("archive selection requires summary projector")
            order = "DESC" if pending_id is not None else "ASC"
            records = []
            for slot, in con.execute("SELECT slot FROM registry_parts WHERE kind='history' AND project_key=? AND slot>=0 ORDER BY slot "+order,(key,)):
                body = self._compact_part(con,"history",key,slot)
                if not isinstance(body,dict):
                    continue
                if pending_id is not None and str(body.get("pending_sprint_id") or "").strip()!=pending_id:
                    continue
                records.append(summarize(body))
                if pending_id is not None:
                    break
            project["sprints"] = records
            return project

    def read_view(self, kind):
        if kind not in KINDS:
            raise ValueError("invalid registry document")
        with self.transaction() as con:
            row = con.execute("SELECT root_json FROM registry_documents WHERE kind=?", (kind,)).fetchone()
            if row is None:
                raise RuntimeError("registry document missing")
            root = json.loads(row[0])
            if "projects" in root:
                projects = {}
                for key, body, digest in con.execute("""SELECT p.project_key,m.body_json,m.body_sha256
                    FROM registry_parts p LEFT JOIN registry_project_metadata m
                        ON p.kind=m.kind AND p.project_key=m.project_key
                    WHERE p.kind=? AND p.slot=-1 ORDER BY p.position""", (kind,)):
                    if body is None or _digest_text(body) != digest:
                        raise RuntimeError("registry project metadata missing or corrupt")
                    projects[key] = json.loads(body)
                root["projects"] = projects
            notification_ready = kind == "config" and con.execute(
                "SELECT value FROM authority WHERE key='projection:telegram-history'").fetchone() == ("1",)
            return RegistryView(self, kind, root, self._version(con, kind), notification_ready)

    def _write_view(self, con, kind, document, *, recorded_at=None, request_list=None):
        if document.kind != kind or document.store.transaction_identity != self.transaction_identity:
            raise RuntimeError("registry scoped document belongs to another authority")
        if self._version(con, kind) != document.version:
            raise RuntimeError("registry scoped write is stale")
        if document.compact - document.compact_writes:
            raise RuntimeError("cannot write a compact read-only project")
        projects = document.get("projects", {})
        if not isinstance(projects, dict):
            raise ValueError("registry projects must be an object")
        # Do not accidentally erase fields omitted from the metadata projection.
        for key, summary in document.original.items():
            if key not in document.selected and (key not in projects or projects[key] != summary):
                raise RuntimeError("attempt to mutate an unselected project")
        root = dict(document)
        if "projects" in root:
            root["projects"] = {}
        encoded = _json(root)
        con.execute("UPDATE registry_documents SET root_json=? WHERE kind=?", (encoded,kind))
        for position, (key, value) in enumerate(projects.items()):
            if key not in document.selected and key in document.original:
                con.execute("UPDATE registry_parts SET position=? WHERE kind=? AND project_key=? AND slot=-1 AND position<>?",
                            (position,kind,key,position))
                continue
            if key in document.compact_writes:
                if kind != "config" or request_list is None:
                    raise RuntimeError("compact write needs checkpoint-aware config writer")
                self._write_compact_config(con,key,position,value,recorded_at,request_list)
                continue
            if kind == "config" and request_list is not None:
                self._append_config_checkpoint(con,key,value,recorded_at,request_list)
            body = value
            if kind == "history" and isinstance(value,dict) and isinstance(value.get("sprints"),list):
                body = dict(value)
                body["sprints"] = []
                for slot,sprint in enumerate(value["sprints"]):
                    self._write_part(con,kind,key,slot,slot,sprint)
                con.execute("DELETE FROM registry_parts WHERE kind=? AND project_key=? AND slot>=?",
                            (kind,key,len(value["sprints"])))
            elif kind == "history":
                con.execute("DELETE FROM registry_parts WHERE kind=? AND project_key=? AND slot>=0",(kind,key))
            self._write_part(con,kind,key,-1,position,body)
        for key in document.selected - projects.keys():
            con.execute("DELETE FROM registry_parts WHERE kind=? AND project_key=?", (kind,key))
            con.execute("DELETE FROM registry_project_metadata WHERE kind=? AND project_key=?", (kind,key))
        return self._bump(con,kind)

    @staticmethod
    def _refresh_view(document, version):
        document.version = version
        projects = document.get("projects",{})
        document.selected = (document.selected | (projects.keys() - document.original.keys())) & projects.keys()
        document.original = {key:deepcopy(_project_summary(document.kind,value) if key in document.selected else value)
                             for key,value in projects.items()}


    def write_document(self, kind, document):
        if isinstance(document, RegistryView):
            with self.transaction(write=True) as con:
                version = self._write_view(con,kind,document)
            self._refresh_view(document,version)
        else:
            with self.transaction(write=True) as con:
                self._write_document(con,kind,document)

    def _write_compact_config(self, con, key, position, entry, recorded_at, request_list):
        """Append the active checkpoint without hydrating historical bodies.

        Explicit compact-write callers must preserve the empty audit anchor
        copied from the old state. A deliberate sprint reset uses the full
        compatibility writer. No SQL changes are visible before commit.
        """
        old = self._compact_part(con,"config",key,-1)
        if not isinstance(old,dict) or not isinstance(entry,dict):
            raise RuntimeError("compact write requires an existing project object")
        old_state = old.get("agent_assignment")
        state = entry.get("agent_assignment")
        ledgers = {}
        _split(entry,ledgers=ledgers)
        old_manifest = con.execute("""SELECT count,refs_sha256 FROM registry_ledgers
            WHERE kind='config' AND project_key=? AND slot=-1 AND path=?""",(key,ACTIVE_LEDGER_PATH)).fetchone()
        if old_manifest is not None and ledgers.get(ACTIVE_LEDGER_PATH) != []:
            raise RuntimeError("compact write altered the active checkpoint anchor")
        if any(records for records in ledgers.values()):
            raise RuntimeError("compact write cannot replace checkpoint lists")
        if old_manifest is None:
            # First checkpoint: ordinary append writes the initial object.
            self._append_config_checkpoint(con,key,entry,recorded_at,request_list)
            self._write_part(con,"config",key,-1,position,entry)
            # Retain only an anchor for subsequent compact writes in this view.
            audit = state.get("execution_audit") if isinstance(state,dict) else None
            if isinstance(audit,dict) and isinstance(audit.get("checkpoints"),list):
                audit["checkpoints"] = []
            return
        # Verify ordered reference manifest using only fixed-size digests.
        hasher = hashlib.sha256()
        count, last = 0, None
        for sequence,digest in con.execute("""SELECT sequence,object_digest FROM registry_checkpoint_refs
            WHERE kind='config' AND project_key=? AND slot=-1 AND path=? ORDER BY sequence""",(key,ACTIVE_LEDGER_PATH)):
            count += 1
            if sequence != count:
                raise RuntimeError("registry checkpoint sequence gap")
            hasher.update(digest.encode("ascii"))
            last = digest
        if (count,hasher.hexdigest()) != old_manifest:
            raise RuntimeError("registry checkpoint ledger manifest mismatch")
        if state != old_state:
            if not isinstance(state,dict):
                raise RuntimeError("compact write removed active execution state")
            tip = read_record(con,last,count) if last else None
            archive = self._compact_part(con,"history",key,-1) or {}
            payload = checkpoint_payload({"project_id":str(entry.get("project_phone") or ""),
                "sprint_id":archive.get("current_sprint_id"),"execution":state},request_list(state)["requests"])
            snapshot_sha = _checkpoint_digest(payload)
            if tip is None or tip["snapshot_sha256"] != snapshot_sha:
                record = {"checkpoint_id":"checkpoint-"+_hash({"previous":tip["checkpoint_id"] if tip else None,
                            "snapshot":snapshot_sha})[:32],"sequence":count+1,"recorded_at":recorded_at,
                          "execution_revision":_revision(payload["execution"]),"snapshot_sha256":snapshot_sha,"snapshot":payload}
                digest = put_record(con,record,count+1)
                hasher.update(digest.encode("ascii"))
                args = ("config",key,-1,ACTIVE_LEDGER_PATH,count+1,digest)
                con.execute("INSERT INTO registry_checkpoint_refs VALUES(?,?,?,?,?,?)",args)
                con.execute("INSERT OR IGNORE INTO registry_checkpoint_occurrences VALUES(?,?,?,?,?,?)",args)
                con.execute("""UPDATE registry_ledgers SET count=?,refs_sha256=?
                    WHERE kind='config' AND project_key=? AND slot=-1 AND path=?""",
                    (count+1,hasher.hexdigest(),key,ACTIVE_LEDGER_PATH))
        self._write_part(con,"config",key,-1,position,entry,preserve={ACTIVE_LEDGER_PATH})

    def _append_config_checkpoint(self, con, key, entry, recorded_at, request_list):
        if not isinstance(entry,dict):
            return
        state = entry.get("agent_assignment")
        if not isinstance(state,dict):
            return
        old_entry = self._compact_part(con,"config",key,-1) or {}
        old_state = old_entry.get("agent_assignment")
        incoming = {}
        compact = _split(state, ("agent_assignment",), incoming)
        if compact == old_state:
            old_manifests = {path:(count,digest) for path,count,digest in con.execute(
                "SELECT path,count,refs_sha256 FROM registry_ledgers WHERE kind='config' AND project_key=? AND slot=-1",
                (key,)) if json.loads(path)[0] == "agent_assignment"}
            new_manifests = {}
            for path,records in incoming.items():
                manifest = hashlib.sha256()
                for record in records:
                    manifest.update(_digest_text(canonical(record)).encode("ascii"))
                new_manifests[path] = (len(records),manifest.hexdigest())
            if old_manifests == new_manifests:
                return
        archive = self._compact_part(con,"history",key,-1) or {}
        append_execution_checkpoint(state.setdefault("execution_audit",{}),
            {"project_id":str(entry.get("project_phone") or ""),
             "sprint_id":archive.get("current_sprint_id"),"execution":state},
            recorded_at=recorded_at,scope_requests=request_list(state)["requests"])

    def write_config(self, data, *, recorded_at, request_list):
        if isinstance(data, RegistryView):
            with self.transaction(write=True) as con:
                version = self._write_view(con,"config",data,recorded_at=recorded_at,request_list=request_list)
            self._refresh_view(data,version)
        else:
            with self.transaction(write=True) as con:
                for key,entry in data.get("projects",{}).items():
                    self._append_config_checkpoint(con,key,entry,recorded_at,request_list)
                self._write_document(con,"config",data)

    def catalog(self):
        def decode(value):
            return json.loads(value) if value is not None else None
        with self.transaction() as con:
            projects = []
            for key,phone,name in con.execute("""SELECT project_key,phone,name FROM registry_parts
                    WHERE kind='config' AND slot=-1 ORDER BY position"""):
                project_id = str(decode(phone) or "")
                if not project_id:
                    continue
                sprints = [{"sprint_id":decode(sid),"title":decode(title),"status":decode(status)}
                    for sid,title,status in con.execute("""SELECT sprint_id,title,status FROM registry_parts
                        WHERE kind='history' AND project_key=? AND slot>=0 ORDER BY slot""",(key,))]
                projects.append({"project_id":project_id,"name":decode(name) or project_id,"sprints":sprints})
            return projects


def configured_registry(config_path, history_path, pending_path=None):
    """Fail closed if a migrated root starts without its exact authority."""
    marker = Path(config_path).parent / MARKER
    setting = os.environ.get(REGISTRY_ENV, "").strip()
    postgres = os.environ.get(POSTGRES_ENV, "").strip()
    if postgres or (marker.is_file() and json.loads(marker.read_text(encoding="utf-8")).get("format") == "registry-postgres-v1"):
        from .postgres_registry import configured_postgres
        if setting:
            raise RuntimeError("configure exactly one registry authority")
        return configured_postgres(marker, postgres, config_path, history_path, pending_path)
    if not marker.exists() and not setting:
        return None
    if not setting or not Path(setting).is_absolute() or not marker.is_file():
        raise RuntimeError("registry authority configuration required")
    with marker.open("r", encoding="utf-8") as file:
        expected = json.load(file)
    store = RegistryStore(setting)
    if expected != {"format":"registry-v1","database":str(store.path)}:
        raise RuntimeError("registry authority marker mismatch")
    store.check_authority(config_path,history_path,pending_path)
    return store


def source_identity(config_path, history_path, pending_path=None):
    if pending_path is None:
        pending_path = Path(config_path).parent / "pending_project_sprints.json"
    return [_identity(config_path), _identity(history_path), _identity(pending_path)]
