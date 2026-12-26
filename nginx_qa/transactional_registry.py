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

from .checkpoint_store import canonical, install_checkpoint_schema, put_record, read_record
from .execution_observability import append_execution_checkpoint

REGISTRY_ENV = "NGINX_QA_REGISTRY_SQLITE"
MARKER = ".nginx-qa-registry-authority.json"
KINDS = ("config", "history", "pending")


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


class RegistryStore:
    def __init__(self, path):
        self.path = Path(path).resolve()

    def connect(self, *, create=False):
        if not create and not self.path.is_file():
            raise RuntimeError("authoritative registry database missing")
        con = sqlite3.connect(self.path, isolation_level=None, timeout=30)
        con.execute("PRAGMA foreign_keys=ON")
        con.execute("PRAGMA synchronous=FULL")
        con.execute("PRAGMA cache_size=-8192")
        return con

    @contextmanager
    def transaction(self, *, write=False, create=False):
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

    def _write_part(self, con, kind, key, slot, position, value):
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
        paths = {r[0] for r in con.execute("""
            SELECT path FROM registry_ledgers WHERE kind=? AND project_key=? AND slot=?
        """, (kind,key,slot))}
        for path, records in ledgers.items():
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
                    WHERE object_digest<>excluded.object_digest""",
                    (kind,key,slot,path,sequence,digest))
            con.execute("""DELETE FROM registry_checkpoint_refs
                WHERE kind=? AND project_key=? AND slot=? AND path=? AND sequence>?""",
                (kind,key,slot,path,len(records)))
            con.execute("""INSERT INTO registry_ledgers VALUES(?,?,?,?,?,?)
                ON CONFLICT(kind,project_key,slot,path) DO UPDATE SET count=excluded.count,refs_sha256=excluded.refs_sha256
                WHERE count<>excluded.count OR refs_sha256<>excluded.refs_sha256""",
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
            ON CONFLICT(kind) DO UPDATE SET root_json=excluded.root_json WHERE root_json<>excluded.root_json""",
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

    def write_document(self, kind, document):
        with self.transaction(write=True) as con:
            self._write_document(con,kind,document)

    def write_config(self, data, *, recorded_at, request_list):
        """Preserve the legacy checkpoint-on-mutation rule in one DB commit.

        Compare each prior project independently instead of loading the whole
        prior registry plus history. Existing callers still supply full dicts.
        """
        with self.transaction(write=True) as con:
            for key, entry in data.get("projects", {}).items():
                state = entry.get("agent_assignment")
                if not isinstance(state,dict):
                    continue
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
                        continue
                archive = self._compact_part(con,"history",key,-1) or {}
                append_execution_checkpoint(state.setdefault("execution_audit",{}),
                    {"project_id":str(entry.get("project_phone") or ""),
                     "sprint_id":archive.get("current_sprint_id"),"execution":state},
                    recorded_at=recorded_at,scope_requests=request_list(state)["requests"])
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
