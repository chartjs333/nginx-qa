"""Offline-only migration. Never modifies inputs or starts the service."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path

from nginx_qa.transactional_registry import MARKER, RegistryStore, source_identity, _json
from nginx_qa.runtime_sqlite import QUEUE_NAMES, RuntimeStore, runtime_sources, _decoded, _encoded


def digest(path):
    if not path.exists():
        return None
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate legacy JSON key")
        result[key] = value
    return result


def invalid(_):
    raise ValueError("nonfinite legacy JSON value")


DECODER = json.JSONDecoder(object_pairs_hook=unique, parse_constant=invalid)


def strict_load(path, default):
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as file:
        value = json.load(file, object_pairs_hook=unique, parse_constant=invalid)
    if not isinstance(value, dict):
        raise ValueError("invalid legacy JSON object")
    return value


class ObjectStream:
    """Strict JSON object reader. Retains one value, never the whole document.

    Values may be large; refill exponentially when the current value spans
    blocks, so invalid/incomplete tokens never silently become valid prefixes.
    """
    def __init__(self, file):
        self.file = file
        self.buffer = ""
        self.pos = 0
        self.eof = False

    def refill(self, count=65536):
        self.buffer = self.buffer[self.pos:]
        self.pos = 0
        chunk = self.file.read(count)
        self.buffer += chunk
        self.eof = not chunk

    def peek(self):
        while True:
            while self.pos < len(self.buffer) and self.buffer[self.pos] in " \r\n\t":
                self.pos += 1
            if self.pos < len(self.buffer):
                return self.buffer[self.pos]
            if self.eof:
                return ""
            self.refill()

    def consume(self, char):
        if self.peek() != char:
            raise ValueError("invalid legacy JSON object delimiter")
        self.pos += 1

    def value(self):
        if not self.peek():
            raise ValueError("truncated legacy JSON value")
        # Compact away consumed bytes before a large value grows.
        self.buffer = self.buffer[self.pos:]
        self.pos = 0
        amount = 65536
        while True:
            try:
                value, end = DECODER.raw_decode(self.buffer)
                if end < len(self.buffer) and self.buffer[end] in ",]} \r\n\t":
                    self.buffer = self.buffer[end:]
                    self.pos = 0
                    return value
                if self.eof and end == len(self.buffer):
                    self.pos = end
                    return value
            except json.JSONDecodeError:
                if self.eof:
                    raise
            if self.eof:
                raise ValueError("invalid legacy JSON value")
            self.refill(amount)
            amount *= 2

    def object_keys(self):
        self.consume("{")
        if self.peek() == "}":
            self.consume("}")
            return
        seen = set()
        while True:
            if self.peek() != '"':
                raise ValueError("legacy JSON object key must be text")
            # Decode key directly: its following colon is a valid delimiter.
            key = self.string_key()
            if key in seen:
                raise ValueError("duplicate legacy JSON key")
            seen.add(key)
            self.consume(":")
            yield key
            token = self.peek()
            if token == "}":
                self.consume("}")
                break
            self.consume(",")

    def array_values(self):
        self.consume("[")
        if self.peek()=="]":
            self.consume("]")
            return
        while True:
            yield self.value()
            if self.peek()=="]":
                self.consume("]")
                return
            self.consume(",")

    def string_key(self):
        self.buffer = self.buffer[self.pos:]
        self.pos = 0
        while True:
            try:
                key, end = DECODER.raw_decode(self.buffer)
                if not isinstance(key, str):
                    raise ValueError("legacy JSON object key must be text")
                self.pos = end
                return key
            except json.JSONDecodeError:
                if self.eof:
                    raise
                self.refill()


def logical_digest(value):
    h = hashlib.sha256()
    encoder = json.JSONEncoder(ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",",":"))
    for part in encoder.iterencode(value):
        h.update(part.encode("utf-8"))
    return h.hexdigest()


def import_registry_document(store, con, kind, path):
    if not path.exists():
        root = {} if kind == "config" else {"schema_version":1,"projects":{}}
    else:
        root = {}
        with path.open("r", encoding="utf-8") as file:
            parser = ObjectStream(file)
            for key in parser.object_keys():
                if key != "projects":
                    root[key] = parser.value()
                    continue
                root[key] = {}
                for position, project_key in enumerate(parser.object_keys()):
                    project = parser.value()
                    expected = logical_digest(project)
                    body = project
                    if kind == "history" and isinstance(project, dict) and isinstance(project.get("sprints"), list):
                        body = dict(project)
                        body["sprints"] = []
                        for slot, sprint in enumerate(project["sprints"]):
                            store._write_part(con,kind,project_key,slot,slot,sprint)
                    store._write_part(con,kind,project_key,-1,position,body)
                    del project, body
                    if logical_digest(store._read_project(con,kind,project_key)) != expected:
                        raise RuntimeError("registry migration project round-trip mismatch")
            if parser.peek():
                raise ValueError("trailing legacy JSON content")
        if kind != "config" and "projects" not in root:
            raise ValueError("legacy registry missing projects")
        if kind != "config":
            root.setdefault("schema_version",1)
    con.execute("INSERT INTO registry_documents VALUES(?,?)", (kind,_json(root)))
    store._bump(con,kind)


def runtime_paths(root):
    history = root / "conversation_log.jsonl"
    scheduled = root / "runtime_state" / "scheduled_tasks.json"
    queues = {name:root / "runtime_state" / "queues" / f"{name}.json" for name in QUEUE_NAMES}
    unexpected = set((root / "runtime_state" / "queues").glob("*.json")) - set(queues.values())
    if unexpected:
        raise ValueError("unknown persisted queue file; migration cannot omit it")
    return history, queues, scheduled


def import_runtime(store, con, root):
    # Import only the validators/index normalization; importing main never
    # starts the ASGI application or executes its lifespan.
    import main as app
    if set(app.QUEUE_DEFINITIONS) != set(QUEUE_NAMES):
        raise RuntimeError("runtime queue definitions differ from migration schema")
    history, queues, scheduled = runtime_paths(root)
    identities = runtime_sources(history,queues,scheduled)
    paths = [history,scheduled,*[queues[name] for name in sorted(queues)]]
    hashes = [digest(path) for path in paths]
    RuntimeStore.install(con)
    # Stream legacy queues and tasks one record at a time. Schema fields
    # may occur after the arrays, so validate metadata before committing.
    def import_array(path,field,consume,expected_header):
        if not path.exists():
            return
        with path.open("r",encoding="utf-8") as file:
            parser=ObjectStream(file);header={};found=False
            for key in parser.object_keys():
                if key==field:
                    found=True
                    for index,value in enumerate(parser.array_values()):
                        consume(index,value)
                else:
                    header[key]=parser.value()
            if parser.peek() or not found or any(header.get(k)!=v for k,v in expected_header.items()):
                raise ValueError("invalid legacy runtime schema")

    for name,path in queues.items():
        def queue_row(pos,value):
            item=app.validate_persisted_queue_item(value,name)
            body,sha=_encoded(item)
            con.execute("INSERT INTO runtime_queue_items VALUES(?,?,?,?)",(name,pos,body,sha))
            row=con.execute("SELECT body_json,body_sha256 FROM runtime_queue_items WHERE queue=? AND position=?",(name,pos)).fetchone()
            if _decoded(*row)!=item:
                raise RuntimeError("queue migration round-trip mismatch")
        import_array(path,"items",queue_row,{"schema_version":app.RUNTIME_STATE_SCHEMA_VERSION,"queue":name})
    def task_row(_,value):
        task=app.validate_persisted_scheduled_task(value)
        body,sha=_encoded(task);key=task["id"]
        if con.execute("SELECT 1 FROM runtime_scheduled_tasks WHERE task_id=?",(key,)).fetchone():
            raise ValueError("duplicate scheduled task id")
        con.execute("INSERT INTO runtime_scheduled_tasks VALUES(?,?,?)",(key,body,sha))
        if _decoded(*con.execute("SELECT body_json,body_sha256 FROM runtime_scheduled_tasks WHERE task_id=?",(key,)).fetchone())!=task:
            raise RuntimeError("scheduled task migration round-trip mismatch")
    import_array(scheduled,"tasks",task_row,{"schema_version":app.RUNTIME_STATE_SCHEMA_VERSION})
    count = 0
    expected = hashlib.sha256()
    if history.exists():
        with history.open("r",encoding="utf-8") as file:
            for sequence,line in enumerate(file,1):
                if not line.strip():
                    continue
                record = DECODER.decode(line)
                if not isinstance(record,dict):
                    raise ValueError("legacy history record must be an object")
                RuntimeStore.append_history_in(con,record,app.runtime_history_indexes(record),sequence=sequence)
                expected.update(logical_digest(record).encode("ascii"))
                expected.update(str(sequence).encode("ascii")+b"\n")
                count += 1
    actual = hashlib.sha256()
    for sequence,body,d in con.execute("SELECT sequence,body_json,body_sha256 FROM runtime_history ORDER BY sequence"):
        actual.update(logical_digest(_decoded(body,d)).encode("ascii"))
        actual.update(str(sequence).encode("ascii")+b"\n")
    if expected.digest() != actual.digest() or count != con.execute("SELECT count(*) FROM runtime_history").fetchone()[0]:
        raise RuntimeError("history migration round-trip mismatch")
    if runtime_paths(root) != (history,queues,scheduled) or identities != runtime_sources(history,queues,scheduled) or hashes != [digest(path) for path in paths]:
        raise RuntimeError("legacy runtime files changed during offline migration")
    con.execute("INSERT INTO authority VALUES('runtime_sources',?)",(_json(identities),))
    con.execute("INSERT INTO authority VALUES('runtime_ready','1')")
    return hashes, count


def migrate(root, database, *, activate=False, upgrade_runtime=False, upgrade_paged=False, upgrade_deliveries=False, upgrade_required_ack=False):
    root, database = Path(root).resolve(), Path(database).resolve()
    config, history = root / "port_git_map.json", root / "project_sprints.json"
    pending = root / "pending_project_sprints.json"
    marker = root / MARKER
    runtime_history, queue_paths, scheduled = runtime_paths(root)
    if database in {config,history,pending,marker,runtime_history,scheduled,*queue_paths.values()}:
        raise ValueError("database must be separate from legacy sources")
    if not config.is_file():
        raise FileNotFoundError("offline root must contain port_git_map.json")
    identity_before = source_identity(config,history,pending)
    hashes_before = [digest(config),digest(history),digest(pending)]
    store = RegistryStore(database)
    if sum((upgrade_paged,upgrade_runtime,upgrade_deliveries,upgrade_required_ack)) > 1:
        raise ValueError("choose one upgrade mode")
    if upgrade_paged or upgrade_deliveries or upgrade_required_ack:
        if activate or upgrade_runtime:
            raise ValueError("paged upgrade is independent and uses the existing marker")
        if not marker.is_file() or strict_load(marker,{}) != {"format":"registry-v1","database":str(store.path)}:
            raise RuntimeError("existing registry authority marker required")
        store.check_authority(config,history,pending)
        with store.transaction(write=True) as con:
            values = dict(con.execute("SELECT key,value FROM authority WHERE key LIKE 'runtime_%'"))
            if values.get("runtime_ready") != ("3" if upgrade_required_ack else "2" if upgrade_deliveries else "1"):
                raise RuntimeError("incorrect runtime schema version for offline upgrade")
            if json.loads(values["runtime_sources"]) != runtime_sources(runtime_history,queue_paths,scheduled):
                raise RuntimeError("legacy runtime sources changed after migration")
            if upgrade_paged:
                RuntimeStore.upgrade_paged_in(con)
            if not upgrade_required_ack:
                RuntimeStore.upgrade_delivery_in(con)
            RuntimeStore.upgrade_required_ack_in(con)
            if json.loads(values["runtime_sources"]) != runtime_sources(runtime_history,queue_paths,scheduled):
                raise RuntimeError("legacy runtime sources changed during upgrade")
            if source_identity(config,history,pending) != identity_before or hashes_before != [digest(config),digest(history),digest(pending)]:
                raise RuntimeError("legacy registry sources changed during upgrade")
            count = con.execute("SELECT count(*) FROM runtime_history").fetchone()[0]
            runtime_hashes = [digest(path) for path in [runtime_history,scheduled,*[queue_paths[name] for name in sorted(queue_paths)]]]
    elif upgrade_runtime:
        if activate:
            raise ValueError("upgrade uses the existing authority marker")
        if not marker.is_file() or strict_load(marker,{}) != {"format":"registry-v1","database":str(store.path)}:
            raise RuntimeError("existing registry authority marker required")
        store.check_authority(config,history,pending)
        with store.transaction(write=True) as con:
            if con.execute("SELECT 1 FROM authority WHERE key='runtime_ready'").fetchone():
                raise RuntimeError("runtime migration already completed")
            store.install_views(con)
            runtime_hashes,count = import_runtime(store,con,root)
            RuntimeStore.upgrade_paged_in(con)
            RuntimeStore.upgrade_delivery_in(con)
            RuntimeStore.upgrade_required_ack_in(con)
            if source_identity(config,history,pending) != identity_before or hashes_before != [digest(config),digest(history),digest(pending)]:
                raise RuntimeError("legacy registry sources changed during upgrade")
    else:
        if marker.exists():
            raise FileExistsError("authority marker already exists")
        fd = os.open(store.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        os.close(fd)
        with closing(store.connect()) as con:
            con.execute("PRAGMA journal_mode=WAL")
        with store.transaction(write=True) as con:
            store._install(con)
            store.install_views(con)
            for kind,path in (("config",config),("history",history),("pending",pending)):
                import_registry_document(store,con,kind,path)
            runtime_hashes,count = import_runtime(store,con,root)
            RuntimeStore.upgrade_paged_in(con)
            RuntimeStore.upgrade_delivery_in(con)
            RuntimeStore.upgrade_required_ack_in(con)
            if source_identity(config,history,pending) != identity_before or hashes_before != [digest(config),digest(history),digest(pending)]:
                raise RuntimeError("legacy registry files changed during migration")
            con.execute("INSERT INTO authority VALUES('sources',?)",(_json(identity_before),))
            con.execute("INSERT INTO authority VALUES('format','registry-v1')")
            con.execute("INSERT INTO authority VALUES('ready','1')")
    store.check_authority(config,history,pending)
    RuntimeStore(store).check_authority(runtime_history,queue_paths,scheduled)
    if activate:
        with marker.open("x",encoding="utf-8") as file:
            json.dump({"format":"registry-v1","database":str(store.path)},file)
            file.flush()
            os.fsync(file.fileno())
    return {"database":str(store.path),"source_sha256":hashes_before,
            "runtime_source_sha256":runtime_hashes,"history_records":count,
            "round_trip_verified":True,"marker_created":activate,"runtime_upgraded":upgrade_runtime,"paged_upgraded":upgrade_paged,"deliveries_upgraded":upgrade_deliveries,"required_ack_upgraded":upgrade_required_ack,
            "legacy_files_untouched":True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root",type=Path,required=True,help="offline copied registry root")
    parser.add_argument("--database",type=Path,required=True,help="new DB or existing qualified DB for upgrade")
    parser.add_argument("--confirm-offline",action="store_true",required=True,
                        help="confirm every writer is stopped and verified backups exist")
    parser.add_argument("--activate",action="store_true",help="create authority marker in offline root")
    parser.add_argument("--upgrade-runtime",action="store_true",help="extend an existing v1 DB without replaying legacy registry")
    parser.add_argument("--upgrade-paged",action="store_true",help="upgrade authoritative runtime v1 rows without replaying legacy files")
    parser.add_argument("--upgrade-deliveries",action="store_true",help="upgrade runtime v2 to v3 without replaying legacy files")
    parser.add_argument("--upgrade-required-ack",action="store_true",help="offline runtime v3 to v4 mandatory ACK upgrade")
    args=parser.parse_args()
    print(json.dumps(migrate(args.root,args.database,activate=args.activate,upgrade_runtime=args.upgrade_runtime,upgrade_paged=args.upgrade_paged,upgrade_deliveries=args.upgrade_deliveries,upgrade_required_ack=args.upgrade_required_ack),indent=2))


if __name__ == "__main__":
    main()
