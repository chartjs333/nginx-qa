"""Server Edition lifecycle, offline migration, backup and restore.

All application/relay processes hold a shared kernel lock on the dedicated
volume; destructive or snapshot operations require its exclusive lock.
PostgreSQL remains the only live registry authority.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.parse import quote

from docker_bootstrap import MUTABLE_BINDINGS, state_root
from nginx_qa.postgres_registry import FORMAT, SCHEMA_ENV, PostgresRegistry
from nginx_qa.redis_wakeup import URL_ENV
from nginx_qa import managed_v3_backup
from nginx_qa.runtime_sqlite import RuntimeStore, runtime_sources
from nginx_qa.transactional_registry import (
    MARKER, POSTGRES_ENV, REGISTRY_ENV, configured_registry, source_identity, _json,
)
from tools.migrate_registry_sqlite import migrate as migrate_sqlite, runtime_paths
from tools.migrate_registry_postgres import migrate as migrate_postgres

SCHEMA = "nginx_qa_registry"
LOCK = ".server-operation.lock"
BACKUP_VERSION = 2
DB_NAME = "nginxqa"
DB_ROLE = "nginxqa"
BACKUP_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}\Z")


def configure_environment():
    from psycopg.conninfo import make_conninfo

    password = os.environ["NGINX_QA_DB_PASSWORD"]
    redis_password = os.environ["NGINX_QA_REDIS_PASSWORD"]
    if len(password) < 16 or len(redis_password) < 16:
        raise RuntimeError("Server Edition passwords must be at least 16 characters")
    os.environ.pop(REGISTRY_ENV, None)
    os.environ[POSTGRES_ENV] = make_conninfo(
        host="postgres", port=5432, dbname=DB_NAME, user=DB_ROLE, password=password,
    )
    os.environ[SCHEMA_ENV] = SCHEMA
    os.environ[URL_ENV] = "redis://:" + quote(redis_password, safe="") + "@redis:6379/0"
    os.environ["NGINX_QA_REQUIRE_QUEUE_ACK"] = "1"


def bind_application(root):
    configure_environment()
    os.environ["NGINX_QA_PROMPT_ROOT"] = str(root / "prompts")
    import main as application
    for name, filename in MUTABLE_BINDINGS.items():
        setattr(application, name, root / "legacy" / filename)
    return application


def marker_path(root):
    return root / "legacy" / MARKER


def checked_store(root):
    legacy = root / "legacy"
    if marker_path(root).is_symlink() or legacy.is_symlink() or (root / "prompts").is_symlink():
        raise RuntimeError("Server state must not contain aliased roots or marker")
    store = configured_registry(legacy / "port_git_map.json", legacy / "project_sprints.json")
    if not isinstance(store, PostgresRegistry):
        raise RuntimeError("Server Edition requires PostgreSQL authority")
    RuntimeStore(store).check_authority(*runtime_paths(legacy))
    return store


@contextmanager
def operation_lock(root, *, exclusive, inheritable=False):
    fd = os.open(root / LOCK, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
            fcntl.flock(fd, mode | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Server state is in use; stop all app replicas and the Redis relay first") from None
        os.set_inheritable(fd, inheritable)
        yield
    finally:
        os.close(fd)


def require_empty(root):
    if any(p.name != LOCK for p in root.iterdir()):
        raise RuntimeError("Nonempty Server volume without a qualified authority; refusing to overwrite")
    import psycopg
    with psycopg.connect(os.environ[POSTGRES_ENV], connect_timeout=5) as con:
        if con.execute("SELECT 1 FROM pg_namespace WHERE nspname=%s", (SCHEMA,)).fetchone():
            raise RuntimeError("PostgreSQL target schema already exists; refusing to overwrite")


def sha256(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def fingerprint(path):
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode):
        raise RuntimeError(f"Not a regular file: {path.name}")
    return {"size": st.st_size, "sha256": sha256(path)}


def safe_tree(root):
    """Return regular files relative to root; never follow aliases."""
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError(f"Not a canonical directory: {root.name}")
    result = {}
    def fail(error):
        raise error
    for current, directories, files in os.walk(root, followlinks=False, onerror=fail):
        current = Path(current)
        for name in directories:
            if (current / name).is_symlink():
                raise RuntimeError("Symbolic link in state tree")
        for name in files:
            path = current / name
            result[path.relative_to(root).as_posix()] = fingerprint(path)
    return dict(sorted(result.items()))


def copy_regular(source, target):
    before = fingerprint(source)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    if fingerprint(source) != before or fingerprint(target) != before:
        raise RuntimeError("Legacy input changed during copy")
    return before


def copy_tree(source, target):
    expected = safe_tree(source)
    target.mkdir(parents=True, exist_ok=False)
    for relative in expected:
        copy_regular(source / relative, target / relative)
    # Preserve empty directories as well as files.
    for current, dirs, _ in os.walk(source, followlinks=False):
        for name in dirs:
            path = Path(current) / name
            if path.is_symlink():
                raise RuntimeError("Symbolic link in source tree")
            (target / path.relative_to(source)).mkdir(parents=True, exist_ok=True)
    if safe_tree(source) != expected or safe_tree(target) != expected:
        raise RuntimeError("Legacy directory changed during copy")
    return expected


def prepare_legacy(root, source=None):
    legacy = root / "legacy"
    legacy.mkdir(mode=0o700)
    (root / "prompts").mkdir(mode=0o700)
    (legacy / "runtime_state").mkdir(mode=0o700)
    copied = {}
    if source is None:
        with (legacy / "port_git_map.json").open("x", encoding="utf-8") as file:
            json.dump({"projects": {}, "phone_git_contexts": {}}, file)
    else:
        for filename in MUTABLE_BINDINGS.values():
            path = source / filename
            if not os.path.lexists(path):
                continue
            if filename in {"attachments", "screenshot_folders", "evidence_folders"}:
                copied[filename] = copy_tree(path, legacy / filename)
            else:
                copied[filename] = copy_regular(path, legacy / filename)
        runtime = source / "runtime_state"
        if runtime.is_symlink() or (runtime.exists() and not runtime.is_dir()):
            raise RuntimeError("Aliased runtime state")
        if os.path.lexists(runtime / "scheduled_tasks.json"):
            copied["runtime_state/scheduled_tasks.json"] = copy_regular(
                runtime / "scheduled_tasks.json", legacy / "runtime_state/scheduled_tasks.json")
        if os.path.lexists(runtime / "queues"):
            copied["runtime_state/queues"] = copy_tree(
                runtime / "queues", legacy / "runtime_state/queues")
    # Host-specific legacy prompt settings cannot be reused inside a container.
    settings = {
        "directory_template": str(root / "prompts" / "{repository}"),
        "agent_latest_file_template": str(root / "prompts" / "{repository}_{agent_phone}-latest.prompt"),
    }
    with (legacy / "runtime_state" / "sequential-prompt-settings.json").open("x", encoding="utf-8") as file:
        json.dump(settings, file)
    return copied


def init_new(root, source=None):
    require_empty(root)
    if source is not None:
        source = Path(source)
        if (not source.is_absolute() or source.resolve() != source or not source.is_dir()
                or source == root or root in source.parents or source in root.parents):
            raise RuntimeError("Import source must be a separate canonical offline directory")
        if os.path.lexists(source / MARKER):
            raise RuntimeError("Source already has an authority marker; legacy JSON may be stale")
        fingerprint(source / "port_git_map.json")
    copied = prepare_legacy(root, source)
    legacy = root / "legacy"
    intermediate = root / "registry.sqlite3"
    bind_application(root)
    migration = migrate_sqlite(legacy, intermediate, activate=True)
    result = migrate_postgres(legacy, intermediate, os.environ[POSTGRES_ENV], SCHEMA)
    checked_store(root)
    # Keep the pre-cutover SQLite snapshot. It is never a fallback authority.
    report = {"imported": source is not None, "copied": copied,
              "source_bytes": (legacy / "port_git_map.json").stat().st_size,
              "sqlite": migration, "postgres": result}
    with (root / "import-report.json").open("x", encoding="utf-8") as file:
        json.dump(report, file, indent=2)
    return report


def initialize(root):
    if marker_path(root).is_file():
        with operation_lock(root, exclusive=False):
            checked_store(root)
            return {"already_initialized": True}
    with operation_lock(root, exclusive=True):
        if marker_path(root).is_file():
            checked_store(root)
            return {"already_initialized": True}
        return init_new(root)


def backup_path(name):
    if not BACKUP_NAME.fullmatch(name) or name in {".", ".."}:
        raise ValueError("Backup name must be a simple filename")
    return Path("/backups") / (name + ".tar.gz")


def pg_tool(name, args):
    env = dict(os.environ, PGHOST="postgres", PGPORT="5432", PGDATABASE=DB_NAME,
               PGUSER=DB_ROLE, PGPASSWORD=os.environ["NGINX_QA_DB_PASSWORD"],
               PGCONNECT_TIMEOUT="5", LD_LIBRARY_PATH="/opt/pg-tools/lib")
    # Do not place passwords in argv or logs.
    subprocess.run([f"/opt/pg-tools/bin/{name}", "--no-password", *args],
                   env=env, check=True)


def authority_values(store):
    with store.transaction() as con:
        return dict(con.execute("SELECT key,value FROM authority"))


def state_inventory(root):
    result = {}
    for dirname in ("legacy", "prompts"):
        for path, value in safe_tree(root / dirname).items():
            result[f"{dirname}/{path}"] = value
    if (root / "managed").exists():
        for path, value in safe_tree(root / "managed").items():
            result[f"managed/{path}"] = value
    return result


def create_backup(root, name):
    target = backup_path(name)
    if target.exists():
        raise FileExistsError("Backup already exists; choose another name")
    store = checked_store(root)
    before = authority_values(store)
    inventory = state_inventory(root)
    with tempfile.TemporaryDirectory(prefix=".backup-", dir=target.parent) as temporary:
        temp = Path(temporary)
        with managed_v3_backup.snapshot(managed_v3_backup.configured_paths(), temp / "managed") as has_managed:
            dump = temp / "registry.dump"
            pg_tool("pg_dump", ["--format=custom", "--no-owner", "--no-acl",
                                "--schema", SCHEMA, "--file", str(dump)])
            if state_inventory(root) != inventory or authority_values(store) != before:
                raise RuntimeError("State changed during backup")
            manifest = {"version": BACKUP_VERSION, "schema": SCHEMA,
                        "authority_id": store.authority_id, "sources": before["sources"],
                        "runtime_sources": before["runtime_sources"],
                        "files": {**inventory, **({"managed/" + k: v for k, v in safe_tree(temp / "managed").items()} if has_managed else {}), "registry.dump": fingerprint(dump)}}
            manifest_path = temp / "manifest.json"
            manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            archive = temp / "backup.tar.gz"
            with tarfile.open(archive, "w:gz", compresslevel=3) as tar:
                tar.add(manifest_path, arcname="manifest.json", recursive=False)
                tar.add(dump, arcname="registry.dump", recursive=False)
                for dirname in ("legacy", "prompts"):
                    tar.add(root / dirname, arcname=dirname)
                if has_managed:
                    tar.add(temp / "managed", arcname="managed")
            if state_inventory(root) != inventory:
                raise RuntimeError("State changed while archiving")
            with archive.open("rb") as file:
                os.fsync(file.fileno())
            # No overwrite, even if an operator created the name concurrently.
            os.link(archive, target)
    return {"backup": target.name, "bytes": target.stat().st_size, "sha256": sha256(target)}


def extract_verified(archive, target):
    """Reject path traversal, aliases, duplicates and unexpected files."""
    members = set()
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar:
            path = PurePosixPath(member.name)
            if (path.is_absolute() or ".." in path.parts or not path.parts
                    or path.as_posix() != member.name or member.name in members
                    or path.parts[0] not in {"legacy", "prompts", "manifest.json", "registry.dump", "managed"}
                    or (path.parts[0] in {"manifest.json", "registry.dump"} and
                        (len(path.parts) != 1 or not member.isfile()))
                    or not (member.isfile() or member.isdir())):
                raise RuntimeError("Unsafe or unexpected backup member")
            members.add(member.name)
            tar.extract(member, target, filter="data")
    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    if (set(manifest) != {"version", "schema", "authority_id", "sources", "runtime_sources", "files"}
            or manifest["version"] not in (1, BACKUP_VERSION) or manifest["schema"] != SCHEMA):
        raise RuntimeError("Unsupported backup manifest")
    actual = {**state_inventory(target), "registry.dump": fingerprint(target / "registry.dump")}
    if actual != manifest["files"]:
        raise RuntimeError("Backup file checksum or inventory mismatch")
    if (target / "managed").exists():
        if manifest["version"] != BACKUP_VERSION:
            raise RuntimeError("managed payload requires backup format v2")
        managed = target / "managed"
        if {p.name for p in managed.iterdir()} != {managed_v3_backup.DB_NAME, "artifacts"}:
            raise RuntimeError("unexpected managed backup members")
        managed_v3_backup.validate_snapshot(managed / managed_v3_backup.DB_NAME, managed / "artifacts")
    expected_marker = {"format": FORMAT, "schema": SCHEMA, "authority_id": manifest["authority_id"]}
    if json.loads(marker_path(target).read_text(encoding="utf-8")) != expected_marker:
        raise RuntimeError("Backup authority marker mismatch")
    return manifest, expected_marker


def restore_backup(root, archive):
    require_empty(root)
    with tempfile.TemporaryDirectory(prefix=".restore-", dir="/backups") as temp:
        staging = Path(temp)
        manifest, marker = extract_verified(archive, staging)
        managed_paths = managed_v3_backup.configured_paths()
        if (staging / "managed").exists():
            managed_v3_backup.check_restore_destination(managed_paths)
        elif managed_paths:
            managed_v3_backup.check_restore_destination(managed_paths)
        pg_tool("pg_restore", ["--exit-on-error", "--single-transaction", "--no-owner",
                               "--no-acl", "--dbname", DB_NAME, str(staging / "registry.dump")])
        # Never publish the marker until the restored database and state agree.
        (staging / "legacy" / MARKER).unlink()
        copy_tree(staging / "legacy", root / "legacy")
        copy_tree(staging / "prompts", root / "prompts")
        store = PostgresRegistry(marker_path(root), os.environ[POSTGRES_ENV],
                                 SCHEMA, manifest["authority_id"])
        legacy = root / "legacy"
        config, history, pending = (legacy / name for name in
                                    ("port_git_map.json", "project_sprints.json", "pending_project_sprints.json"))
        paths = runtime_paths(legacy)
        # Restore to a new filesystem changes inode and ctime. Rebind only
        # these identities, only after verifying the backup bytes and the
        # exact recorded authority. All application data is left unchanged.
        with store.transaction(write=True) as con:
            values = dict(con.execute("SELECT key,value FROM authority"))
            expected = {"postgres_authority_id": store.authority_id, "format": "registry-v1",
                        "ready": "1", "runtime_ready": "4", "sources": manifest["sources"],
                        "runtime_sources": manifest["runtime_sources"]}
            if any(values.get(key) != value for key, value in expected.items()):
                raise RuntimeError("Restored database does not match the backup authority")
            con.execute("UPDATE authority SET value=? WHERE key='sources'",
                        (_json(source_identity(config, history, pending)),))
            con.execute("UPDATE authority SET value=? WHERE key='runtime_sources'",
                        (_json(runtime_sources(*paths)),))
        store.check_authority(config, history, pending)
        RuntimeStore(store).check_authority(*paths)
        if (staging / "managed").exists():
            managed_v3_backup.restore_snapshot(staging / "managed", managed_paths)
        with marker_path(root).open("x", encoding="utf-8") as file:
            json.dump(marker, file)
            file.flush()
            os.fsync(file.fileno())
        checked_store(root)
    return {"restored": True, "authority_id": store.authority_id}


def status(root):
    store = checked_store(root)
    with store.transaction() as con:
        count = con.execute("SELECT count(*) FROM registry_project_metadata WHERE kind='config'").fetchone()[0]
        queues = dict(con.execute("SELECT queue,item_count FROM runtime_queue_counters ORDER BY queue"))
    return {"authority_id": store.authority_id, "schema": store.schema, "projects": count,
            "source_bytes": (root / "legacy" / "port_git_map.json").stat().st_size,
            "queues": queues}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    for command in ("init", "serve", "relay", "metrics", "status"):
        sub.add_parser(command)
    import_parser = sub.add_parser("import")
    import_parser.add_argument("--source", type=Path, required=True)
    import_parser.add_argument("--writers-stopped", action="store_true", required=True)
    backup_parser = sub.add_parser("backup")
    backup_parser.add_argument("--name", default=time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()))
    restore_parser = sub.add_parser("restore")
    restore_parser.add_argument("--archive", type=Path, required=True)
    restore_parser.add_argument("--confirm-empty", action="store_true", required=True)
    export_parser = sub.add_parser("export")
    export_parser.add_argument("name")
    args = parser.parse_args()
    if args.operation == "export":
        with backup_path(args.name).open("rb") as file:
            shutil.copyfileobj(file, sys.stdout.buffer)
        return
    configure_environment()
    root = state_root()
    if args.operation == "init":
        result = initialize(root)
    elif args.operation == "import":
        with operation_lock(root, exclusive=True):
            result = init_new(root, args.source)
    elif args.operation == "backup":
        with operation_lock(root, exclusive=True):
            result = create_backup(root, args.name)
    elif args.operation == "restore":
        with operation_lock(root, exclusive=True):
            result = restore_backup(root, args.archive)
    elif args.operation == "status":
        with operation_lock(root, exclusive=False):
            result = status(root)
    elif args.operation == "serve":
        workers = int(os.environ.get("NGINX_QA_WORKERS", "1"))
        if not 1 <= workers <= 16:
            raise ValueError("NGINX_QA_WORKERS must be 1..16")
        with operation_lock(root, exclusive=False, inheritable=True):
            checked_store(root)
            os.execv(sys.executable, [sys.executable, "-m", "uvicorn", "server_app:app",
                                     "--host", "0.0.0.0", "--port", "8025", "--workers", str(workers),
                                     "--no-proxy-headers"])
    elif args.operation == "relay":
        import asyncio
        from nginx_qa.redis_wakeup import relay_loop
        with operation_lock(root, exclusive=False):
            asyncio.run(relay_loop(checked_store(root), os.environ[URL_ENV]))
        return
    elif args.operation == "metrics":
        from server_metrics import serve
        serve(root)
        return
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
