"""Offline v4 SQLite -> PostgreSQL cutover, preserving every authoritative row.

Stop ALL nginx-qa writers before running. The SQLite database remains an
untouched pre-cutover backup, never a live fallback after PostgreSQL writes.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
import uuid

from nginx_qa.postgres_registry import FORMAT, SCHEMA_ENV, PostgresRegistry
from nginx_qa.transactional_registry import MARKER, POSTGRES_ENV, RegistryStore, _json
from nginx_qa.runtime_sqlite import RuntimeStore
from tools.migrate_registry_sqlite import runtime_paths

TABLES = (
    "authority", "execution_checkpoint_objects", "registry_documents",
    "registry_parts", "registry_checkpoint_refs", "registry_ledgers",
    "registry_checkpoint_occurrences", "registry_project_metadata",
    "runtime_history", "runtime_release_receipts", "runtime_queue_items",
    "runtime_queue_counters", "runtime_scheduled_tasks", "runtime_delivery_receipts",
)


def fingerprint(rows):
    count = 0
    digest = hashlib.sha256()
    for row in rows:
        digest.update(_json(list(row)).encode("utf-8"))
        digest.update(b"\n")
        count += 1
    return count, digest.hexdigest()


def migrate(root, sqlite_path, dsn, schema):
    root = Path(root).resolve()
    old = RegistryStore(sqlite_path)
    marker = root / MARKER
    expected = {"format": "registry-v1", "database": str(old.path)}
    if json.loads(marker.read_text(encoding="utf-8")) != expected:
        raise RuntimeError("existing v4 SQLite authority marker required")
    config, history, pending = (root / name for name in
                                ("port_git_map.json", "project_sprints.json", "pending_project_sprints.json"))
    runtime = runtime_paths(root)
    old.check_authority(config, history, pending)
    RuntimeStore(old).check_authority(*runtime)
    target = PostgresRegistry(marker, dsn, schema, str(uuid.uuid4()))
    manifests = {}
    # SQLite writer reservation also guards against an accidental concurrent
    # writer during the copy. Operational quiescence is still mandatory.
    with old.transaction(write=True) as src:
        if src.execute("PRAGMA integrity_check").fetchone() != ("ok",) or src.execute("PRAGMA foreign_key_check").fetchone():
            raise RuntimeError("SQLite integrity check failed")
        tables = {r[0] for r in src.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        if tables != set(TABLES):
            raise RuntimeError("SQLite schema differs from the supported registry v4 inventory")
        with target.transaction(write=True, create=True) as dst:
            target.install(dst)
            dst.execute("DELETE FROM authority")
            dst.execute("DELETE FROM runtime_queue_counters")
            for table in TABLES:
                info = src.execute(f"PRAGMA table_info({table})").fetchall()
                cols = [r[1] for r in info]
                actual = [r[0] for r in dst.execute("""SELECT column_name FROM information_schema.columns
                    WHERE table_schema=? AND table_name=? ORDER BY ordinal_position""", (schema, table))]
                if cols != actual:
                    raise RuntimeError(f"schema mismatch for {table}")
                if not all(c.isidentifier() for c in cols):
                    raise RuntimeError("invalid source column")
                pk = [r[1] for r in sorted(info, key=lambda r: r[5]) if r[5]]
                order = ",".join(f'"{c}"' for c in pk)
                columns = ",".join(f'"{c}"' for c in cols)
                query = f"SELECT {columns} FROM {table} ORDER BY {order}"
                # COPY streams rows without accumulating project/history payloads.
                with dst.raw.cursor() as cur:
                    with cur.copy(f"COPY {table} ({columns}) FROM STDIN") as copy:
                        for row in src.execute(query):
                            copy.write_row(row)
                source_hash = fingerprint(src.execute(query))
                target_hash = fingerprint(dst.stream(query))
                if source_hash != target_hash:
                    raise RuntimeError(f"row verification failed for {table}")
                manifests[table] = {"rows": source_hash[0], "sha256": source_hash[1]}
            high = src.execute("SELECT seq FROM sqlite_sequence WHERE name='runtime_history'").fetchone()
            high = high[0] if high else 0
            dst.execute("SELECT setval(pg_get_serial_sequence('runtime_history','sequence'),?,?)",
                        (max(high, 1), bool(high)))
            target.refresh_notification_projection(dst)
            dst.execute("INSERT INTO authority VALUES('postgres_authority_id',?)", (target.authority_id,))
            # No queue payloads in Redis or the notification outbox.
            from nginx_qa.redis_wakeup import install_outbox
            install_outbox(dst)
        target.check_authority(config, history, pending)
        RuntimeStore(target).check_authority(*runtime)
        if json.loads(marker.read_text(encoding="utf-8")) != expected:
            raise RuntimeError("authority marker changed during copy")
        doc = {"format": FORMAT, "schema": schema, "authority_id": target.authority_id}
        fd, name = tempfile.mkstemp(prefix=".registry-cutover-", dir=root)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(doc, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(name, marker)
        finally:
            Path(name).unlink(missing_ok=True)
    return {"activated": True, "schema": schema, "verified_tables": manifests,
            "sqlite_backup": str(old.path)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sqlite", type=Path, required=True)
    parser.add_argument("--writers-stopped", action="store_true", required=True)
    args = parser.parse_args()
    print(json.dumps(migrate(args.root, args.sqlite, os.environ[POSTGRES_ENV],
                             os.environ[SCHEMA_ENV]), indent=2))


if __name__ == "__main__":
    main()
