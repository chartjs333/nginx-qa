"""Transactional content-addressed execution checkpoints.

All methods operate on the caller's SQLite transaction. No filesystem side
effects, network, automatic commit, or authoritative data deletion.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3

from .execution_observability import _checkpoint_digest, _hash, _revision, checkpoint_payload


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def install_checkpoint_schema(connection):
    # Execute individual statements: executescript would implicitly commit a
    # caller's transaction, breaking atomic checkpoint/state publication.
    for sql in (
        """CREATE TABLE IF NOT EXISTS execution_checkpoint_objects(
            digest TEXT PRIMARY KEY, record_json TEXT NOT NULL)""",
        """CREATE TRIGGER IF NOT EXISTS execution_checkpoint_objects_no_update
            BEFORE UPDATE ON execution_checkpoint_objects BEGIN
            SELECT RAISE(ABORT,'immutable checkpoint'); END""",
        """CREATE TRIGGER IF NOT EXISTS execution_checkpoint_objects_no_delete
            BEFORE DELETE ON execution_checkpoint_objects BEGIN
            SELECT RAISE(ABORT,'immutable checkpoint'); END""",
    ):
        connection.execute(sql)


def validate_record(record, sequence):
    if (not isinstance(record, dict) or type(record.get("sequence")) is not int
            or record["sequence"] != sequence or not isinstance(record.get("checkpoint_id"), str)
            or not record["checkpoint_id"] or "snapshot" not in record
            or _checkpoint_digest(record["snapshot"]) != record.get("snapshot_sha256")):
        raise RuntimeError("execution checkpoint integrity failure")


def put_record(connection, record, sequence):
    validate_record(record, sequence)
    encoded = canonical(record)
    digest = hashlib.sha256(encoded.encode()).hexdigest()
    connection.execute("INSERT OR IGNORE INTO execution_checkpoint_objects VALUES(?,?)",
                       (digest, encoded))
    row = connection.execute("SELECT record_json FROM execution_checkpoint_objects WHERE digest=?",
                             (digest,)).fetchone()
    if row is None or row[0] != encoded:
        raise RuntimeError("execution checkpoint object collision or corruption")
    return digest


def read_record(connection, digest, sequence):
    row = connection.execute("SELECT record_json FROM execution_checkpoint_objects WHERE digest=?",
                             (digest,)).fetchone()
    if row is None or hashlib.sha256(row[0].encode()).hexdigest() != digest:
        raise RuntimeError("execution checkpoint object missing or corrupt")
    record = json.loads(row[0])
    validate_record(record, sequence)
    return record


def install_managed_schema(connection):
    install_checkpoint_schema(connection)
    for sql in (
        """CREATE TABLE IF NOT EXISTS managed_checkpoint_ledgers(
            project_id TEXT NOT NULL, sprint_id TEXT NOT NULL, count INTEGER NOT NULL CHECK(count>=0),
            last_id TEXT, last_snapshot_sha256 TEXT,
            PRIMARY KEY(project_id,sprint_id))""",
        """CREATE TABLE IF NOT EXISTS managed_checkpoint_refs(
            project_id TEXT NOT NULL, sprint_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>0),
            checkpoint_id TEXT NOT NULL, snapshot_sha256 TEXT NOT NULL, object_digest TEXT NOT NULL,
            PRIMARY KEY(project_id,sprint_id,sequence), UNIQUE(project_id,sprint_id,checkpoint_id),
            FOREIGN KEY(project_id,sprint_id) REFERENCES managed_checkpoint_ledgers(project_id,sprint_id),
            FOREIGN KEY(object_digest) REFERENCES execution_checkpoint_objects(digest))""",
        """CREATE TRIGGER IF NOT EXISTS managed_checkpoint_refs_no_update
            BEFORE UPDATE ON managed_checkpoint_refs BEGIN SELECT RAISE(ABORT,'immutable checkpoint reference'); END""",
        """CREATE TRIGGER IF NOT EXISTS managed_checkpoint_refs_no_delete
            BEFORE DELETE ON managed_checkpoint_refs BEGIN SELECT RAISE(ABORT,'immutable checkpoint reference'); END""",
    ):
        connection.execute(sql)


def managed_tip(connection, project, sprint):
    return connection.execute(
        "SELECT count,last_id,last_snapshot_sha256 FROM managed_checkpoint_ledgers WHERE project_id=? AND sprint_id=?",
        (project, sprint)).fetchone()


def _managed_tip_checked(connection, project, sprint):
    tip = managed_tip(connection, project, sprint)
    if tip is None:
        return None
    last = connection.execute("""
        SELECT sequence,checkpoint_id,snapshot_sha256,object_digest FROM managed_checkpoint_refs
        WHERE project_id=? AND sprint_id=? ORDER BY sequence DESC LIMIT 1
    """, (project, sprint)).fetchone()
    if (tip[0] == 0 and last is not None) or (tip[0] > 0 and
            (last is None or tuple(last[:3]) != tuple(tip))):
        raise RuntimeError("managed checkpoint ledger tip mismatch")
    if last:
        record = read_record(connection, last[3], last[0])
        if (record["checkpoint_id"], record["snapshot_sha256"]) != tuple(last[1:3]):
            raise RuntimeError("managed checkpoint reference mismatch")
    return tip


def _insert_managed(connection, project, sprint, record, sequence):
    digest = put_record(connection, record, sequence)
    connection.execute("INSERT INTO managed_checkpoint_refs VALUES(?,?,?,?,?,?)",
                       (project, sprint, sequence, record["checkpoint_id"], record["snapshot_sha256"], digest))
    connection.execute("""UPDATE managed_checkpoint_ledgers
        SET count=?,last_id=?,last_snapshot_sha256=? WHERE project_id=? AND sprint_id=?""",
        (sequence, record["checkpoint_id"], record["snapshot_sha256"], project, sprint))


def externalize_managed(connection, project, sprint, state):
    """Import an inline ledger once, or verify compact-state invariants.

    Caller owns transaction and old runtime row. On rollback neither imported
    objects nor the ledger become visible.
    """
    tip = _managed_tip_checked(connection, project, sprint)
    audit = state.get("execution_audit")
    if "execution_audit" in state and not isinstance(audit, dict):
        raise RuntimeError("managed execution audit invalid")
    records = (audit or {}).get("checkpoints", [])
    if not isinstance(records, list):
        raise RuntimeError("managed execution checkpoint list invalid")
    if tip is not None:
        if records:
            raise RuntimeError("external managed ledger also has inline checkpoints")
        if not isinstance(audit, dict) or audit.get("checkpoints") != []:
            raise RuntimeError("external managed ledger lost audit anchor")
        return
    connection.execute("INSERT INTO managed_checkpoint_ledgers VALUES(?,?,0,NULL,NULL)", (project, sprint))
    for sequence, record in enumerate(records, 1):
        _insert_managed(connection, project, sprint, record, sequence)
    state.setdefault("execution_audit", {})["checkpoints"] = []


def append_managed(connection, project, sprint, state, *, recorded_at, scope_requests):
    tip = _managed_tip_checked(connection, project, sprint)
    if tip is None:
        raise RuntimeError("managed external ledger not initialized")
    audit = state.get("execution_audit")
    if not isinstance(audit, dict) or audit.get("checkpoints") != []:
        raise RuntimeError("managed mutation changed external checkpoint anchor")
    payload = checkpoint_payload({"project_id": project, "sprint_id": sprint, "execution": state}, scope_requests)
    digest = _checkpoint_digest(payload)
    if tip[2] == digest:
        return
    record = {
        "checkpoint_id": "checkpoint-" + _hash({"previous": tip[1], "snapshot": digest})[:32],
        "sequence": tip[0] + 1, "recorded_at": recorded_at,
        "execution_revision": _revision(payload["execution"]), "snapshot_sha256": digest,
        "snapshot": payload,
    }
    _insert_managed(connection, project, sprint, record, record["sequence"])


def iter_managed(connection, project, sprint):
    tip = _managed_tip_checked(connection, project, sprint)
    if tip is None:
        return
    count = 0
    for sequence, checkpoint_id, snapshot_sha256, digest in connection.execute("""
        SELECT sequence,checkpoint_id,snapshot_sha256,object_digest FROM managed_checkpoint_refs
        WHERE project_id=? AND sprint_id=? ORDER BY sequence
    """, (project, sprint)):
        count += 1
        if sequence != count:
            raise RuntimeError("managed checkpoint ledger sequence gap")
        record = read_record(connection, digest, count)
        if record["checkpoint_id"] != checkpoint_id or record["snapshot_sha256"] != snapshot_sha256:
            raise RuntimeError("managed checkpoint reference mismatch")
        yield record
    if count != tip[0]:
        raise RuntimeError("managed checkpoint ledger count mismatch")


def validate_managed_anchor(connection, project, sprint, state):
    tip = managed_tip(connection, project, sprint)
    if tip is not None:
        audit = state.get("execution_audit")
        if not isinstance(audit, dict) or audit.get("checkpoints") != []:
            raise RuntimeError("external managed ledger anchor invalid")
    return tip


def hydrate_managed(connection, project, sprint, state):
    if validate_managed_anchor(connection, project, sprint, state) is not None:
        state["execution_audit"]["checkpoints"] = list(iter_managed(connection, project, sprint))
    return state
