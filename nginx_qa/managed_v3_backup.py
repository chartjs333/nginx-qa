"""Portable v3 authority backup. Executor state is deliberately never replayed."""
from __future__ import annotations

from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3

from .git_provider import ManagedFileLock
from .managed_runtime_v3 import DB_NAME, RuntimeStore, file_digest, validate_state

BUNDLE = re.compile(r"[0-9a-f]{64}\.bundle\Z")


def configured_paths():
    root = os.environ.get("NGINX_QA_MANAGED_V3_ROOT")
    artifacts = os.environ.get("NGINX_QA_MANAGED_V3_ARTIFACTS")
    if bool(root) != bool(artifacts):
        raise ValueError("both managed backup volume paths must be configured")
    return (Path(root), Path(artifacts)) if root else None


def validate_snapshot(database, artifacts):
    """Check referential and physical integrity, and reject nonterminal native runs."""
    with closing(sqlite3.connect(Path(database).absolute().as_uri() + "?mode=ro", uri=True)) as c:
        if c.execute("PRAGMA integrity_check").fetchall() != [("ok",)] or c.execute("PRAGMA foreign_key_check").fetchone():
            raise ValueError("managed database integrity check failed")
        if c.execute("SELECT 1 FROM attempts WHERE phase NOT IN ('completed','failed','stopped')").fetchone():
            raise ValueError("managed backup requires all native attempts terminal; reconcile before backup")
        artifacts_needed = set()
        for row in c.execute("SELECT state_json FROM sprints"):
            state = validate_state(json.loads(row[0]))
            artifacts_needed.update(w["artifact"] for w in state["workspaces"] if w["artifact"])
            artifacts_needed.update(r["artifact"] for r in state.get("source_artifacts",[]))
        if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_results'").fetchone():
            artifacts_needed.update(row[0] for row in c.execute("SELECT artifact FROM v3_results"))
            if c.execute("""SELECT 1 FROM attempts a WHERE a.phase='completed' AND NOT EXISTS(
                    SELECT 1 FROM v3_results r WHERE r.generation=a.generation)""").fetchone():
                raise ValueError("completed native result has not been archived; submit result before backup")
        if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_publications'").fetchone():
            artifacts_needed.update(row[0] for row in c.execute("SELECT artifact FROM v3_publications"))
        if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_agent_staged'").fetchone():
            artifacts_needed.update(row[0] for row in c.execute("SELECT artifact FROM v3_agent_staged"))
        if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_workflows'").fetchone():
            for row in c.execute("SELECT body FROM v3_workflows"):
                domain=json.loads(row[0])
                artifacts_needed.update(r["artifact"] for r in domain.get("source_artifacts",[]))
                for gate in domain.get("merge_gates",[]):
                    if gate.get("phase")=="awaiting_ai":
                        raise ValueError("managed backup requires AI requests settled; reconcile before backup")
                    if gate.get("artifact"):
                        artifacts_needed.add(gate["artifact"])
                    artifacts_needed.update(r["artifact"] for key in ("ai_proposals","repair_history")
                                            for r in gate.get(key,[]) if r.get("artifact"))
                artifacts_needed.update(i["artifact"] for i in domain.get("integrations",[]) if i.get("artifact"))
        if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_phone_ai_responses'").fetchone():
            if c.execute("SELECT 1 FROM v3_phone_ai_responses WHERE body IS NOT NULL").fetchone():
                raise ValueError("managed backup requires phone resolver proposals settled")
        for sha in artifacts_needed:
            if not BUNDLE.fullmatch(sha + ".bundle"):
                raise ValueError("invalid managed artifact identity")
            path = artifacts / (sha + ".bundle")
            if path.is_symlink() or not path.is_file() or file_digest(path) != sha:
                raise ValueError("required managed artifact missing or corrupt")
    return artifacts_needed


@contextmanager
def snapshot(paths, target):
    """Hold dispatch mutex and DB write barrier through Server Edition archive.

    SQLite's backup API reads a consistent committed snapshot even with WAL.
    Mutable executor work trees and locks are not part of portable restore.
    """
    if paths is None:
        yield False
        return
    root, artifacts = paths
    store = RuntimeStore(root, artifacts)
    if store.cluster:
        raise ValueError("cluster backup requires coordinated PostgreSQL and shared artifact snapshot")
    with ManagedFileLock(root / ".dispatch.lock", timeout=30), ManagedFileLock(root / ".publication.lock", timeout=30), closing(sqlite3.connect(store.path, timeout=30)) as barrier:
        barrier.execute("BEGIN IMMEDIATE")
        try:
            required = validate_snapshot(store.path, artifacts)
            target.mkdir(mode=0o700)
            out = target / "artifacts"
            out.mkdir(mode=0o700)
            with closing(sqlite3.connect(store.path)) as src, closing(sqlite3.connect(target / DB_NAME)) as dest:
                src.backup(dest)
                dest.commit()
                dest.execute("PRAGMA journal_mode=DELETE")
            # Copy only immutable, named, verified bundles. Include unreferenced
            # valid bundles as well (e.g. a staged result awaiting submission).
            for path in sorted(artifacts.iterdir()):
                if not BUNDLE.fullmatch(path.name):
                    continue
                if path.is_symlink() or not path.is_file() or file_digest(path) != path.stem:
                    raise ValueError("corrupt managed artifact")
                shutil.copyfile(path, out / path.name)
            if validate_snapshot(target / DB_NAME, out) != required:
                raise ValueError("managed snapshot changed")
            yield True
        finally:
            barrier.rollback()


def check_restore_destination(paths):
    if paths is None:
        raise ValueError("managed backup requires configured managed volumes")
    for directory in paths:
        if directory.is_symlink() or (directory.exists() and any(directory.iterdir())):
            raise ValueError("managed restore requires fresh empty controller and artifact volumes")


def restore_snapshot(source, paths):
    check_restore_destination(paths)
    validate_snapshot(source / DB_NAME, source / "artifacts")
    root, artifacts = paths
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    artifacts.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Database is installed last; a partial restore is never reported successful.
    for path in (source / "artifacts").iterdir():
        if path.is_symlink() or not path.is_file() or not BUNDLE.fullmatch(path.name) or file_digest(path) != path.stem:
            raise ValueError("unexpected managed backup artifact")
        target = artifacts / path.name
        with target.open("xb") as out, path.open("rb") as inp:
            shutil.copyfileobj(inp, out)
            out.flush()
            os.fsync(out.fileno())
        target.chmod(0o644)
    with (root / ".restore.sqlite3").open("xb") as out, (source / DB_NAME).open("rb") as inp:
        shutil.copyfileobj(inp, out)
        out.flush()
        os.fsync(out.fileno())
    # A portable restore is a new authority incarnation. Never resurrect
    # a worker capability or an unacknowledged delivery receipt from backup.
    with closing(sqlite3.connect(root / ".restore.sqlite3")) as restored:
        if restored.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_sequence_grants'").fetchone():
            restored.execute("UPDATE v3_agent_deliveries SET status='expired' WHERE status='leased' AND receipt_hash IN (SELECT receipt_hash FROM v3_sequence_deliveries)")
            restored.execute("DELETE FROM v3_sequence_grants")
            restored.commit()
    os.replace(root / ".restore.sqlite3", root / DB_NAME)
    for directory in (root, artifacts):
        if os.name == "posix":
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    validate_snapshot(root / DB_NAME, artifacts)
