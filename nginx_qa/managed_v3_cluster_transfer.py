"""Offline portable transfer between SQLite v3 and the PostgreSQL authority.

The source must be drained and all writers stopped. No live native receipt,
process tree or temporary role grant is recreated on another authority.
"""
from contextlib import closing
from pathlib import Path
import re
import shutil
import sqlite3

from .managed_runtime_v3 import RuntimeStore, DB_NAME, file_digest, _require
from .managed_v3_backup import validate_snapshot, BUNDLE
from .managed_v3_cluster_db import Authority

TABLES=("packages","sprints","branch_leases","checkpoints","attempts","native_checkpoints",
        "v3_results","v3_publications","v3_workflows","v3_workflow_due","v3_result_due",
        "v3_workflow_events","v3_agent_staged","v3_agent_deliveries","v3_sequence_deliveries",
        "v3_phone_ai_responses")


def columns(sqlite,table):
    fields=[r[1] for r in sqlite.execute("PRAGMA table_info("+table+")")]
    _require(fields and all(re.fullmatch(r"[a-z][a-z0-9_]*",x) for x in fields),"invalid portable table schema")
    return fields


def revoke(c):
    c.execute("""UPDATE v3_agent_deliveries SET status='expired'
        WHERE status='leased' AND receipt_hash IN (SELECT receipt_hash FROM v3_sequence_deliveries)""")
    c.execute("DELETE FROM v3_sequence_grants")


def import_snapshot(store,source,*,writers_stopped):
    _require(store.cluster and writers_stopped,"offline cluster import requires stopped source writers")
    source=Path(source)
    validate_snapshot(source/DB_NAME,source/"artifacts")
    with store.lock("dispatch"),store.lock("publication"),store.connect() as pg:
        _require(not pg.execute("SELECT 1 FROM sprints LIMIT 1").fetchone() and
                 not pg.execute("SELECT 1 FROM packages LIMIT 1").fetchone(),"cluster destination must be empty")
        with closing(sqlite3.connect((source/DB_NAME).absolute().as_uri()+"?mode=ro",uri=True)) as src:
            for path in sorted((source/"artifacts").iterdir()):
                if BUNDLE.fullmatch(path.name):
                    store._install_artifact(source/"artifacts",path.stem)
            for table in TABLES:
                names=",".join(columns(src,table))
                # Fixed table names, strictly validated column identifiers,
                # bound values; publication FIFO follows original rowid.
                for row in src.execute("SELECT "+names+" FROM "+table+(" ORDER BY rowid" if table=="v3_publications" else "")):
                    pg.execute("INSERT INTO "+table+"("+names+") VALUES("+",".join("?" for _ in row)+")",tuple(row))
        revoke(pg)
    return {"imported":True}


def export_snapshot(store,target,*,writers_stopped):
    _require(store.cluster and writers_stopped,"portable cluster export requires stopped cluster writers")
    target=Path(target)
    target.mkdir(mode=0o700)
    portable=RuntimeStore(target,target/"artifacts",cluster=False)
    with store.lock("dispatch"),store.lock("publication"),store.connect() as pg:
        pg.raw.execute("SELECT pg_advisory_xact_lock(%s)",(store.cluster.key("placement"),))
        _require(not pg.execute("""SELECT 1 FROM v3_cluster_runs WHERE phase NOT IN ('completed','failed','stopped')
                                    LIMIT 1""").fetchone(),"cluster native placements must be terminal")
        with portable.connect() as dst:
            for table in TABLES:
                names=",".join(columns(dst,table))
                for row in pg.execute("SELECT "+names+" FROM "+table+(" ORDER BY rowid" if table=="v3_publications" else "")):
                    dst.execute("INSERT INTO "+table+"("+names+") VALUES("+",".join("?" for _ in row)+")",tuple(row))
            revoke(dst)
        for path in store.artifacts.iterdir():
            if BUNDLE.fullmatch(path.name):
                _require(not path.is_symlink() and path.is_file() and file_digest(path)==path.stem,"invalid cluster artifact")
                shutil.copyfile(path,portable.artifacts/path.name)
        validate_snapshot(portable.path,portable.artifacts)
    return {"exported":True}
