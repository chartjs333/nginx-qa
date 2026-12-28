"""Offline portable transfer between SQLite v3 and the PostgreSQL authority.

The source must be drained and all writers stopped. No live native receipt,
process tree or temporary role grant is recreated on another authority.
"""
from contextlib import closing
from pathlib import Path
import shutil
import sqlite3

from .managed_runtime_v3 import RuntimeStore, DB_NAME, file_digest, _require
from .managed_v3_backup import validate_snapshot, BUNDLE
from .managed_v3_intake import init_tables as init_intake

# Every statement is a literal maintained alongside the v3 schema. Table and
# column names from a portable database are never used to construct SQL.
TABLES=(
    ("PRAGMA table_info(packages)",('digest',),
     "SELECT digest FROM packages",
     "INSERT INTO packages(digest) VALUES(?)"),
    ("PRAGMA table_info(sprints)",('project', 'sprint', 'state_json', 'archive_json', 'package_digest'),
     "SELECT project,sprint,state_json,archive_json,package_digest FROM sprints",
     "INSERT INTO sprints(project,sprint,state_json,archive_json,package_digest) VALUES(?,?,?,?,?)"),
    ("PRAGMA table_info(branch_leases)",('lease_id', 'mirror_key', 'branch_key', 'project', 'sprint', 'assignment', 'status'),
     "SELECT lease_id,mirror_key,branch_key,project,sprint,assignment,status FROM branch_leases",
     "INSERT INTO branch_leases(lease_id,mirror_key,branch_key,project,sprint,assignment,status) VALUES(?,?,?,?,?,?,?)"),
    ("PRAGMA table_info(checkpoints)",('project', 'sprint', 'sequence', 'record_json'),
     "SELECT project,sprint,sequence,record_json FROM checkpoints",
     "INSERT INTO checkpoints(project,sprint,sequence,record_json) VALUES(?,?,?,?)"),
    ("PRAGMA table_info(attempts)",('generation', 'project', 'sprint', 'assignment', 'spec_json', 'phase', 'snapshot_json', 'next_at'),
     "SELECT generation,project,sprint,assignment,spec_json,phase,snapshot_json,next_at FROM attempts",
     "INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase,snapshot_json,next_at) VALUES(?,?,?,?,?,?,?,?)"),
    ("PRAGMA table_info(native_checkpoints)",('generation', 'sequence', 'record_json'),
     "SELECT generation,sequence,record_json FROM native_checkpoints",
     "INSERT INTO native_checkpoints(generation,sequence,record_json) VALUES(?,?,?)"),
    ("PRAGMA table_info(v3_results)",('project', 'sprint', 'assignment', 'artifact', 'head', 'generation'),
     "SELECT project,sprint,assignment,artifact,head,generation FROM v3_results",
     "INSERT INTO v3_results(project,sprint,assignment,artifact,head,generation) VALUES(?,?,?,?,?,?)"),
    ("PRAGMA table_info(v3_publications)",('id', 'project', 'sprint', 'assignment', 'repository', 'branch', 'expected', 'head', 'artifact', 'status', 'attempts', 'next_at', 'error'),
     "SELECT id,project,sprint,assignment,repository,branch,expected,head,artifact,status,attempts,next_at,error FROM v3_publications ORDER BY rowid",
     "INSERT INTO v3_publications(id,project,sprint,assignment,repository,branch,expected,head,artifact,status,attempts,next_at,error) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)"),
    ("PRAGMA table_info(v3_workflows)",('project', 'sprint', 'body'),
     "SELECT project,sprint,body FROM v3_workflows",
     "INSERT INTO v3_workflows(project,sprint,body) VALUES(?,?,?)"),
    ("PRAGMA table_info(v3_workflow_due)",('project', 'sprint', 'next_at', 'error', 'attempts'),
     "SELECT project,sprint,next_at,error,attempts FROM v3_workflow_due",
     "INSERT INTO v3_workflow_due(project,sprint,next_at,error,attempts) VALUES(?,?,?,?,?)"),
    ("PRAGMA table_info(v3_result_due)",('generation', 'next_at', 'attempts', 'error'),
     "SELECT generation,next_at,attempts,error FROM v3_result_due",
     "INSERT INTO v3_result_due(generation,next_at,attempts,error) VALUES(?,?,?,?)"),
    ("PRAGMA table_info(v3_workflow_events)",('project', 'sprint', 'seq', 'body'),
     "SELECT project,sprint,seq,body FROM v3_workflow_events",
     "INSERT INTO v3_workflow_events(project,sprint,seq,body) VALUES(?,?,?,?)"),
    ("PRAGMA table_info(v3_agent_staged)",('project', 'sprint', 'assignment', 'artifact', 'head'),
     "SELECT project,sprint,assignment,artifact,head FROM v3_agent_staged",
     "INSERT INTO v3_agent_staged(project,sprint,assignment,artifact,head) VALUES(?,?,?,?,?)"),
    ("PRAGMA table_info(v3_agent_deliveries)",('receipt_hash', 'project', 'sprint', 'assignment', 'phone', 'attempt', 'status', 'expires', 'available_after'),
     "SELECT receipt_hash,project,sprint,assignment,phone,attempt,status,expires,available_after FROM v3_agent_deliveries",
     "INSERT INTO v3_agent_deliveries(receipt_hash,project,sprint,assignment,phone,attempt,status,expires,available_after) VALUES(?,?,?,?,?,?,?,?,?)"),
    ("PRAGMA table_info(v3_sequence_deliveries)",('receipt_hash', 'session'),
     "SELECT receipt_hash,session FROM v3_sequence_deliveries",
     "INSERT INTO v3_sequence_deliveries(receipt_hash,session) VALUES(?,?)"),
    ("PRAGMA table_info(v3_phone_ai_responses)",('request', 'project', 'sprint', 'phone', 'proposal_hash', 'body'),
     "SELECT request,project,sprint,phone,proposal_hash,body FROM v3_phone_ai_responses",
     "INSERT INTO v3_phone_ai_responses(request,project,sprint,phone,proposal_hash,body) VALUES(?,?,?,?,?,?)"),
)

INTAKE_TABLES=(
    ("PRAGMA table_info(v3_intake_requests)",
     ('project','id','fingerprint','request_json','source','mode','manifest_hash','status','fence','binding','sprint','response','error'),
     "SELECT project,id,fingerprint,request_json,source,mode,manifest_hash,status,fence,binding,sprint,response,error FROM v3_intake_requests",
     "INSERT INTO v3_intake_requests(project,id,fingerprint,request_json,source,mode,manifest_hash,status,fence,binding,sprint,response,error) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)"),
    ("PRAGMA table_info(v3_intake_updates)",('source_key','fingerprint','project','id'),
     "SELECT source_key,fingerprint,project,id FROM v3_intake_updates",
     "INSERT INTO v3_intake_updates(source_key,fingerprint,project,id) VALUES(?,?,?,?)"),
)

def validate_columns(sqlite,pragma,expected):
    actual=tuple(r[1] for r in sqlite.execute(pragma))
    _require(actual==expected,"unsupported portable table schema")

def revoke(c):
    c.execute("""UPDATE v3_agent_deliveries SET status='expired'
        WHERE status='leased' AND receipt_hash IN (SELECT receipt_hash FROM v3_sequence_deliveries)""")
    c.execute("DELETE FROM v3_sequence_grants")


def import_snapshot(store,source,*,writers_stopped):
    _require(store.cluster and writers_stopped,"offline cluster import requires stopped source writers")
    source=Path(source)
    validate_snapshot(source/DB_NAME,source/"artifacts")
    with store.lock("dispatch"),store.lock("publication"),store.connect() as pg:
        init_intake(pg)
        _require(not pg.execute("SELECT 1 FROM sprints LIMIT 1").fetchone() and
                 not pg.execute("SELECT 1 FROM packages LIMIT 1").fetchone() and
                 not pg.execute("SELECT 1 FROM v3_intake_requests LIMIT 1").fetchone(),"cluster destination must be empty")
        with closing(sqlite3.connect((source/DB_NAME).absolute().as_uri()+"?mode=ro",uri=True)) as src:
            for path in sorted((source/"artifacts").iterdir()):
                if BUNDLE.fullmatch(path.name):
                    store._install_artifact(source/"artifacts",path.stem)
            intake_presence=src.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('v3_intake_requests','v3_intake_updates')").fetchone()[0]
            _require(intake_presence in (0,2),"partial intake snapshot")
            for pragma,expected,select,insert in TABLES+(INTAKE_TABLES if intake_presence else ()):
                validate_columns(src,pragma,expected)
                for row in src.execute(select):
                    pg.execute(insert,tuple(row))
        revoke(pg)
    return {"imported":True}


def export_snapshot(store,target,*,writers_stopped):
    _require(store.cluster and writers_stopped,"portable cluster export requires stopped cluster writers")
    target=Path(target)
    target.mkdir(mode=0o700)
    portable=RuntimeStore(target,target/"artifacts",cluster=False)
    with store.lock("dispatch"),store.lock("publication"),store.connect() as pg:
        init_intake(pg)
        pg.raw.execute("SELECT pg_advisory_xact_lock(%s)",(store.cluster.key("placement"),))
        _require(not pg.execute("""SELECT 1 FROM v3_cluster_runs WHERE phase NOT IN ('completed','failed','stopped')
                                    LIMIT 1""").fetchone(),"cluster native placements must be terminal")
        with portable.connect() as dst:
            for pragma,expected,select,insert in TABLES+INTAKE_TABLES:
                validate_columns(dst,pragma,expected)
                for row in pg.execute(select):
                    dst.execute(insert,tuple(row))
            revoke(dst)
        for path in store.artifacts.iterdir():
            if BUNDLE.fullmatch(path.name):
                _require(not path.is_symlink() and path.is_file() and file_digest(path)==path.stem,"invalid cluster artifact")
                shutil.copyfile(path,portable.artifacts/path.name)
        validate_snapshot(portable.path,portable.artifacts)
    return {"exported":True}
