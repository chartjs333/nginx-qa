"""Opt-in PostgreSQL authority for Managed Runtime v3.

Only static application SQL goes through this adapter. No user SQL is accepted.
A dedicated schema and a checked immutable authority ID prevent an accidental
second local authority. All compound graph mutations are serialized on the
database (not on an individual controller's filesystem).
"""
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import re
import sqlite3
import uuid

from .postgres_registry import schema_name, translate

CONFIG = "NGINX_QA_MANAGED_CLUSTER_CONFIG"


class ClusterUnavailable(RuntimeError):
    pass


class Row(tuple):
    def __new__(cls, columns, values):
        obj = super().__new__(cls, values)
        obj.columns = columns
        return obj

    def keys(self):
        return self.columns

    def __getitem__(self, item):
        return super().__getitem__(self.columns.index(item) if isinstance(item, str) else item)


def row_factory(cursor):
    columns = [d.name for d in cursor.description] if cursor.description else []
    return lambda values: Row(columns, values)


# These functions implement only the JSON path operations used in v3's static
# queries; scalar values are text, compound values retain JSON representation.
# PostgreSQL never has to execute arbitrary JSONPath input from a client.
FUNCTIONS = (
    """CREATE OR REPLACE FUNCTION json_extract(doc text, path text) RETURNS text
       LANGUAGE SQL IMMUTABLE STRICT AS $$
       SELECT doc::jsonb #>> string_to_array(substring(path FROM 3), '.') $$""",
    """CREATE OR REPLACE FUNCTION json_each(doc text, path text DEFAULT NULL)
       RETURNS TABLE(key text,value text) LANGUAGE SQL IMMUTABLE AS $$
       WITH j AS (SELECT CASE WHEN path IS NULL THEN doc::jsonb
                             ELSE doc::jsonb #> string_to_array(substring(path FROM 3),'.') END AS v)
       SELECT e.key,e.value #>> '{}' FROM j,
         LATERAL jsonb_each(CASE WHEN jsonb_typeof(v)='object' THEN v ELSE '{}'::jsonb END) e
       UNION ALL
       SELECT (a.ordinality-1)::text,a.value #>> '{}' FROM j,
         LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(v)='array' THEN v ELSE '[]'::jsonb END)
           WITH ORDINALITY a(value,ordinality) $$""",
    """CREATE OR REPLACE FUNCTION json_array_length(doc text, path text) RETURNS bigint
       LANGUAGE SQL IMMUTABLE STRICT AS $$
       SELECT CASE WHEN jsonb_typeof(v)='array' THEN jsonb_array_length(v) ELSE NULL END
       FROM (SELECT doc::jsonb #> string_to_array(substring(path FROM 3),'.') AS v) j $$""",
)


class Connection:
    """Small adaptation of the known v3 SQLite statements, preserving row access."""
    postgres = True

    def __init__(self, raw, schema):
        self.raw, self.schema = raw, schema

    def execute(self, query, params=()):
        import psycopg
        query = query.strip()
        if query in ("BEGIN", "BEGIN IMMEDIATE"):
            return self.raw.execute("SELECT 1 WHERE false")  # already under transaction lock
        if query == "SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_workflow_due'":
            return self.raw.execute("SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name='v3_workflow_due'", (self.schema,))
        query = translate(query)
        if query.startswith("CREATE TABLE "):
            query = re.sub(r"\bREAL\b", "DOUBLE PRECISION", query)
            if query.startswith("CREATE TABLE IF NOT EXISTS v3_publications("):
                # SQLite rowid provides FIFO ordering for the publication outbox.
                query = query.replace("v3_publications(", "v3_publications(rowid BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,", 1)
        # The v3 query set has no qmark literals or interpolated untrusted SQL.
        if params:
            query = query.replace("%", "%%").replace("?", "%s")
        try:
            return self.raw.execute(query, params or None)
        except psycopg.IntegrityError:
            raise sqlite3.IntegrityError("cluster constraint violation") from None

    def executescript(self, script):
        for statement in script.split(";"):
            if statement.strip():
                self.execute(statement)


class Authority:
    def __init__(self, config):
        import json
        if not isinstance(config, dict) or set(config) != {"schema", "authority", "dsn_file"}:
            raise ValueError("invalid cluster configuration")
        self.schema = schema_name(config["schema"])
        self.identity = str(uuid.UUID(config["authority"]))
        secret = Path(config["dsn_file"])
        if not secret.is_absolute() or secret.is_symlink() or not secret.is_file():
            raise ValueError("cluster DSN must be a private absolute file")
        self.dsn = secret.read_text(encoding="utf-8").strip()
        if not self.dsn or len(self.dsn)>8192:
            raise ValueError("invalid cluster connection configuration")

    @classmethod
    def configured(cls):
        import json
        value = os.environ.get(CONFIG)
        if not value:
            return None
        path = Path(value)
        if not path.is_absolute() or path.is_symlink() or not path.is_file():
            raise ValueError("cluster configuration must be a private absolute file")
        return cls(json.loads(path.read_text(encoding="utf-8")))

    def key(self, purpose):
        return int.from_bytes(hashlib.sha256(("nginx-qa:v3:"+self.schema+":"+purpose).encode()).digest()[:8], "big", signed=True)

    @contextmanager
    def raw(self):
        try:
            import psycopg
            # ClientCursor safely binds NULL parameters even in SQLite's
            # untyped CASE WHEN ? IS NULL expressions.
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5,
                                 cursor_factory=psycopg.ClientCursor, row_factory=row_factory) as raw:
                raw.execute("SET lock_timeout='15s'")
                raw.execute("SET statement_timeout='120s'")
                raw.execute("SET idle_in_transaction_session_timeout='180s'")
                raw.execute("SET synchronous_commit=on")
                raw.execute(f'SET search_path TO "{self.schema}", pg_catalog')
                yield raw
        except ImportError as exc:
            raise RuntimeError("PostgreSQL cluster requires requirements-postgres.txt") from exc
        except psycopg.Error:
            # Do not include DSN, credentials, query data or driver diagnostics.
            raise ClusterUnavailable("MANAGED_CLUSTER_DATABASE_UNAVAILABLE") from None

    def check(self, raw):
        row = raw.execute("SELECT authority FROM v3_cluster_authority WHERE singleton=1").fetchone()
        if not row or row[0] != self.identity:
            raise ValueError("MANAGED_CLUSTER_AUTHORITY_MISMATCH")

    @contextmanager
    def install(self):
        """Explicit one-time install; existing schema is never silently adopted."""
        with self.raw() as raw, raw.transaction():
            raw.execute("SELECT pg_advisory_xact_lock(%s)", (self.key("authority"),))
            raw.execute(f'CREATE SCHEMA "{self.schema}"')
            raw.execute("""CREATE TABLE v3_cluster_authority(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                        authority TEXT NOT NULL)""")
            raw.execute("INSERT INTO v3_cluster_authority VALUES(1,%s)", (self.identity,))
            raw.execute("CREATE TABLE v3_cluster_policy(name TEXT PRIMARY KEY,digest TEXT NOT NULL)")
            for body in FUNCTIONS:
                raw.execute(body)
            yield Connection(raw, self.schema)

    @contextmanager
    def connect(self, *, placement=False):
        with self.raw() as raw, raw.transaction():
            # Placement heartbeats must not wait behind long Git scans/graph
            # transactions. Placement tables use a separate lock domain.
            raw.execute("SELECT pg_advisory_xact_lock(%s)", (self.key("placement" if placement else "authority"),))
            self.check(raw)
            yield Connection(raw, self.schema)

    def pin(self,name,digest):
        """Replicas must agree on the configured authority/policy. A different
        revision is not automatically adopted during mixed deployments."""
        with self.connect() as c:
            c.execute("INSERT OR IGNORE INTO v3_cluster_policy VALUES(?,?)",(name,digest))
            actual=c.execute("SELECT digest FROM v3_cluster_policy WHERE name=?",(name,)).fetchone()
            if actual[0]!=digest:
                raise ValueError("MANAGED_CLUSTER_POLICY_MISMATCH")

    def reconfigure(self,name,old,new):
        if name not in ("workflow","agent-auth","secret-scan","publication","native-jobs","intake") or any(
                not re.fullmatch(r"[0-9a-f]{64}",x) for x in (old,new)):
            raise ValueError("invalid cluster policy replacement")
        with self.lock("dispatch"),self.lock("publication"),self.connect() as c:
            c.raw.execute("SELECT pg_advisory_xact_lock(%s)",(self.key("placement"),))
            if c.execute("SELECT 1 FROM v3_cluster_runs WHERE phase NOT IN ('completed','failed','stopped')").fetchone():
                raise ValueError("drain cluster executions before reconfiguration")
            row=c.execute("SELECT digest FROM v3_cluster_policy WHERE name=?",(name,)).fetchone()
            if not row or row[0]!=old:
                raise ValueError("cluster policy changed")
            c.execute("UPDATE v3_cluster_policy SET digest=? WHERE name=?",(new,name))
            # Revocation also covers outstanding grants on a stopped replica.
            c.execute("DELETE FROM v3_sequence_hosts")
            c.execute("DELETE FROM v3_sequence_grants")
            c.execute("""UPDATE v3_agent_deliveries SET status='expired' WHERE status='leased'
                          AND receipt_hash IN (SELECT receipt_hash FROM v3_sequence_deliveries)""")

    @contextmanager
    def lock(self, purpose):
        with self.raw() as raw:
            self.check(raw)
            raw.execute("SELECT pg_advisory_lock(%s)", (self.key(purpose),))
            try:
                yield
            finally:
                raw.execute("SELECT pg_advisory_unlock(%s)", (self.key(purpose),))

    @contextmanager
    def try_lock(self, purpose):
        """Non-waiting session lock for reconciliation, with the same fence key."""
        with self.raw() as raw:
            self.check(raw)
            key=self.key(purpose)
            acquired=raw.execute("SELECT pg_try_advisory_lock(%s)",(key,)).fetchone()[0]
            try:
                yield acquired
            finally:
                if acquired:
                    raw.execute("SELECT pg_advisory_unlock(%s)",(key,))
