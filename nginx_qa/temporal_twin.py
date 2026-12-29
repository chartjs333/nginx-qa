"""Opt-in temporal digital twin authority. No medical inference or physical actuation.

Append-only content-addressed snapshots, separate observed/simulated/forecast
branches, bounded generic observations and deterministic, explicitly labelled
forecasting. PostgreSQL is the distributed authority; SQLite is local only.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import uuid

SCHEMA = "qa_temporal_twin"
MAX_REQUEST = 256 * 1024
MAX_SNAPSHOT = 2 * 1024 * 1024
MAX_NODES = 128
MAX_EDGES = 1024
MAX_METRICS = 128
MAX_BRANCHES = 64
MAX_TWINS = 128
MAX_RECORDS = 10000
MAX_FORECAST_DAYS = 30
MAX_FORECAST_TARGETS = 16
MAX_FORECAST_SCAN = 64
NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")
KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}\Z")
UTC = timezone.utc


class TwinError(ValueError):
    def __init__(self, code, status=400):
        super().__init__(code)
        self.code, self.status = code, status


def require(condition, code="INVALID_REQUEST", status=400):
    if not condition:
        raise TwinError(code, status)


def exact(value, required, optional=()):
    require(isinstance(value, dict) and set(required) <= set(value)
            and set(value) <= set(required) | set(optional))
    return value


def name(value):
    require(isinstance(value, str) and NAME.fullmatch(value))
    return value


def key(value):
    require(isinstance(value, str) and KEY.fullmatch(value))
    return value


def sha(value):
    require(isinstance(value, str) and SHA.fullmatch(value))
    return value


def _pairs(pairs):
    result = {}
    for k, v in pairs:
        require(k not in result, "DUPLICATE_JSON_KEY")
        result[k] = v
    return result


def reject_constant(_):
    raise TwinError("NONFINITE_JSON")


def decode(raw, limit=MAX_REQUEST):
    require(isinstance(raw, (bytes, str)) and
            len(raw if isinstance(raw, bytes) else raw.encode("utf-8")) <= limit, "PAYLOAD_LIMIT", 413)
    try:
        return json.loads(raw, object_pairs_hook=_pairs, parse_constant=reject_constant)
    except (UnicodeError, ValueError, RecursionError) as exc:
        if isinstance(exc, TwinError):
            raise
        raise TwinError("INVALID_JSON") from None


def canonical(value, limit=MAX_SNAPSHOT):
    try:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                         allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        raise TwinError("INVALID_JSON") from None
    require(len(raw) <= limit, "PAYLOAD_LIMIT", 413)
    return raw


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def instant(value):
    require(isinstance(value, str) and len(value) <= 40 and
            re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)", value),
            "INVALID_TIME")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        require(dt.tzinfo is not None, "INVALID_TIME")
        return dt.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    except (ValueError, OverflowError):
        raise TwinError("INVALID_TIME") from None


def now():
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def dt(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def observed_time(value):
    value = instant(value)
    require(dt(value) <= datetime.now(UTC) + timedelta(minutes=5), "FUTURE_OBSERVATION", 409)
    return value


def graph(document, at, previous=None):
    exact(document, ("nodes", "edges"))
    nodes, edges = document["nodes"], document["edges"]
    require(isinstance(nodes, list) and len(nodes) <= MAX_NODES and
            isinstance(edges, list) and len(edges) <= MAX_EDGES, "GRAPH_LIMIT", 413)
    old = (previous or {}).get("nodes", {})
    result = {}
    for spec in nodes:
        exact(spec, ("id", "kind", "module"), ("params",))
        ident, kind, module = name(spec["id"]), name(spec["kind"]), name(spec["module"])
        require(ident not in result, "DUPLICATE_NODE")
        params = spec.get("params", {})
        require(isinstance(params, dict))
        canonical(params, 16384)
        prev = old.get(ident)
        keep = prev and prev["kind"] == kind and prev["module"] == module
        result[ident] = {"kind": kind, "module": module, "params": params,
                         "active_since": prev["active_since"] if keep else at,
                         "metrics": prev["metrics"] if keep else {}}
    links = set()
    for edge in edges:
        exact(edge, ("from", "to", "relation"))
        a, b, rel = name(edge["from"]), name(edge["to"]), name(edge["relation"])
        require(a in result and b in result, "DANGLING_RELATION")
        require((a, b, rel) not in links, "DUPLICATE_RELATION")
        links.add((a, b, rel))
    # Feedback loops are intentional logical relationships, not scheduling DAGs.
    return {"nodes": result, "edges": [{"from": a, "to": b, "relation": r} for a, b, r in sorted(links)]}


def measurement(value):
    exact(value, ("value", "unit"), ("artifact",))
    require(isinstance(value["unit"], str) and 0 < len(value["unit"]) <= 64)
    canonical(value["value"], 16384)
    if "artifact" in value:
        # Reference only, never fetch or execute a URI or reveal a filename.
        sha(value["artifact"])
    return value


DDL = (
    "CREATE TABLE twin_authority (singleton INTEGER PRIMARY KEY CHECK(singleton=1), identity TEXT NOT NULL)",
    "CREATE TABLE twins (id TEXT PRIMARY KEY, created TEXT NOT NULL)",
    """CREATE TABLE snapshots (id TEXT PRIMARY KEY, twin TEXT NOT NULL REFERENCES twins(id),
         body TEXT NOT NULL, parent TEXT REFERENCES snapshots(id))""",
    """CREATE TABLE branches (twin TEXT NOT NULL REFERENCES twins(id), name TEXT NOT NULL,
         mode TEXT NOT NULL, head TEXT NOT NULL REFERENCES snapshots(id), PRIMARY KEY(twin,name))""",
    """CREATE TABLE receipts (twin TEXT NOT NULL REFERENCES twins(id), actor TEXT NOT NULL, request TEXT NOT NULL,
         payload TEXT NOT NULL, snapshot TEXT NOT NULL REFERENCES snapshots(id), PRIMARY KEY(twin,actor,request))""",
    "CREATE INDEX snapshots_twin ON snapshots(twin)",
)


class Connection:
    def __init__(self, raw, postgres):
        self.raw, self.postgres = raw, postgres

    def execute(self, sql, params=()):
        # All SQL strings are static internal statements, not caller input.
        return self.raw.execute(sql.replace("?", "%s") if self.postgres else sql, params)


class Store:
    def __init__(self, *, identity, sqlite_path=None, dsn=None):
        require(isinstance(identity, str))
        try:
            self.identity = str(uuid.UUID(identity))
        except ValueError:
            raise TwinError("INVALID_AUTHORITY") from None
        require((sqlite_path is None) != (dsn is None), "EXPLICIT_AUTHORITY_REQUIRED")
        self.path = Path(sqlite_path) if sqlite_path is not None else None
        require(self.path is None or self.path.is_absolute(), "ABSOLUTE_SQLITE_PATH_REQUIRED")
        self.dsn = dsn

    @contextmanager
    def tx(self, *, write=False, install=False):
        # Exclusive write transaction across replicas. The schema and authority
        # are independent of the Managed Runtime v3 registry.
        if self.path is not None:
            if not install:
                require(self.path.is_file() and not self.path.is_symlink(), "AUTHORITY_NOT_INITIALIZED", 503)
            else:
                require(not self.path.exists() and not self.path.is_symlink(), "AUTHORITY_ALREADY_EXISTS", 409)
            raw = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            try:
                raw.execute("PRAGMA foreign_keys=ON")
                raw.execute("BEGIN IMMEDIATE" if write or install else "BEGIN")
                c = Connection(raw, False)
                if not install:
                    self._check(c)
                yield c
                raw.commit()
            except BaseException:
                raw.rollback()
                raise
            finally:
                raw.close()
        else:
            # Imported only in distributed mode. No fallback to local SQLite.
            try:
                import psycopg
                with psycopg.connect(self.dsn, connect_timeout=5, autocommit=True) as raw, raw.transaction():
                    raw.execute("SET LOCAL lock_timeout='15s'")
                    raw.execute("SET LOCAL statement_timeout='30s'")
                    raw.execute("SET LOCAL idle_in_transaction_session_timeout='60s'")
                    if write or install:
                        raw.execute("SELECT pg_advisory_xact_lock(342499381208112601)")
                    if install:
                        raw.execute("CREATE SCHEMA qa_temporal_twin")
                    raw.execute("SET LOCAL search_path TO qa_temporal_twin, pg_catalog")
                    c = Connection(raw, True)
                    if not install:
                        self._check(c)
                    yield c
            except ImportError:
                raise TwinError("POSTGRES_DRIVER_REQUIRED", 503) from None
            except psycopg.Error:
                raise TwinError("AUTHORITY_UNAVAILABLE", 503) from None

    def _check(self, c):
        row = c.execute("SELECT identity FROM twin_authority WHERE singleton=1").fetchone()
        require(row and row[0] == self.identity, "AUTHORITY_MISMATCH", 503)

    def initialize(self):
        with self.tx(install=True) as c:
            for stmt in DDL:
                c.execute(stmt)
            c.execute("INSERT INTO twin_authority VALUES (1,?)", (self.identity,))

    def ready(self):
        with self.tx() as c:
            c.execute("SELECT id FROM twins LIMIT 0")

    def _snap(self, c, twin, ident):
        sha(ident)
        row = c.execute("SELECT body FROM snapshots WHERE twin=? AND id=?", (twin, ident)).fetchone()
        require(row, "SNAPSHOT_NOT_FOUND", 404)
        doc = decode(row[0], MAX_SNAPSHOT)
        require(digest(doc) == ident and doc["twin"] == twin, "SNAPSHOT_INTEGRITY_ERROR", 503)
        return {"id": ident, **doc}

    def _head(self, c, twin, branch):
        row = c.execute("SELECT mode,head FROM branches WHERE twin=? AND name=?", (twin, branch)).fetchone()
        require(row, "BRANCH_NOT_FOUND", 404)
        return row[0], self._snap(c, twin, row[1])

    def _receipt(self, c, twin, actor, request, payload):
        existing = c.execute("SELECT payload,snapshot FROM receipts WHERE twin=? AND actor=? AND request=?",
                             (twin, actor, request)).fetchone()
        if existing:
            require(existing[0] == payload, "IDEMPOTENCY_CONFLICT", 409)
            return {"snapshot": existing[1], "replayed": True}
        return None

    def _append(self, c, twin, branch, mode, parent, at, state, change, request, actor, payload, *,
                new_branch=False, predictions=None):
        require(c.execute("SELECT COUNT(*) FROM snapshots WHERE twin=?", (twin,)).fetchone()[0] < MAX_RECORDS,
                "HISTORY_QUOTA", 409)
        if new_branch:
            require(c.execute("SELECT COUNT(*) FROM branches WHERE twin=?", (twin,)).fetchone()[0] < MAX_BRANCHES,
                    "BRANCH_QUOTA", 409)
            require(not c.execute("SELECT head FROM branches WHERE twin=? AND name=?", (twin, branch)).fetchone(),
                    "BRANCH_EXISTS", 409)
        doc = {"format": 1, "twin": twin, "branch": branch, "mode": mode, "parent": parent,
               "time": at, "recorded_at": now(), "graph": state, "change": change,
               "predictions": predictions or {}}
        body = canonical(doc)
        ident = hashlib.sha256(body.encode()).hexdigest()
        c.execute("INSERT INTO snapshots VALUES(?,?,?,?)", (ident, twin, body, parent))
        if new_branch:
            c.execute("INSERT INTO branches VALUES(?,?,?,?)", (twin, branch, mode, ident))
        else:
            updated = c.execute("UPDATE branches SET head=? WHERE twin=? AND name=? AND head=?",
                                (ident, twin, branch, parent))
            require(updated.rowcount == 1, "STALE_HEAD", 409)
        c.execute("INSERT INTO receipts VALUES(?,?,?,?,?)", (twin, actor, request, payload, ident))
        return {"snapshot": ident, "replayed": False}

    def create(self, twin, actor, body):
        twin, actor = name(twin), name(actor)
        exact(body, ("request_id", "time", "graph"))
        request, at = key(body["request_id"]), observed_time(body["time"])
        state = graph(body["graph"], at)
        payload = digest(["create", body])
        with self.tx(write=True) as c:
            replay = self._receipt(c, twin, actor, request, payload)
            if replay:
                return replay
            require(not c.execute("SELECT id FROM twins WHERE id=?", (twin,)).fetchone(), "TWIN_EXISTS", 409)
            require(c.execute("SELECT COUNT(*) FROM twins").fetchone()[0] < MAX_TWINS, "TWIN_QUOTA", 409)
            c.execute("INSERT INTO twins VALUES(?,?)", (twin, now()))
            return self._append(c, twin, "actual", "observed", None, at, state,
                                {"kind": "create", "actor": actor, "request": request}, request, actor,
                                payload, new_branch=True)

    def evolve(self, twin, actor, branch, body):
        twin, actor, branch = name(twin), name(actor), name(branch)
        exact(body, ("request_id", "expected_head", "time", "graph"), ("sprint_ref", "artifact"))
        request, expected = key(body["request_id"]), sha(body["expected_head"])
        evidence = {}
        if "sprint_ref" in body:
            evidence["sprint_ref"] = key(body["sprint_ref"])
        if "artifact" in body:
            evidence["artifact"] = sha(body["artifact"])
        payload = digest(["evolve", branch, body])
        with self.tx(write=True) as c:
            replay = self._receipt(c, twin, actor, request, payload)
            if replay:
                return replay
            mode, base = self._head(c, twin, branch)
            require(mode != "forecast", "FORECAST_IMMUTABLE", 409)
            require(base["id"] == expected, "STALE_HEAD", 409)
            at = observed_time(body["time"]) if mode == "observed" else instant(body["time"])
            require(at >= base["time"], "TIME_REGRESSION", 409)
            state = graph(body["graph"], at, base["graph"])
            return self._append(c, twin, branch, mode, expected, at, state,
                                {"kind": "evolve", "actor": actor, "request": request, **evidence},
                                request, actor, payload)

    def observe(self, twin, source, body):
        twin, source = name(twin), name(source)
        exact(body, ("event_id", "observed_at", "node", "measurements"), ("expected_head",))
        event, at, ident = key(body["event_id"]), observed_time(body["observed_at"]), name(body["node"])
        values = body["measurements"]
        require(isinstance(values, dict) and 1 <= len(values) <= MAX_METRICS, "METRIC_LIMIT", 413)
        for metric, value in values.items():
            key(metric)
            measurement(value)
        if "expected_head" in body:
            sha(body["expected_head"])
        # Identity is provided by the authentication policy, never by the caller.
        payload = digest(["observe", body])
        with self.tx(write=True) as c:
            replay = self._receipt(c, twin, source, event, payload)
            if replay:
                return replay
            _, base = self._head(c, twin, "actual")
            if "expected_head" in body:
                require(base["id"] == body["expected_head"], "STALE_HEAD", 409)
            state = base["graph"]
            node = state["nodes"].get(ident)
            accepted = []
            rejected = []
            if node is None or at <= node["active_since"]:
                # Late or boundary-time evidence for a retired/not-yet-active incarnation is
                # retained but cannot mutate another incarnation's state.
                rejected = sorted(values)
            else:
                metrics = node["metrics"]
                for metric, value in sorted(values.items()):
                    prior = metrics.get(metric)
                    event_order = (at, source, event)
                    # A deterministic tie break, not a claim of scientific
                    # preference. Evidence remains preserved in every snapshot.
                    if prior and event_order <= (prior["observed_at"], prior["source"], prior["event"]):
                        rejected.append(metric)
                        continue
                    metrics[metric] = {**value, "observed_at": at, "source": source, "event": event}
                    accepted.append(metric)
                require(len(metrics) <= MAX_METRICS, "METRIC_LIMIT", 413)
            change = {"kind": "observe", "source": source, "event": event, "observed_at": at,
                      "node": ident, "measurements": values, "applied": accepted, "not_applied": rejected}
            return self._append(c, twin, "actual", "observed", base["id"], max(at, base["time"]), state,
                                change, event, source, payload)

    def fork(self, twin, actor, body):
        twin, actor = name(twin), name(actor)
        exact(body, ("request_id", "branch", "base"))
        request, branch, base_id = key(body["request_id"]), name(body["branch"]), sha(body["base"])
        require(branch != "actual", "RESERVED_BRANCH", 409)
        payload = digest(["fork", body])
        with self.tx(write=True) as c:
            replay = self._receipt(c, twin, actor, request, payload)
            if replay:
                return replay
            base = self._snap(c, twin, base_id)
            require(base["mode"] != "forecast", "FORECAST_NOT_OBSERVATION", 409)
            return self._append(c, twin, branch, "simulation", base_id, base["time"], base["graph"],
                                {"kind": "fork", "actor": actor, "request": request},
                                request, actor, payload, new_branch=True)

    def _sample_pair(self, c, twin, base, node, metric):
        new = base["graph"]["nodes"].get(node, {}).get("metrics", {}).get(metric)
        require(new is not None, "INSUFFICIENT_EVIDENCE", 409)
        require(type(new["value"]) in (int, float), "NONNUMERIC_EVIDENCE", 409)
        current = base
        for _ in range(MAX_FORECAST_SCAN):
            if not current["parent"]:
                break
            current = self._snap(c, twin, current["parent"])
            candidate = current["graph"]["nodes"].get(node)
            if not candidate or any(candidate[k] != base["graph"]["nodes"][node][k]
                                    for k in ("active_since", "kind", "module")):
                break
            old = candidate["metrics"].get(metric)
            if old and old["observed_at"] < new["observed_at"]:
                require(old["unit"] == new["unit"] and old["source"] == new["source"]
                        and type(old["value"]) in (int, float), "INCOMPATIBLE_EVIDENCE", 409)
                return old, new, current["id"]
        raise TwinError("INSUFFICIENT_EVIDENCE", 409)

    def forecast(self, twin, actor, body):
        twin, actor = name(twin), name(actor)
        exact(body, ("request_id", "branch", "base", "time", "targets"))
        request, branch, base_id = key(body["request_id"]), name(body["branch"]), sha(body["base"])
        require(branch != "actual", "RESERVED_BRANCH", 409)
        at = instant(body["time"])
        targets = body["targets"]
        require(isinstance(targets, list) and 1 <= len(targets) <= MAX_FORECAST_TARGETS, "FORECAST_LIMIT", 413)
        pairs = []
        for t in targets:
            exact(t, ("node", "metric"))
            pairs.append((name(t["node"]), key(t["metric"])))
        require(len(set(pairs)) == len(pairs), "DUPLICATE_TARGET")
        payload = digest(["forecast", body])
        with self.tx(write=True) as c:
            replay = self._receipt(c, twin, actor, request, payload)
            if replay:
                return replay
            base = self._snap(c, twin, base_id)
            require(base["mode"] == "observed", "OBSERVED_BASE_REQUIRED", 409)
            require(dt(base["time"]) < dt(at) <= dt(base["time"]) + timedelta(days=MAX_FORECAST_DAYS),
                    "FORECAST_HORIZON", 409)
            predictions = {}
            for node, metric in pairs:
                old, new, prior = self._sample_pair(c, twin, base, node, metric)
                delta = (dt(new["observed_at"]) - dt(old["observed_at"])).total_seconds()
                horizon = (dt(at) - dt(new["observed_at"])).total_seconds()
                require(0 < delta and 0 < horizon <= MAX_FORECAST_DAYS * 86400, "FORECAST_HORIZON", 409)
                try:
                    result = float(new["value"]) + (float(new["value"]) - float(old["value"])) * horizon / delta
                except (OverflowError, ValueError):
                    raise TwinError("NONFINITE_FORECAST", 409) from None
                require(math.isfinite(result), "NONFINITE_FORECAST", 409)
                predictions.setdefault(node, {})[metric] = {"value": result, "unit": new["unit"],
                    "model": "two-point-linear-v1", "source": new["source"],
                    "samples": [prior, base_id], "sample_times": [old["observed_at"], new["observed_at"]],
                    "uncertainty": "unquantified", "validated": False}
            return self._append(c, twin, branch, "forecast", base_id, at, base["graph"],
                                {"kind": "forecast", "actor": actor, "request": request},
                                request, actor, payload, new_branch=True, predictions=predictions)

    def head(self, twin, branch):
        with self.tx() as c:
            return self._head(c, name(twin), name(branch))[1]

    def snapshot(self, twin, ident):
        with self.tx() as c:
            return self._snap(c, name(twin), sha(ident))

    def history(self, twin, branch, limit=50, before=None):
        require(type(limit) is int and 1 <= limit <= 100)
        twin, branch = name(twin), name(branch)
        with self.tx() as c:
            _, cur = self._head(c, twin, branch)
            if before is not None:
                # Cursor must lie in the selected branch's lineage.
                sha(before)
                while cur["id"] != before and cur["parent"]:
                    cur = self._snap(c, twin, cur["parent"])
                require(cur["id"] == before, "CURSOR_NOT_IN_LINEAGE", 404)
                cur = self._snap(c, twin, cur["parent"]) if cur["parent"] else None
            out = []
            while cur and len(out) < limit:
                out.append({k: cur[k] for k in ("id", "branch", "mode", "parent", "time", "recorded_at")})
                cur = self._snap(c, twin, cur["parent"]) if cur["parent"] else None
            return {"snapshots": out, "next_before": out[-1]["id"] if cur else None}

    def plan(self, twin, branch, pinned=None):
        snap = self.snapshot(twin, pinned) if pinned else self.head(twin, branch)
        require(snap["branch"] == branch, "SNAPSHOT_BRANCH_MISMATCH", 409)
        return {"snapshot": snap["id"], "twin": snap["twin"], "branch": snap["branch"], "mode": snap["mode"],
                "time": snap["time"], "nodes": [{"id": k, "module": v["module"]}
                                                for k, v in sorted(snap["graph"]["nodes"].items())]}

    def projection(self, twin, ident, node):
        snap = self.snapshot(twin, ident)
        node = name(node)
        n = snap["graph"]["nodes"].get(node)
        require(n is not None, "NODE_NOT_FOUND", 404)
        result = {"snapshot": ident, "mode": snap["mode"], "time": snap["time"], "node": node, "state": n,
                  "edges": [e for e in snap["graph"]["edges"] if node in (e["from"], e["to"])],
                  "predictions": snap["predictions"].get(node, {})}
        if n["kind"] == "organ-model":
            from .temporal_twin_organs import model_projection
            result["organ_model"] = model_projection(snap["graph"], node)
        return result
