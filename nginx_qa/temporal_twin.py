"""Opt-in temporal twin domain; no import-time I/O or second sprint scheduler.

Only structured, bounded model parameters and content digests cross this boundary.
Source observations are facts about measurements, not validated biological claims.
"""
from __future__ import annotations

from contextlib import contextmanager, closing
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
from typing import Any, Callable

MAX_COMPONENTS = 32
MAX_EDGES = 128
MAX_SIGNALS = 128
MAX_BYTES = 128 * 1024
SLUG = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
IMAGE = re.compile(r"[a-z0-9][a-z0-9./:_-]{0,180}@sha256:[0-9a-f]{64}\Z")
NATIVE_ID = re.compile(r"[a-zA-Z0-9_-]{1,128}\Z")
UTC = timezone.utc


class TwinError(ValueError):
    def __init__(self, code: str, status: int = 400):
        super().__init__(code)
        self.code, self.status = code, status


def require(condition: bool, code: str = "TWIN_INVALID", status: int = 400):
    if not condition:
        raise TwinError(code, status)


def obj(value: Any, keys: set[str]):
    require(isinstance(value, dict) and set(value) == keys)
    return value


def slug(value: Any) -> str:
    require(isinstance(value, str) and SLUG.fullmatch(value) is not None)
    return value


def native_id(value: Any) -> str:
    require(isinstance(value, str) and NATIVE_ID.fullmatch(value) is not None)
    return value


def digest(value: Any) -> str:
    require(isinstance(value, str) and DIGEST.fullmatch(value) is not None)
    return value


def canonical(value: Any) -> str:
    try:
        result = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    except (TypeError, ValueError, RecursionError) as exc:
        raise TwinError("TWIN_INVALID_JSON") from exc
    require(len(result) <= MAX_BYTES, "TWIN_PAYLOAD_TOO_LARGE", 413)
    return result


def hash_value(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("ascii")).hexdigest()


def timestamp(value: Any) -> str:
    require(isinstance(value, str) and len(value) <= 40 and "T" in value)
    try:
        t = datetime.fromisoformat(value.replace("Z", "+00:00"))
        require(t.tzinfo is not None)
        return t.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    except (ValueError, OverflowError) as exc:
        raise TwinError("TWIN_INVALID_TIME") from exc


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def signals(value: Any) -> dict:
    require(isinstance(value, dict) and len(value) <= MAX_SIGNALS)
    for k, v in value.items():
        slug(k)
        require(type(v) in (int, float, bool))
        require(type(v) is bool or (abs(v) <= 1e100 and math.isfinite(v)))
    return dict(value)


def refs(value: Any) -> list[str]:
    require(isinstance(value, list) and len(value) <= 128)
    result = [digest(i) for i in value]
    require(len(set(result)) == len(result))
    return sorted(result)


def graph(value: Any) -> dict:
    obj(value, {"components", "edges"})
    components, edges = value["components"], value["edges"]
    require(isinstance(components, list) and len(components) <= MAX_COMPONENTS)
    require(isinstance(edges, list) and len(edges) <= MAX_EDGES)
    ids = set()
    normalized = []
    for component in components:
        obj(component, {"id", "image", "port", "parameters", "artifactRefs"})
        ident = slug(component["id"])
        require(ident not in ids)
        ids.add(ident)
        image = component["image"]
        require(isinstance(image, str) and IMAGE.fullmatch(image) is not None)
        port = component["port"]
        require(port is None or (type(port) is int and 1024 <= port <= 65535))
        normalized.append({"id": ident, "image": image, "port": port,
                           "parameters": signals(component["parameters"]),
                           "artifactRefs": refs(component["artifactRefs"])})
    by_id = {c["id"]: c for c in normalized}
    seen = set()
    links = []
    for edge in edges:
        obj(edge, {"from", "to", "channel"})
        source, target, channel = slug(edge["from"]), slug(edge["to"]), slug(edge["channel"])
        require(source in ids and target in ids and source != target and by_id[target]["port"] is not None)
        key = (source, target, channel)
        require(key not in seen)
        seen.add(key)
        links.append({"from": source, "to": target, "channel": channel})
    return {"components": sorted(normalized, key=lambda c: c["id"]),
            "edges": sorted(links, key=lambda e: (e["from"], e["to"], e["channel"]))}


def model(value: Any) -> dict:
    obj(value, {"graph", "signals", "artifactRefs"})
    result = {"graph": graph(value["graph"]), "signals": signals(value["signals"]),
              "artifactRefs": refs(value["artifactRefs"])}
    canonical(result)
    return result


def utc_now() -> datetime:
    return datetime.now(UTC)


class TwinStore:
    """SQLite transactions fence head changes and event idempotency across processes.

    The directory must be explicitly provisioned and private by the operator.
    SQLite is an application ledger, not a medical-data vault or an access-control
    substitute. Only a single durable filesystem is supported (not NFS).
    """
    def __init__(self, database: Path | str, clock: Callable[[], datetime] = utc_now):
        self.database = Path(database)
        self.clock = clock
        require(self.database.is_absolute() and self.database.parent.is_dir(),
                "TWIN_STORAGE_NOT_CONFIGURED", 503)
        require(not self.database.is_symlink() and self.database.parent.resolve() == self.database.parent,
                "TWIN_STORAGE_UNSAFE", 503)
        if os.name == "posix":
            require(self.database.parent.stat().st_mode & 0o077 == 0, "TWIN_STORAGE_NOT_PRIVATE", 503)
        if not self.database.exists():
            try:
                fd = os.open(self.database, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                os.close(fd)
            except FileExistsError:
                pass
        require(self.database.is_file() and not self.database.is_symlink(), "TWIN_STORAGE_UNSAFE", 503)
        if os.name == "posix":
            require(self.database.stat().st_mode & 0o077 == 0, "TWIN_STORAGE_NOT_PRIVATE", 503)
        with closing(self._connect()) as conn:
            require(conn.execute("PRAGMA user_version").fetchone()[0] in (0, 1), "TWIN_STORAGE_VERSION_UNSUPPORTED", 503)
            conn.executescript("""
              CREATE TABLE IF NOT EXISTS twins(
                project TEXT, twin TEXT, head TEXT NOT NULL, revision INTEGER NOT NULL,
                PRIMARY KEY(project,twin));
              CREATE TABLE IF NOT EXISTS snapshots(
                project TEXT, twin TEXT, id TEXT, body TEXT NOT NULL,
                PRIMARY KEY(project,twin,id));
              CREATE TABLE IF NOT EXISTS events(
                project TEXT,twin TEXT,scope TEXT,event TEXT,fingerprint TEXT NOT NULL,
                receipt TEXT NOT NULL, PRIMARY KEY(project,twin,scope,event));
              CREATE TABLE IF NOT EXISTS consents(
                project TEXT,twin TEXT,source TEXT,body TEXT NOT NULL,
                PRIMARY KEY(project,twin,source));
              CREATE TABLE IF NOT EXISTS observations(
                project TEXT,twin TEXT,source TEXT,event TEXT,body TEXT NOT NULL,
                measured TEXT NOT NULL, PRIMARY KEY(project,twin,source,event));
              CREATE TABLE IF NOT EXISTS proposals(
                project TEXT,twin TEXT,id TEXT,body TEXT NOT NULL,
                PRIMARY KEY(project,twin,id));
              CREATE TABLE IF NOT EXISTS information_requests(
                project TEXT,twin TEXT,source TEXT,id TEXT,body TEXT NOT NULL,
                PRIMARY KEY(project,twin,source,id));
              CREATE TRIGGER IF NOT EXISTS information_immutable_update BEFORE UPDATE ON information_requests BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS information_immutable_delete BEFORE DELETE ON information_requests BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TABLE IF NOT EXISTS proposal_bindings(
                project TEXT,twin TEXT,id TEXT,proposal TEXT,sprint TEXT,body TEXT NOT NULL,
                PRIMARY KEY(project,twin,id),UNIQUE(project,twin,proposal,sprint));
              CREATE TRIGGER IF NOT EXISTS bindings_immutable_update BEFORE UPDATE ON proposal_bindings BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS bindings_immutable_delete BEFORE DELETE ON proposal_bindings BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TABLE IF NOT EXISTS audit(
                seq INTEGER PRIMARY KEY AUTOINCREMENT, project TEXT,twin TEXT,
                action TEXT NOT NULL, reference TEXT NOT NULL, recorded TEXT NOT NULL);
              CREATE INDEX IF NOT EXISTS twin_observations_time ON observations(project,twin,measured);
              CREATE INDEX IF NOT EXISTS twin_audit_lookup ON audit(project,twin,seq);
              CREATE TRIGGER IF NOT EXISTS snapshots_immutable_update BEFORE UPDATE ON snapshots BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS snapshots_immutable_delete BEFORE DELETE ON snapshots BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS proposals_immutable_update BEFORE UPDATE ON proposals BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS proposals_immutable_delete BEFORE DELETE ON proposals BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS observations_immutable_update BEFORE UPDATE ON observations BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS observations_immutable_delete BEFORE DELETE ON observations BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS events_immutable_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS events_immutable_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS audit_immutable_update BEFORE UPDATE ON audit BEGIN SELECT RAISE(ABORT,'immutable'); END;
              CREATE TRIGGER IF NOT EXISTS audit_immutable_delete BEFORE DELETE ON audit BEGIN SELECT RAISE(ABORT,'immutable'); END;
              PRAGMA user_version=1;
            """)

    def _connect(self):
        conn = sqlite3.connect(self.database, timeout=10, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    @contextmanager
    def _transaction(self):
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def _now(self) -> str:
        return timestamp(self.clock().isoformat())

    @staticmethod
    def _identity(project, twin):
        return slug(project), slug(twin)

    def _head(self, conn, project, twin):
        row = conn.execute("SELECT head,revision FROM twins WHERE project=? AND twin=?", (project,twin)).fetchone()
        require(row is not None, "TWIN_NOT_FOUND", 404)
        return row

    def _snapshot(self, conn, project, twin, ident):
        row = conn.execute("SELECT body FROM snapshots WHERE project=? AND twin=? AND id=?", (project,twin,digest(ident))).fetchone()
        require(row is not None, "TWIN_SNAPSHOT_NOT_FOUND", 404)
        body = json.loads(row["body"])
        require(hash_value(body) == ident and body["project"] == project and body["twin"] == twin,
                "TWIN_LEDGER_CORRUPT", 503)
        return {"id": ident, **body}

    def _write_snapshot(self, conn, project, twin, *, parent, revision, time, kind, state, evidence, observation_cursor=None):
        watermark=conn.execute("SELECT COALESCE(MAX(rowid),0) FROM observations WHERE project=? AND twin=?",(project,twin)).fetchone()[0]
        previous_artifacts={"global":[],"components":{}}
        if parent:
            previous_state=self._snapshot(conn,project,twin,parent)["state"]
            previous_artifacts={"global":previous_state["artifactRefs"],
                                "components":{c["id"]:c["artifactRefs"] for c in previous_state["graph"]["components"]}}
        body = {"schemaVersion": 1, "previousArtifacts":previous_artifacts, "observationCursor":watermark if observation_cursor is None else observation_cursor, "project": project, "twin": twin, "parent": parent,
                "revision": revision, "logicalTime": time, "recordedAt": self._now(),
                "kind": kind, "state": state, "evidence": evidence}
        ident = hash_value(body)
        conn.execute("INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?)", (project,twin,ident,canonical(body)))
        return {"id": ident, **body}

    def _audit(self, conn, p,t,action,ref):
        conn.execute("INSERT INTO audit(project,twin,action,reference,recorded) VALUES(?,?,?,?,?)",
                     (p,t,action,ref,self._now()))

    def _replay(self, conn,p,t,scope,event,request):
        row = conn.execute("SELECT fingerprint,receipt FROM events WHERE project=? AND twin=? AND scope=? AND event=?",
                           (p,t,scope,event)).fetchone()
        if row is not None:
            require(row["fingerprint"] == hash_value(request), "TWIN_IDEMPOTENCY_CONFLICT", 409)
            return json.loads(row["receipt"])
        return None

    def _receipt(self, conn,p,t,scope,event,request,result):
        conn.execute("INSERT INTO events VALUES(?,?,?,?,?,?)",
                     (p,t,scope,event,hash_value(request),canonical(result)))
        self._audit(conn,p,t,scope,hash_value(result))
        return result

    def _advance(self, conn,p,t,old,snapshot):
        count = conn.execute("UPDATE twins SET head=?,revision=? WHERE project=? AND twin=? AND head=? AND revision=?",
                             (snapshot["id"],old["revision"]+1,p,t,old["head"],old["revision"])).rowcount
        require(count == 1, "TWIN_HEAD_MOVED", 409)

    def create(self, project,twin,request):
        p,t = self._identity(project,twin)
        obj(request, {"requestId","logicalTime","state"})
        event = slug(request["requestId"])
        logical = timestamp(request["logicalTime"])
        require(logical <= self._now(), "TWIN_FUTURE_REQUIRES_FORECAST")
        state = model(request["state"])
        req = {"logicalTime": logical, "state": state}
        with self._transaction() as conn:
            old = self._replay(conn,p,t,"create",event,req)
            if old is not None: return old
            require(conn.execute("SELECT 1 FROM twins WHERE project=? AND twin=?", (p,t)).fetchone() is None,
                    "TWIN_EXISTS",409)
            snap = self._write_snapshot(conn,p,t,parent=None,revision=1,time=logical,
                                        kind="reconstructed",state=state,evidence={"type":"initial-model"})
            conn.execute("INSERT INTO twins VALUES(?,?,?,1)",(p,t,snap["id"]))
            return self._receipt(conn,p,t,"create",event,req,snap)

    def head(self,project,twin):
        p,t = self._identity(project,twin)
        with self._transaction() as conn:
            row = self._head(conn,p,t)
            snap = self._snapshot(conn,p,t,row["head"])
            require(snap["revision"] == row["revision"], "TWIN_LEDGER_CORRUPT",503)
            return snap

    def snapshot(self,project,twin,ident):
        p,t = self._identity(project,twin)
        with self._transaction() as conn:
            self._head(conn,p,t)
            return self._snapshot(conn,p,t,ident)

    def history(self,project,twin,after=0,limit=100):
        p,t = self._identity(project,twin)
        require(type(after) is int and 0 <= after <= 2**63-1 and type(limit) is int and 1 <= limit <= 100)
        with self._transaction() as conn:
            head = self._head(conn,p,t)
            rows = conn.execute("SELECT seq,action,reference,recorded FROM audit WHERE project=? AND twin=? AND seq>? ORDER BY seq LIMIT ?",
                                (p,t,after,limit)).fetchall()
            return {"head":head["head"],"revision":head["revision"],"audit":[dict(row) for row in rows]}

    def timeline(self,project,twin,after=0,limit=100):
        p,t = self._identity(project,twin)
        require(type(after) is int and 0 <= after <= 2**63-1 and type(limit) is int and 1 <= limit <= 100)
        with self._transaction() as conn:
            head = self._head(conn,p,t)
            rows = conn.execute("SELECT rowid AS seq,id FROM snapshots WHERE project=? AND twin=? AND rowid>? ORDER BY rowid LIMIT ?",
                                (p,t,after,limit)).fetchall()
            return {"head":head["head"],"snapshots":[{"cursor":row["seq"], **self._snapshot(conn,p,t,row["id"])} for row in rows]}

    def observations(self,project,twin,after=0,limit=100):
        p,t = self._identity(project,twin)
        require(type(after) is int and 0 <= after <= 2**63-1 and type(limit) is int and 1 <= limit <= 100)
        with self._transaction() as conn:
            self._head(conn,p,t)
            rows=conn.execute("SELECT rowid AS seq,body FROM observations WHERE project=? AND twin=? AND rowid>? ORDER BY rowid LIMIT ?",
                              (p,t,after,limit)).fetchall()
            return {"observations":[{"cursor":row["seq"],**json.loads(row["body"])} for row in rows]}

    def consent(self,project,twin,source,request):
        p,t = self._identity(project,twin); source=slug(source)
        obj(request,{"requestId","enabled","autoSync","expiresAt","signals","allowArtifacts"})
        event=slug(request["requestId"])
        enabled, auto = request["enabled"],request["autoSync"]
        allow_artifacts=request["allowArtifacts"]
        require(type(allow_artifacts) is bool)
        require(type(enabled) is bool and type(auto) is bool and (enabled or not auto))
        expires=timestamp(request["expiresAt"])
        names=request["signals"]
        require(isinstance(names,list) and len(names)<=MAX_SIGNALS)
        names=[slug(x) for x in names]; require(len(set(names))==len(names))
        req={"enabled":enabled,"autoSync":auto,"expiresAt":expires,"signals":sorted(names),"allowArtifacts":allow_artifacts}
        with self._transaction() as conn:
            self._head(conn,p,t)
            old=self._replay(conn,p,t,"consent:"+source,event,req)
            if old is not None: return old
            require(not enabled or expires>self._now(),"TWIN_CONSENT_EXPIRED",403)
            body={**req,"source":source,"recordedAt":self._now()}
            conn.execute("INSERT INTO consents VALUES(?,?,?,?) ON CONFLICT(project,twin,source) DO UPDATE SET body=excluded.body",
                         (p,t,source,canonical(body)))
            return self._receipt(conn,p,t,"consent:"+source,event,req,body)

    def _active_consent(self,conn,p,t,source):
        row=conn.execute("SELECT body FROM consents WHERE project=? AND twin=? AND source=?",(p,t,source)).fetchone()
        require(row is not None,"TWIN_CONSENT_REQUIRED",403)
        consent=json.loads(row["body"])
        require(consent["enabled"] and consent["expiresAt"]>self._now(),"TWIN_CONSENT_REQUIRED",403)
        return consent

    def request_information(self,project,twin,source,request):
        """Request model parameters from an authorized source, not a real-world action."""
        p,t=self._identity(project,twin);source=slug(source)
        obj(request,{"requestId","signals","expiresAt"})
        event=slug(request["requestId"]); expires=timestamp(request["expiresAt"])
        names=request["signals"];require(isinstance(names,list) and 1<=len(names)<=MAX_SIGNALS)
        names=sorted(slug(x) for x in names);require(len(set(names))==len(names))
        req={"signals":names,"expiresAt":expires}
        with self._transaction() as conn:
            self._head(conn,p,t)
            old=self._replay(conn,p,t,"information:"+source,event,req)
            if old is not None:return old
            consent=self._active_consent(conn,p,t,source)
            require(set(names)<=set(consent["signals"]) and self._now()<expires<=consent["expiresAt"],
                    "TWIN_SIGNAL_NOT_CONSENTED",403)
            body={"requestId":event,"source":source,**req}
            conn.execute("INSERT INTO information_requests VALUES(?,?,?,?,?)",(p,t,source,event,canonical(body)))
            return self._receipt(conn,p,t,"information:"+source,event,req,body)

    def source_requests(self,project,twin,source,after=0,limit=100):
        p,t=self._identity(project,twin);source=slug(source)
        require(type(after) is int and 0<=after<=2**63-1 and type(limit) is int and 1<=limit<=100)
        with self._transaction() as conn:
            self._head(conn,p,t);consent=self._active_consent(conn,p,t,source)
            rows=conn.execute("""SELECT r.rowid AS cursor,r.body FROM information_requests r
                WHERE r.project=? AND r.twin=? AND r.source=? AND r.rowid>? AND NOT EXISTS
                (SELECT 1 FROM events e WHERE e.project=r.project AND e.twin=r.twin AND e.scope=? AND e.event=r.id)
                ORDER BY r.rowid LIMIT ?""",(p,t,source,after,"information-fulfilled:"+source,limit)).fetchall()
            return {"requests":[{"cursor":row["cursor"],**item} for row in rows
                    if (item:=json.loads(row["body"]))["expiresAt"]>self._now() and set(item["signals"])<=set(consent["signals"])],
                    "nextCursor":rows[-1]["cursor"] if rows else after}

    def observe(self,project,twin,source,request):
        p,t=self._identity(project,twin); source=slug(source)
        required={"eventId","measuredAt","signals","artifactRefs"}
        require(isinstance(request,dict) and set(request) in (required, required|{"informationRequestId"}))
        info=slug(request["informationRequestId"]) if "informationRequestId" in request else None
        event=slug(request["eventId"]); measured=timestamp(request["measuredAt"])
        sig=signals(request["signals"]); artifacts=refs(request["artifactRefs"])
        require(bool(sig or artifacts),"TWIN_EMPTY_OBSERVATION")
        req={"measuredAt":measured,"signals":sig,"artifactRefs":artifacts}
        if info is not None:req["informationRequestId"]=info
        with self._transaction() as conn:
            old_head=self._head(conn,p,t)
            consent=self._active_consent(conn,p,t,source)
            require(set(sig)<=set(consent["signals"]) and (not artifacts or consent["allowArtifacts"]),"TWIN_SIGNAL_NOT_CONSENTED",403)
            old=self._replay(conn,p,t,"observe:"+source,event,req)
            if old is not None: return old
            require(measured<=self._now(),"TWIN_FUTURE_OBSERVATION")
            if info is not None:
                row=conn.execute("SELECT body FROM information_requests WHERE project=? AND twin=? AND source=? AND id=?",
                    (p,t,source,info)).fetchone()
                require(row is not None,"TWIN_INFORMATION_REQUEST_NOT_FOUND",404)
                demand=json.loads(row["body"])
                require(demand["expiresAt"]>self._now() and set(demand["signals"])<=set(sig),
                        "TWIN_INFORMATION_REQUEST_NOT_SATISFIED",409)
                require(conn.execute("SELECT 1 FROM events WHERE project=? AND twin=? AND scope=? AND event=?",
                    (p,t,"information-fulfilled:"+source,info)).fetchone() is None,"TWIN_INFORMATION_REQUEST_ALREADY_FULFILLED",409)
            original=self._snapshot(conn,p,t,old_head["head"])
            observation={**req,"recordedAt":self._now(),"source":source,"eventId":event}
            conn.execute("INSERT INTO observations VALUES(?,?,?,?,?,?)",
                         (p,t,source,event,canonical(observation),measured))
            receipt={"eventId":event,"observationId":hash_value(observation),"disposition":"recorded_pending",
                     "head":original["id"]}
            same_time=conn.execute("SELECT body FROM observations WHERE project=? AND twin=? AND measured=? AND NOT (source=? AND event=?) LIMIT 1001",
                                   (p,t,measured,source,event)).fetchall()
            conflict=len(same_time)>1000 or any(
                any(k in old["signals"] and (type(old["signals"][k])!=type(v) or old["signals"][k]!=v) for k,v in sig.items())
                for old in (json.loads(row["body"]) for row in same_time))
            if measured<original["logicalTime"]:
                receipt["disposition"]="recorded_late"
            elif conflict:
                receipt["disposition"]="recorded_conflict"
            elif consent["autoSync"]:
                state=original["state"]
                state={**state,"signals":{**state["signals"],**sig},
                       "artifactRefs":sorted(set(state["artifactRefs"]+artifacts))}
                state=model(state)
                snap=self._write_snapshot(conn,p,t,parent=original["id"],revision=old_head["revision"]+1,
                    time=measured,kind="observed-update",state=state,
                    evidence={"type":"observation","source":source,"eventId":event,"observationId":receipt["observationId"]})
                self._advance(conn,p,t,old_head,snap)
                receipt.update(disposition="synchronized",head=snap["id"])
            if info is not None:
                self._receipt(conn,p,t,"information-fulfilled:"+source,info,req,{"eventId":event,"requestId":info})
            return self._receipt(conn,p,t,"observe:"+source,event,req,receipt)

    def propose(self,project,twin,request):
        """The resulting digest is the exact native managed sprint result marker."""
        p,t=self._identity(project,twin)
        require(isinstance(request,dict))
        required={"baseSnapshot","logicalTime","mode","state","observationRefs"}
        require(set(request) in (required, required|{"restoreFrom"}))
        restore=digest(request["restoreFrom"]) if "restoreFrom" in request else None
        base=digest(request["baseSnapshot"]); logical=timestamp(request["logicalTime"])
        mode=request["mode"]; require(mode in ("advance","reconstruct"))
        state=model(request["state"])
        obs=request["observationRefs"]
        require(isinstance(obs,list) and len(obs)<=128)
        normalized=[]
        for item in obs:
            obj(item,{"source","eventId"}); normalized.append({"source":slug(item["source"]),"eventId":slug(item["eventId"])})
        require(len({(x["source"],x["eventId"]) for x in normalized})==len(normalized))
        normalized.sort(key=lambda x:(x["source"],x["eventId"]))
        with self._transaction() as conn:
            current=self._head(conn,p,t); parent=self._snapshot(conn,p,t,base)
            require(parent["kind"]!="forecast","TWIN_FORECAST_NOT_AUTHORITY",409)
            require(logical<=self._now(),"TWIN_FUTURE_REQUIRES_FORECAST")
            if mode=="advance":
                require(current["head"]==base and logical>=parent["logicalTime"],"TWIN_HEAD_MOVED",409)
            if restore is not None:
                prior=self._snapshot(conn,p,t,restore)
                require(mode=="advance" and prior["kind"]!="forecast" and prior["state"]==state,
                        "TWIN_RESTORE_INVALID",409)
            for item in normalized:
                self._active_consent(conn,p,t,item["source"])
                row=conn.execute("SELECT body,measured FROM observations WHERE project=? AND twin=? AND source=? AND event=?",
                    (p,t,item["source"],item["eventId"])).fetchone()
                require(row is not None and row["measured"]<=logical,"TWIN_OBSERVATION_NOT_AVAILABLE",409)
                observation=json.loads(row["body"]); consent=self._active_consent(conn,p,t,item["source"])
                require(set(observation["signals"])<=set(consent["signals"]) and (not observation["artifactRefs"] or consent["allowArtifacts"]),
                        "TWIN_SIGNAL_NOT_CONSENTED",403)
            proposal={"schemaVersion":1,"project":p,"twin":t,"baseSnapshot":base,"logicalTime":logical,
                      "mode":mode,"state":state,"observationRefs":normalized}
            if restore is not None: proposal["restoreFrom"]=restore
            ident=hash_value(proposal)
            inserted=conn.execute("INSERT OR IGNORE INTO proposals VALUES(?,?,?,?)",(p,t,ident,canonical(proposal))).rowcount
            if inserted: self._audit(conn,p,t,"propose",ident)
            return {"id":ident,**proposal,"managedResultMarker":"TEMPORAL_TWIN_PROPOSAL_SHA256="+ident}

    def plan_restore(self,project,twin,request):
        obj(request,{"baseSnapshot","restoreFrom","logicalTime"})
        historical=self.snapshot(project,twin,request["restoreFrom"])
        return self.propose(project,twin,{"baseSnapshot":request["baseSnapshot"],"logicalTime":request["logicalTime"],
            "mode":"advance","state":historical["state"],"observationRefs":[],"restoreFrom":historical["id"]})

    def proposal(self,project,twin,ident):
        p,t=self._identity(project,twin); ident=digest(ident)
        with self._transaction() as conn:
            self._head(conn,p,t)
            row=conn.execute("SELECT body FROM proposals WHERE project=? AND twin=? AND id=?",(p,t,ident)).fetchone()
            require(row is not None,"TWIN_PROPOSAL_NOT_FOUND",404)
            proposal=json.loads(row["body"])
            require(hash_value(proposal)==ident,"TWIN_LEDGER_CORRUPT",503)
            return {"id":ident,**proposal,"managedResultMarker":"TEMPORAL_TWIN_PROPOSAL_SHA256="+ident}

    def apply(self,project,twin,proposal_id,request,verify: Callable):
        """Verify the native result outside the SQLite lock; terminal receipts are immutable."""
        p,t=self._identity(project,twin); ident=digest(proposal_id)
        obj(request,{"requestId","sprintId","resultKey"})
        event=slug(request["requestId"]); sprint=native_id(request["sprintId"]); result=native_id(request["resultKey"])
        req={"proposalId":ident,"sprintId":sprint,"resultKey":result}
        with self._transaction() as conn:
            self._head(conn,p,t)
            old=self._replay(conn,p,t,"apply",event,req)
            if old is not None:return old
            row=conn.execute("SELECT body FROM proposals WHERE project=? AND twin=? AND id=?",(p,t,ident)).fetchone()
            require(row is not None,"TWIN_PROPOSAL_NOT_FOUND",404)
            proposal=json.loads(row["body"])
            require(hash_value(proposal)==ident,"TWIN_LEDGER_CORRUPT",503)
        evidence=verify(p,sprint,result,ident)
        with self._transaction() as conn:
            old=self._replay(conn,p,t,"apply",event,req)
            if old is not None:return old
            head=self._head(conn,p,t)
            # Every proposal is publish-once, even with a different request ID.
            replay=conn.execute("SELECT receipt FROM events WHERE project=? AND twin=? AND scope=? AND event=?",
                                (p,t,"proposal-applied",ident)).fetchone()
            if replay is not None:
                raise TwinError("TWIN_PROPOSAL_ALREADY_APPLIED",409)
            for item in proposal["observationRefs"]:
                consent=self._active_consent(conn,p,t,item["source"])
                row=conn.execute("SELECT body FROM observations WHERE project=? AND twin=? AND source=? AND event=?",
                                 (p,t,item["source"],item["eventId"])).fetchone()
                require(row is not None,"TWIN_OBSERVATION_NOT_AVAILABLE",409)
                observation=json.loads(row["body"])
                require(set(observation["signals"])<=set(consent["signals"]) and (not observation["artifactRefs"] or consent["allowArtifacts"]),
                        "TWIN_CONSENT_REQUIRED",403)
            advance=proposal["mode"]=="advance"
            if advance: require(head["head"]==proposal["baseSnapshot"],"TWIN_HEAD_MOVED",409)
            base=self._snapshot(conn,p,t,proposal["baseSnapshot"])
            snapshot=self._write_snapshot(conn,p,t,parent=base["id"],revision=(head["revision"]+1 if advance else None),
                time=proposal["logicalTime"],kind="reviewed-model" if advance else "reconstructed",
                state=proposal["state"],evidence={"type":"managed-sprint","proposalId":ident,
                    "managed":evidence,"observations":proposal["observationRefs"],"restoreFrom":proposal.get("restoreFrom")})
            if advance:self._advance(conn,p,t,head,snapshot)
            self._receipt(conn,p,t,"proposal-applied",ident,req,snapshot)
            return self._receipt(conn,p,t,"apply",event,req,snapshot)

    def bind(self,project,twin,proposal_id,request,check_sprint: Callable):
        """Operator-authorized immutable link to an already imported native sprint."""
        p,t=self._identity(project,twin); ident=digest(proposal_id)
        obj(request,{"requestId","sprintId"})
        event=slug(request["requestId"]); sprint=native_id(request["sprintId"])
        req={"proposalId":ident,"sprintId":sprint}
        with self._transaction() as conn:
            self._head(conn,p,t)
            old=self._replay(conn,p,t,"bind",event,req)
            if old is not None:return old
            require(conn.execute("SELECT 1 FROM proposals WHERE project=? AND twin=? AND id=?",(p,t,ident)).fetchone() is not None,
                    "TWIN_PROPOSAL_NOT_FOUND",404)
        check_sprint(p,sprint)
        with self._transaction() as conn:
            old=self._replay(conn,p,t,"bind",event,req)
            if old is not None:return old
            require(conn.execute("SELECT 1 FROM events WHERE project=? AND twin=? AND scope='proposal-applied' AND event=?",
                                 (p,t,ident)).fetchone() is None,"TWIN_PROPOSAL_ALREADY_APPLIED",409)
            binding_id=hash_value({"project":p,"twin":t,**req})
            body={"bindingId":binding_id,**req}
            existing=conn.execute("SELECT 1 FROM proposal_bindings WHERE project=? AND twin=? AND id=?",(p,t,binding_id)).fetchone()
            require(existing is None,"TWIN_BINDING_EXISTS",409)
            count=conn.execute("""SELECT COUNT(*) FROM proposal_bindings b WHERE project=? AND twin=? AND
                NOT EXISTS(SELECT 1 FROM events e WHERE e.project=b.project AND e.twin=b.twin AND
                   ((e.scope='binding-closed' AND e.event=b.id) OR (e.scope='proposal-applied' AND e.event=b.proposal)))""",
                (p,t)).fetchone()[0]
            require(count<32,"TWIN_BINDING_LIMIT",409)
            conn.execute("INSERT INTO proposal_bindings VALUES(?,?,?,?,?,?)",(p,t,binding_id,ident,sprint,canonical(body)))
            return self._receipt(conn,p,t,"bind",event,req,body)

    def pending_bindings(self,project,twin):
        p,t=self._identity(project,twin)
        with self._transaction() as conn:
            self._head(conn,p,t)
            rows=conn.execute("""SELECT body FROM proposal_bindings b WHERE project=? AND twin=? AND
                NOT EXISTS(SELECT 1 FROM events e WHERE e.project=b.project AND e.twin=b.twin AND
                   ((e.scope='binding-closed' AND e.event=b.id) OR (e.scope='proposal-applied' AND e.event=b.proposal)))
                ORDER BY rowid LIMIT 32""",(p,t)).fetchall()
            return [json.loads(row["body"]) for row in rows]

    def reconcile_approved(self,project,twin,lookup: Callable,verify: Callable):
        """A repeatable reconciliation of pre-authorized bindings, never a scheduler."""
        p,t=self._identity(project,twin)
        results=[]
        for binding in self.pending_bindings(p,t):
            ident=binding["proposalId"]; sprint=binding["sprintId"]; bid=binding["bindingId"]
            result=None
            try:
                result=lookup(p,sprint,ident)
                if result is None:
                    results.append({"bindingId":bid,"status":"waiting"});continue
                snap=self.apply(p,t,ident,{"requestId":"auto-"+bid[:48],"sprintId":sprint,"resultKey":result},verify)
                results.append({"bindingId":bid,"status":"applied","snapshotId":snap["id"]})
            except TwinError as exc:
                # An unavailable runtime is retryable. Terminal conflicts require
                # a new reviewed proposal/binding rather than autonomous rebasing.
                if exc.code in {"TWIN_HEAD_MOVED","TWIN_PROPOSAL_ALREADY_APPLIED","TWIN_CONSENT_REQUIRED",
                                "TWIN_MANAGED_RESULT_NOT_BOUND","TWIN_MANAGED_RESULT_NOT_ACCEPTED",
                                "TWIN_MANAGED_REVIEW_QUORUM_REQUIRED","TWIN_MANAGED_RESULT_NOT_FOUND"}:
                    with self._transaction() as conn:
                        request={"bindingId":bid,"reason":exc.code}
                        if conn.execute("SELECT 1 FROM events WHERE project=? AND twin=? AND scope='binding-closed' AND event=?",
                                        (p,t,bid)).fetchone() is None:
                            self._receipt(conn,p,t,"binding-closed",bid,request,request)
                    results.append({"bindingId":bid,"status":"blocked","reason":exc.code})
                else:
                    results.append({"bindingId":bid,"status":"waiting","reason":exc.code})
        return {"bindings":results}

    def forecast(self,project,twin,request):
        """Bounded two-point linear scenario. No confidence or medical claim."""
        p,t=self._identity(project,twin)
        obj(request,{"requestId","baseSnapshot","targetTime","signals"})
        event=slug(request["requestId"]); base=digest(request["baseSnapshot"]); target=timestamp(request["targetTime"])
        keys=request["signals"]; require(isinstance(keys,list) and 1<=len(keys)<=MAX_SIGNALS)
        keys=sorted(slug(k) for k in keys); require(len(set(keys))==len(keys))
        req={"baseSnapshot":base,"targetTime":target,"signals":keys}
        with self._transaction() as conn:
            self._head(conn,p,t)
            old=self._replay(conn,p,t,"forecast",event,req)
            if old is not None:return old
            snap=self._snapshot(conn,p,t,base)
            require(snap["kind"]!="forecast","TWIN_FORECAST_NOT_AUTHORITY",409)
            base_time=parse_time(snap["logicalTime"]); future=parse_time(target)
            require(base_time<future<=base_time+timedelta(days=366),"TWIN_FORECAST_HORIZON")
            data={k:[] for k in keys}
            # Bound work and use only observations already recorded when the base existed.
            rows=conn.execute("SELECT body FROM observations WHERE project=? AND twin=? AND measured<=? AND rowid<=? ORDER BY measured DESC,source,event LIMIT 10001",
                              (p,t,snap["logicalTime"],snap["observationCursor"])).fetchall()
            require(len(rows)<=10000,"TWIN_FORECAST_HISTORY_LIMIT",409)
            allowed={}
            for row in rows:
                obs=json.loads(row["body"]); source=obs["source"]
                if obs["recordedAt"]>snap["recordedAt"]:continue
                if source not in allowed:
                    try: allowed[source]=set(self._active_consent(conn,p,t,source)["signals"])
                    except TwinError as exc:
                        if exc.code!="TWIN_CONSENT_REQUIRED":raise
                        allowed[source]=set()
                for key in keys:
                    v=obs["signals"].get(key)
                    if key in allowed[source] and type(v) in (int,float):
                        data[key].append((obs["measuredAt"],v,source,obs["eventId"]))
            predictions={}; evidence={}
            for key, points in data.items():
                # Reject mixed-source/conflicting points rather than silently averaging.
                require(bool(points),"TWIN_FORECAST_INSUFFICIENT_DATA",409)
                newest=points[0]
                same=[x for x in points if x[2]==newest[2]]
                older=next((x for x in same if x[0]<newest[0]),None)
                require(older is not None,"TWIN_FORECAST_INSUFFICIENT_DATA",409)
                require(all(x[1]==newest[1] for x in same if x[0]==newest[0]) and
                        all(x[1]==older[1] for x in same if x[0]==older[0]),"TWIN_FORECAST_CONFLICTING_DATA",409)
                dt=(parse_time(newest[0])-parse_time(older[0])).total_seconds()
                horizon=(future-parse_time(newest[0])).total_seconds()
                require(horizon<=366*86400,"TWIN_FORECAST_HORIZON")
                predictions[key]=newest[1]+(newest[1]-older[1])*horizon/dt
                evidence[key]={"source":newest[2],"eventIds":[older[3],newest[3]]}
            state=model({**snap["state"],"signals":{**snap["state"]["signals"],**predictions}})
            forecast=self._write_snapshot(conn,p,t,parent=base,revision=None,time=target,kind="forecast",state=state,
                evidence={"type":"linear-two-point-v1","observations":evidence,"uncertainty":"unquantified","notMedicalAdvice":True}, observation_cursor=snap["observationCursor"])
            return self._receipt(conn,p,t,"forecast",event,req,forecast)
