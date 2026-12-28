"""Server-side sequential role grants. Only the trusted launcher holds seq.*.

A worker receives a revocable, assignment-specific v3cap.* capability, never
the launcher credential or another role's long-lived token. The durable grant
and the delivery lease are committed by the same SQLite transaction.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
import time

from .managed_runtime_v3 import digest

SESSION_PREFIX = "seq."
CAP_PREFIX = "v3cap."
CAP_TTL = 3600
HOST_TTL = 90
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}\Z")
PHONE = re.compile(r"[0-9]{1,32}\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")


def fingerprint(token):
    return hashlib.sha256(token.encode()).hexdigest()


def reserved_token(token):
    return token.startswith((SESSION_PREFIX, CAP_PREFIX))


def valid_token(token, prefix):
    return token.startswith(prefix) and TOKEN_PATTERN.fullmatch(token[len(prefix):]) is not None


def validate(sessions, roles, *, cluster=False):
    if not isinstance(sessions, dict) or len(sessions) > 128:
        raise ValueError("invalid sequential session configuration")
    scopes, hashes, workers, worker_hashes = {}, set(roles.values()), {}, {}
    for key, item in sessions.items():
        if (not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", key)
                or not isinstance(item, dict)
                or set(item) not in ({"project", "sprint", "phones", "token_sha256"},
                                     {"project", "sprint", "phones", "workers"})
                or any(not isinstance(item[k], str) or not 1 <= len(item[k]) <= 2048
                       for k in ("project", "sprint"))
                or not isinstance(item["phones"], list) or not 1 <= len(item["phones"]) <= 128
                or any(not isinstance(p, str) or not PHONE.fullmatch(p) for p in item["phones"])
                or len(set(item["phones"])) != len(item["phones"])):
            raise ValueError("invalid sequential session configuration")
        if item["sprint"]=="*" and (not cluster or "workers" not in item):
            raise ValueError("current-sprint placement requires a cluster worker pool")
        scope=item["project"],item["sprint"]
        for (project,sprint), used in scopes.items():
            if project==scope[0] and (sprint=="*" or scope[1]=="*") and used.intersection(item["phones"]):
                raise ValueError("overlapping current-sprint phone reservation")
        occupied=scopes.setdefault(scope,set())
        if occupied and (not cluster or occupied.intersection(item["phones"])):
            raise ValueError("duplicate sequential session phone reservation")
        occupied.update(item["phones"])
        if "workers" in item:
            if not cluster or not isinstance(item["workers"],dict) or not 1<=len(item["workers"])<=128:
                raise ValueError("pooled launchers require a PostgreSQL cluster")
            for worker,sha in item["workers"].items():
                if (not isinstance(worker,str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,96}",worker)
                        or not isinstance(sha,str) or not SHA.fullmatch(sha)
                        or sha in hashes or (worker in workers and workers[worker]!=sha)
                        or (sha in worker_hashes and worker_hashes[sha]!=worker)):
                    raise ValueError("invalid or conflicting cluster launcher credential")
                workers[worker]=sha
                worker_hashes[sha]=worker
        else:
            sha=item["token_sha256"]
            if not isinstance(sha,str) or not SHA.fullmatch(sha) or sha in hashes or sha in worker_hashes:
                raise ValueError("duplicate sequential session credential")
            hashes.add(sha)
    return sessions


def init_tables(c):
    c.execute("""CREATE TABLE IF NOT EXISTS v3_sequence_grants(
        session TEXT PRIMARY KEY, config_hash TEXT NOT NULL, project TEXT NOT NULL,
        sprint TEXT NOT NULL, assignment TEXT NOT NULL, phone TEXT NOT NULL,
        nonce TEXT NOT NULL, capability_hash TEXT NOT NULL UNIQUE, expires REAL NOT NULL,
        UNIQUE(project,sprint,assignment),
        FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_sequence_deliveries(
        receipt_hash TEXT PRIMARY KEY, session TEXT NOT NULL,
        FOREIGN KEY(receipt_hash) REFERENCES v3_agent_deliveries(receipt_hash))""")
    if getattr(c,"postgres",False):
        c.execute("""CREATE TABLE IF NOT EXISTS v3_sequence_hosts(
            session TEXT PRIMARY KEY,worker TEXT NOT NULL UNIQUE,config_hash TEXT NOT NULL,
            expires DOUBLE PRECISION NOT NULL)""")


def launcher(protocol, token, c=None):
    if not valid_token(token, SESSION_PREFIX):
        protocol._error("SEQUENTIAL_SESSION_FORBIDDEN", 403)
    sha=fingerprint(token)
    matches=[(key,cfg) for key,cfg in protocol.sessions.items()
             if "token_sha256" in cfg and hmac.compare_digest(cfg["token_sha256"],sha)]
    if len(matches)==1:
        return matches[0]
    eligible=[(key,cfg,worker) for key,cfg in protocol.sessions.items()
              for worker,key_hash in cfg.get("workers",{}).items()
              if hmac.compare_digest(key_hash,sha)]
    if not eligible or c is None or not protocol.store.cluster:
        protocol._error("SEQUENTIAL_SESSION_FORBIDDEN", 403)
    from .managed_v3_cluster import db_now
    from .managed_v3_workflow import unresolved_for_assignment
    current=db_now(c)
    # An operator-approved wildcard is scoped to exactly one active sprint
    # in one project, not arbitrary projects or historical assignments.
    eligible=[(key,resolved,worker) for key,cfg,worker in eligible
              if (resolved:=current_config(c,cfg)) is not None]
    if not eligible:
        protocol._error("CLUSTER_NO_AVAILABLE_SESSION",404)
    # A physical launcher owns at most one session at a time. A new token may
    # adopt an expired session, never a live one. PostgreSQL authority lock
    # serializes concurrent launchers and capability submission.
    worker=eligible[0][2]
    old=c.execute("SELECT session FROM v3_sequence_hosts WHERE worker=? AND expires>?",(worker,current)).fetchone()
    eligible.sort(key=lambda item:(item[0]!=old[0] if old else False,item[0]))
    for session,cfg,_ in eligible:
        host=c.execute("SELECT * FROM v3_sequence_hosts WHERE session=?",(session,)).fetchone()
        if host and host["expires"]>current and host["worker"]!=worker:
            continue
        live=any(entry[0]["sprint_id"]==cfg["sprint"] and entry[5] in cfg["phones"]
                 and protocol._live(entry[0],entry[3],entry[4]) and
                 (entry[3] in ("coordinator","resolver") or not unresolved_for_assignment(
                     entry[1],entry[2],entry[4].get("source_assignment_id",entry[4]["assignment_id"])))
                 for entry in protocol._bindings(c,cfg["project"]))
        if not live:
            if host and host["worker"]==worker:
                c.execute("DELETE FROM v3_sequence_hosts WHERE session=?",(session,))
                c.execute("DELETE FROM v3_sequence_grants WHERE session=?",(session,))
            continue
        same=(host and host["worker"]==worker and host["expires"]>current
              and host["config_hash"]==digest(cfg))
        if not same:
            c.execute("DELETE FROM v3_sequence_grants WHERE session=?",(session,))
            c.execute("""UPDATE v3_agent_deliveries SET status='expired'
                WHERE status='leased' AND receipt_hash IN
                    (SELECT receipt_hash FROM v3_sequence_deliveries WHERE session=?)""",(session,))
        # Remove the worker's expired previous session before attaching it.
        c.execute("DELETE FROM v3_sequence_hosts WHERE worker=? AND session!=?",(worker,session))
        c.execute("""INSERT INTO v3_sequence_hosts(session,worker,config_hash,expires) VALUES(?,?,?,?)
            ON CONFLICT(session) DO UPDATE SET worker=excluded.worker,config_hash=excluded.config_hash,expires=excluded.expires""",
            (session,worker,digest(cfg),current+HOST_TTL))
        return session,cfg
    protocol._error("CLUSTER_NO_AVAILABLE_SESSION",404)


def current_config(c,cfg):
    if cfg is None or cfg["sprint"]!="*":
        return cfg
    row=c.execute("SELECT sprint FROM sprints WHERE project=? AND json_extract(state_json,'$.legacy_status')='active'",(cfg["project"],)).fetchone()
    return {**cfg,"sprint":row[0]} if row else None


def configured(protocol, project, sprint, phone):
    return any(cfg["project"] == project and cfg["sprint"] in (sprint,"*") and phone in cfg["phones"]
               for cfg in protocol.sessions.values())


def capability(protocol, c, token):
    if not valid_token(token, CAP_PREFIX):
        protocol._error("SEQUENTIAL_CAPABILITY_FORBIDDEN", 403)
    row = c.execute("SELECT * FROM v3_sequence_grants WHERE capability_hash=?", (fingerprint(token),)).fetchone()
    cfg = current_config(c,protocol.sessions.get(row["session"])) if row else None
    if (not cfg or digest(cfg) != row["config_hash"] or row["expires"] <= time.time()
            or (cfg["project"], cfg["sprint"]) != (row["project"], row["sprint"])
            or row["phone"] not in cfg["phones"]):
        protocol._error("SEQUENTIAL_CAPABILITY_EXPIRED", 403)
    if "workers" in cfg:
        from .managed_v3_cluster import db_now
        host=c.execute("SELECT config_hash,expires FROM v3_sequence_hosts WHERE session=?",(row["session"],)).fetchone()
        if not host or host[0]!=digest(cfg) or host[1]<=db_now(c):
            protocol._error("CLUSTER_LAUNCHER_LEASE_EXPIRED",403)
    return row


def authorize(protocol, c, token, project, sprint, assignment, phone):
    if token.startswith(CAP_PREFIX):
        row = capability(protocol, c, token)
        if (row["project"], row["sprint"], row["assignment"], row["phone"]) != (project, sprint, assignment, phone):
            protocol._error("SEQUENTIAL_CAPABILITY_MISMATCH", 403)
        return phone
    if token.startswith(SESSION_PREFIX) or configured(protocol, project, sprint, phone):
        protocol._error("SEQUENTIAL_CAPABILITY_REQUIRED", 403)
    if protocol._owner(token) != phone:
        protocol._error("MANAGED_IDENTITY_MISMATCH", 403)
    return phone


def derive(token, nonce, label, prefix):
    raw = hmac.new(token.encode(), (label + ":" + nonce).encode(), hashlib.sha256).digest()
    return prefix + base64.urlsafe_b64encode(raw).decode().rstrip("=")


def grant(protocol, c, session, cfg, token, entry, *, rotate=False):
    state, _, _, _, a, phone = entry
    project, sprint, aid = state["project_id"], state["sprint_id"], a["assignment_id"]
    old = c.execute("SELECT * FROM v3_sequence_grants WHERE session=?", (session,)).fetchone()
    same = old and (old["project"], old["sprint"], old["assignment"], old["phone"]) == (project, sprint, aid, phone)
    cfg_hash = digest(cfg)
    if same and old["config_hash"] == cfg_hash and old["expires"] > time.time() and not rotate:
        cap = derive(token, old["nonce"], "capability", CAP_PREFIX)
        if not hmac.compare_digest(fingerprint(cap), old["capability_hash"]):
            protocol._error("SEQUENTIAL_CAPABILITY_STATE_CONFLICT", 409)
        return cap, old["nonce"], old["expires"]
    nonce = secrets.token_hex(32)
    cap = derive(token, nonce, "capability", CAP_PREFIX)
    expires = time.time() + CAP_TTL
    # Only the current assignment grant is live; changing roles invalidates
    # every earlier capability even when the next assignment uses the same phone.
    c.execute("""INSERT INTO v3_sequence_grants VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(session) DO UPDATE SET config_hash=excluded.config_hash,
        project=excluded.project,sprint=excluded.sprint,assignment=excluded.assignment,
        phone=excluded.phone,nonce=excluded.nonce,capability_hash=excluded.capability_hash,
        expires=excluded.expires""",
        (session, cfg_hash, project, sprint, aid, phone, nonce, fingerprint(cap), expires))
    return cap, nonce, expires
