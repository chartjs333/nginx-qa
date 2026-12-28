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
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}\Z")
PHONE = re.compile(r"[0-9]{1,32}\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")


def fingerprint(token):
    return hashlib.sha256(token.encode()).hexdigest()


def reserved_token(token):
    return token.startswith((SESSION_PREFIX, CAP_PREFIX))


def valid_token(token, prefix):
    return token.startswith(prefix) and TOKEN_PATTERN.fullmatch(token[len(prefix):]) is not None


def validate(sessions, roles):
    if not isinstance(sessions, dict) or len(sessions) > 128:
        raise ValueError("invalid sequential session configuration")
    scopes, hashes = set(), set(roles.values())
    for key, item in sessions.items():
        if (not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", key)
                or not isinstance(item, dict)
                or set(item) != {"project", "sprint", "phones", "token_sha256"}
                or any(not isinstance(item[k], str) or not 1 <= len(item[k]) <= 2048
                       for k in ("project", "sprint"))
                or not isinstance(item["phones"], list) or not 1 <= len(item["phones"]) <= 128
                or any(not isinstance(p, str) or not PHONE.fullmatch(p) for p in item["phones"])
                or len(set(item["phones"])) != len(item["phones"])
                or not isinstance(item["token_sha256"], str) or not SHA.fullmatch(item["token_sha256"])):
            raise ValueError("invalid sequential session configuration")
        scope = item["project"], item["sprint"]
        if scope in scopes or item["token_sha256"] in hashes:
            raise ValueError("duplicate sequential session scope or credential")
        scopes.add(scope)
        hashes.add(item["token_sha256"])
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


def launcher(protocol, token):
    if not valid_token(token, SESSION_PREFIX):
        protocol._error("SEQUENTIAL_SESSION_FORBIDDEN", 403)
    matches = [(key, cfg) for key, cfg in protocol.sessions.items()
               if hmac.compare_digest(cfg["token_sha256"], fingerprint(token))]
    if len(matches) != 1:
        protocol._error("SEQUENTIAL_SESSION_FORBIDDEN", 403)
    return matches[0]


def configured(protocol, project, sprint, phone):
    return any(cfg["project"] == project and cfg["sprint"] == sprint and phone in cfg["phones"]
               for cfg in protocol.sessions.values())


def capability(protocol, c, token):
    if not valid_token(token, CAP_PREFIX):
        protocol._error("SEQUENTIAL_CAPABILITY_FORBIDDEN", 403)
    row = c.execute("SELECT * FROM v3_sequence_grants WHERE capability_hash=?", (fingerprint(token),)).fetchone()
    cfg = protocol.sessions.get(row["session"]) if row else None
    if (not cfg or digest(cfg) != row["config_hash"] or row["expires"] <= time.time()
            or (cfg["project"], cfg["sprint"]) != (row["project"], row["sprint"])
            or row["phone"] not in cfg["phones"]):
        protocol._error("SEQUENTIAL_CAPABILITY_EXPIRED", 403)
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
