"""Authenticated v3 compatibility adapter for phone-specific result/review.

Uses legacy JSON schemas and response envelopes, but never exposes archived
host paths, old ports, process receipts or secret references. The caller
must provision fresh per-role credentials. Scope amendments and Coordinator
decisions are deliberately rejected rather than silently bypassing them.
"""
from __future__ import annotations

from pathlib import Path
import hashlib
import hmac
import json
import re
import secrets
import time
from datetime import datetime, timezone
from uuid import uuid4

from .managed_continuity import ManagedContinuityRuntime, ManagedContinuityError, _graph_revision, _recovery_settles_context, _is_rework_limit_context
from .managed_runtime_v3 import _require, digest
from .managed_v3_workflow import load, record, submit_result, review, _node, _allowed_outcomes, unresolved_for_assignment, scope_binding, require_scope, save, now, require_delivery, submit_coordinator
from .managed_v3_publication import install_bundle
from .legacy_scope_control import (active_amendment, acknowledgement_for_binding,
    acknowledgement_id, require_exact_scope_context, store_acknowledgement,
    LegacyScopeControlError)
from .managed_git_safety import SecretPolicy, detect
from .sprint_types import recovery_request_fingerprint

ROLE_TOKEN_HEADER = "X-Nginx-QA-Scope-Token"
DELIVERY_PREFIX = "v3."


def init_tables(c):
    c.execute("""CREATE TABLE IF NOT EXISTS v3_agent_staged(
        project TEXT NOT NULL,sprint TEXT NOT NULL,assignment TEXT NOT NULL,
        artifact TEXT NOT NULL,head TEXT NOT NULL,
        PRIMARY KEY(project,sprint,assignment),FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_agent_deliveries(
        receipt_hash TEXT PRIMARY KEY, project TEXT NOT NULL, sprint TEXT NOT NULL,
        assignment TEXT NOT NULL, phone TEXT NOT NULL, attempt INTEGER NOT NULL,
        status TEXT NOT NULL, expires REAL NOT NULL, available_after REAL NOT NULL DEFAULT 0,
        FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint),
        UNIQUE(project,sprint,assignment,attempt))""")
    c.execute("""CREATE INDEX IF NOT EXISTS v3_agent_delivery_task
        ON v3_agent_deliveries(project,sprint,assignment,attempt DESC)""")



def stage_agent_result(store, project, sprint, assignment, bundle):
    """Only an operator may stage a verified agent-only result artifact."""
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain = load(c,project,sprint)
        a = record(state["assignments"],"assignment_id",assignment)
        _require(a["status"] == "active" and a["migration_state"] == "awaiting_job" and
                 state["legacy_status"] == "active","only active agent-only tasks can stage results")
        w = record(state["workspaces"],"workspace_id",a["workspace_id"])
        sha,head = install_bundle(store,bundle,source_commit=w["head"],read_only=w["legacy_branch"] is None)
        old = c.execute("SELECT artifact,head FROM v3_agent_staged WHERE project=? AND sprint=? AND assignment=?",
                        (project,sprint,assignment)).fetchone()
        _require(not old or tuple(old)==(sha,head),"agent stage conflict")
        c.execute("INSERT OR IGNORE INTO v3_agent_staged VALUES(?,?,?,?,?)",(project,sprint,assignment,sha,head))
        return {"head":head,"artifact":sha}


class AgentProtocol:
    def __init__(self,store,credentials, result_root, policies=None):
        self.store, self.credentials, self.result_root = store,credentials,Path(result_root)
        self.policies=policies or {}
        if (not isinstance(credentials,dict) or any(
                not isinstance(phone,str) or not re.fullmatch(r"[0-9]{1,32}",phone)
                or not isinstance(sha,str) or not re.fullmatch(r"[0-9a-f]{64}",sha)
                for phone,sha in credentials.items()) or len(set(credentials.values()))!=len(credentials)):
            raise ValueError("invalid v3 agent credential file")

    def _bindings(self,c,project):
        for row in c.execute("SELECT sprint FROM sprints WHERE project=? ORDER BY sprint",(project,)):
            state,archive,domain=load(c,project,row["sprint"])
            for a in state["assignments"]:
                if domain["assignment_meta"][a["assignment_id"]].get("internal_role"):
                    continue  # private native jobs are never claims by graph actors
                node=_node(domain,domain["assignment_meta"][a["assignment_id"]]["graph_revision"],a["node_id"])
                actor=node.get("agent",{})
                yield state,archive,domain,"assignment",a,str(actor.get("phone",""))
            for r in domain["review_assignments"]:
                yield state,archive,domain,"review",r,str(r["reviewer_phone"])
            for ctx in domain.get("coordinator_contexts",[]):
                definition=_graph_revision(domain,ctx["graph_revision"])["definition"]
                node=_node(domain,ctx["graph_revision"],definition["coordinator"]["node_id"])
                actor=node["agent"]
                intent=next((i for i in domain.get("legacy_recoveries",[]) if i["context"]==ctx["context_id"]),None)
                settled=(_is_rework_limit_context(ctx) or (intent and intent["status"]!="pending") or
                         any(r.get("context_id")==ctx["context_id"] and _recovery_settles_context(archive,r)
                             for r in archive.get("recovery_records",[])))
                record_={"assignment_id":ctx["context_id"],"context_id":ctx["context_id"],
                         "graph_revision":ctx["graph_revision"],"coordinator_id":actor["id"],
                         "coordinator_phone":actor["phone"],"status":"decided" if settled else "active",
                         "context":{k:ctx.get(k) for k in ("context_id","graph_revision","failure_scope","reason_code",
                                                          "failed_assignment_id","source_commit","result_commit","import_attempt_id","join_target")}}
                yield state,archive,domain,"coordinator",record_,str(actor["phone"])

    @staticmethod
    def _live(state,kind,a):
        return a["status"] in ("active","prepared") and (state["legacy_status"]=="active" or
            (kind=="coordinator" and state["legacy_status"]=="failed" and a.get("context",{}).get("import_attempt_id") is not None))

    @staticmethod
    def _error(code,status,cid="v3-discovery"):
        raise ManagedContinuityError(code,status,cid)

    def _owner(self,token):
        fingerprint=hashlib.sha256(token.encode()).hexdigest()
        owners=[phone for phone,sha in self.credentials.items()
                if token and hmac.compare_digest(sha,fingerprint)]
        if len(owners)!=1:
            self._error("SCOPE_CONTROL_FORBIDDEN",403)
        return owners[0]

    @staticmethod
    def _latest_delivery(c,project,sprint,assignment):
        return c.execute("""SELECT * FROM v3_agent_deliveries
            WHERE project=? AND sprint=? AND assignment=? ORDER BY attempt DESC LIMIT 1""",
            (project,sprint,assignment)).fetchone()

    @staticmethod
    def _expires(value):
        return datetime.fromtimestamp(value,timezone.utc).isoformat()

    def _identity(self,state,archive,domain,kind,a,owner):
        project,sprint=state["project_id"],state["sprint_id"]
        response={"managed":True,"project_id":project,"sprint_id":sprint,
                  "assignment_kind":kind,"assignment":dict(a) if kind in ("assignment","coordinator") else
                  {k:a.get(k) for k in ("assignment_id","source_assignment_id","result_key","result_commit","reviewer_id","reviewer_phone","reviewer_index","status","decision")}}
        if kind=="assignment":
            meta=domain["assignment_meta"][a["assignment_id"]]
            node=_node(domain,meta["graph_revision"],a["node_id"])
            response["assignment"].update(agent_id=node["agent"]["id"],agent_phone=owner,
                    allowed_outcomes=list(_allowed_outcomes(node)),graph_revision=meta["graph_revision"])
            w=record(state["workspaces"],"workspace_id",a["workspace_id"])
            response["workspace"]={k:w[k] for k in ("workspace_id","source_commit","initial_head_commit")}
            response["workspace"].update(assigned_branch=w["legacy_branch"],
                    artifact=w["artifact"],native_branch=w["native_branch"],runtime_kind="native-isolated-pool")
        return response

    def _scope_snapshot(self,state,domain,a,token):
        aid=a["assignment_id"]
        binding=scope_binding(domain,aid)
        if binding is None:
            return None
        ack=acknowledgement_for_binding(domain["scope_control"],binding)
        snapshot={"project_id":state["project_id"],"assignment_id":aid,
                  "amendment_id":binding["amendment_id"],"effective_revision":binding["effective_revision"],
                  "issued":{k:binding["issued"][k] for k in ("profile","tasks")},
                  "effective":{k:binding["effective"][k] for k in ("profile","tasks")},
                  "effective_core":binding["effective_core"],"scope_context":binding["scope_context"],
                  "acknowledged":ack is not None,"acknowledgement":ack,"requires_scope_ack":ack is None,
                  "precedence":{"authoritative":"effective","historical":"issued",
                                "rule":"effective_scope_supersedes_conflicting_issued_scope"},
                  "instruction_precedence":"effective_scope_supersedes_conflicting_issued_scope",
                  "execution_revision":domain.get("scope_execution_revision",0),"mutated":False,
                  "ack_endpoint":f"/api/v1/projects/{state['project_id']}/assignments/{aid}/effective-scope/ack"}
        # The source's issued active_task may contain host transport paths.
        # Expose only authored profile/tasks and exact hash-bound context.
        authored=json.dumps([snapshot["issued"],snapshot["effective"]],ensure_ascii=False).encode()
        if token.encode() in authored or list(detect(authored,"blob",SecretPolicy.configured())):
            self._error("V3_INSTRUCTION_REVIEW_REQUIRED",409)
        return snapshot

    def scope(self,project,assignment,body,token,*,acknowledge=False):
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE" if acknowledge else "BEGIN")
            if not c.execute("SELECT 1 FROM sprints WHERE project=?",(project,)).fetchone():
                return None
            owner=self._owner(token)
            matches=[entry for entry in self._bindings(c,project) if entry[4]["assignment_id"]==assignment]
            if not matches:
                self._error("SCOPE_ASSIGNMENT_NOT_FOUND",404)
            if len(matches)!=1:
                self._error("CONTINUITY_RUNTIME_FAILED",500)
            state,archive,domain,kind,a,phone=matches[0]
            if owner!=phone:
                self._error("MANAGED_IDENTITY_MISMATCH",403)
            snapshot=self._scope_snapshot(state,domain,a,token)
            if snapshot is None:
                self._error("SCOPE_BINDING_NOT_FOUND",404)
            if not acknowledge:
                return snapshot
            payload=ManagedContinuityRuntime.parse_body(body,"v3-scope")
            ManagedContinuityRuntime._validate_schema(payload,"legacy-scope-ack-v1.schema.json","v3-scope")
            binding=scope_binding(domain,assignment)
            require_exact_scope_context(payload["scope_context"],binding)
            old=snapshot["acknowledgement"]
            if old is None:
                if not self._live(state,kind,a) or a["status"]!="active":
                    self._error("SCOPE_ASSIGNMENT_NOT_ACTIVE",409)
                require_delivery(c,project,state["sprint_id"],assignment)
                old={"ack_id":acknowledgement_id(binding),"assignment_id":assignment,
                     "agent_id":binding["agent_id"],"agent_phone":binding["agent_phone"],
                     "amendment_id":binding["amendment_id"],"effective_revision":binding["effective_revision"],
                     "scope_context":binding["scope_context"],"acknowledged_at":now()}
                store_acknowledgement(domain["scope_control"],old)
                domain["scope_execution_revision"]=domain.get("scope_execution_revision",0)+1
                save(c,state,domain,{"kind":"SCOPE_ACKNOWLEDGED","assignment":assignment})
            return {"acknowledgement":old,"deduplicated":snapshot["acknowledgement"] is not None,
                    "execution_revision":domain.get("scope_execution_revision",0),
                    "graph_advanced":False,"queue_changed":False}

    def discover(self,body,token):
        """Repository discovery over native durable bindings, never v2 queues.

        As in the legacy delivery protocol, an acknowledged identity remains
        current until it settles. Only leased, unacknowledged tasks may be
        redelivered, and a stale receipt cannot authorize execution.
        """
        from .git_provider import canonical_remote_from_address
        payload=ManagedContinuityRuntime.parse_body(body,"v3-discovery")
        repository=canonical_remote_from_address(payload.get("git_address"))
        explicit=payload.get("project_id") or payload.get("project_phone")
        requested_context=payload.get("git_context_key")
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            rows=c.execute("""SELECT project,sprint,archive_json FROM sprints
                WHERE json_extract(archive_json,'$.repository.canonical_remote')=? OR project=?
                ORDER BY project,sprint""",(repository,explicit if isinstance(explicit,str) else None)).fetchall()
            if not rows:
                return None
            phone=self._owner(token)
            if not repository or set(payload)-{"git_address","git_context_key","project_id","project_phone","lease_seconds"}:
                self._error("INVALID_MANAGED_SPRINT_REQUEST",400)
            if any(key in payload and (not isinstance(payload[key],str) or not payload[key])
                   for key in ("project_id","project_phone","git_context_key")) or (
                   payload.get("project_id") and payload.get("project_phone") and
                   payload["project_id"]!=payload["project_phone"]):
                self._error("INVALID_MANAGED_SPRINT_REQUEST",400)
            projects=set()
            for row in rows:
                archived=json.loads(row["archive_json"])
                repo=archived["repository"]
                if (repo["canonical_remote"]==repository and (explicit is None or explicit==row["project"])
                        and (requested_context is None or requested_context in
                             (row["project"],repo["repository_key"],repo["canonical_remote"]))):
                    projects.add(row["project"])
            if len(projects)!=1:
                self._error("V3_REPOSITORY_REFERENCE_CONFLICT",409)
            project=next(iter(projects))
            lease=payload.get("lease_seconds")
            if lease is None:
                self._error("DELIVERY_LEASE_REQUIRED",428)
            if type(lease) is not int or not 1<=lease<=3600:
                self._error("INVALID_DELIVERY_LEASE",422)
            candidates=[entry for entry in self._bindings(c,project)
                        if self._live(entry[0],entry[3],entry[4]) and entry[5]==phone]
            if not candidates:
                self._error("MANAGED_ASSIGNMENT_NOT_FOUND",404)
            state,archive,domain,kind,a,owner=candidates[0]
            aid,sprint=a["assignment_id"],state["sprint_id"]
            scope=self._scope_snapshot(state,domain,a,token)
            if kind=="coordinator" and active_amendment(domain.get("scope_control") or {}) is not None and scope is None:
                self._error("V3_SCOPE_RECOVERY_REQUIRED",409)
            if kind!="coordinator" and unresolved_for_assignment(archive,domain,a.get("source_assignment_id",aid)):
                self._error("V3_COORDINATOR_RECOVERY_REQUIRED",409)
            response=self._identity(state,archive,domain,kind,a,owner)
            if kind=="assignment":
                node=_node(domain,response["assignment"]["graph_revision"],a["node_id"])
                actor=node["agent"]
                instructions=node.get("tasks",[])
            elif kind=="review":
                source=record(state["assignments"],"assignment_id",a["source_assignment_id"])
                graph=_graph_revision(domain,domain["assignment_meta"][source["assignment_id"]]["graph_revision"])["definition"]
                actor=record(graph["execution"]["reviewers"],"id",a["reviewer_id"])
                instructions=actor.get("tasks",[])
            else:
                graph=_graph_revision(domain,a["graph_revision"])["definition"]
                node=_node(domain,a["graph_revision"],graph["coordinator"]["node_id"])
                actor=node["agent"]
                instructions=node.get("tasks",[])
            public_actor={k:actor[k] for k in ("id","name","phone","profile") if k in actor}
            if scope:
                public_actor["profile"]=scope["effective"]["profile"]
                instructions=scope["effective"]["tasks"]
                response["effective_scope"]=scope
                response["instruction_precedence"]=scope["instruction_precedence"]
            authored={"agent":public_actor,"tasks":instructions}
            # Never put a secret-bearing frozen instruction into an HTTP
            # response. The configured scan policy applies here as to bundles.
            encoded=json.dumps(authored,ensure_ascii=False).encode()
            if token.encode() in encoded or list(detect(encoded,"blob",SecretPolicy.configured())):
                self._error("V3_INSTRUCTION_REVIEW_REQUIRED",409)
            endpoint=f"/api/v1/projects/{project}/agents/{phone}/whoami"
            response.update(agent=public_actor,profile=public_actor.get("profile"),
                assignment_mode="sequential",identity_kind=kind,
                active_task={"id":aid,"queue":"managed-v3","message":"\n\n".join(
                             str(task.get("message","")) for task in instructions if isinstance(task,dict)),
                             "tasks":instructions,"metadata":{"assignment_id":aid,"whoami_endpoint":endpoint,
                                         "review_endpoint":endpoint,"sprint_id":sprint}},
                next_identity_request={"method":"POST","url":"/api/v1/agents/whoami/repository",
                                       "json":payload})
            previous=self._latest_delivery(c,project,sprint,aid)
            if previous and previous["status"]=="acked":
                response.update(execution_authorized=not scope or scope["acknowledged"],delivery_acknowledged=True,identity_reused=True)
                return response
            current=time.time()
            if previous and ((previous["status"]=="leased" and previous["expires"]>current) or
                             previous["available_after"]>current):
                self._error("V3_DELIVERY_ALREADY_LEASED",409)
            if previous and previous["status"]=="leased":
                c.execute("UPDATE v3_agent_deliveries SET status='expired' WHERE receipt_hash=?",(previous["receipt_hash"],))
            receipt=DELIVERY_PREFIX+secrets.token_urlsafe(32)
            attempt=previous["attempt"]+1 if previous else 1
            expires=current+lease
            c.execute("""INSERT INTO v3_agent_deliveries
                (receipt_hash,project,sprint,assignment,phone,attempt,status,expires)
                VALUES(?,?,?,?,?,?,'leased',?)""",
                (hashlib.sha256(receipt.encode()).hexdigest(),project,sprint,aid,phone,attempt,expires))
            response.update(execution_authorized=False,delivery_ack_required=True,identity_reused=False,
                delivery={"receipt":receipt,"attempt":attempt,"expires_at":self._expires(expires),
                          "lease_seconds":lease,"ack_endpoint":"/api/v1/queue-deliveries/ack",
                          "nack_endpoint":"/api/v1/queue-deliveries/nack",
                          "renew_endpoint":"/api/v1/queue-deliveries/renew",
                          "ack_strategy":"durable_identity_before_execution"})
            return response

    def settle_delivery(self,action,body):
        payload=ManagedContinuityRuntime.parse_body(body,"v3-delivery")
        receipt=payload.get("receipt")
        if not isinstance(receipt,str) or not receipt.startswith(DELIVERY_PREFIX):
            return None
        allowed={"id","receipt"}
        if action=="renew":
            allowed.add("lease_seconds")
            seconds=payload.get("lease_seconds",60)
        elif action=="nack":
            allowed.add("delay_seconds")
            seconds=payload.get("delay_seconds",0)
        elif action=="ack":
            seconds=0
        else:
            self._error("INVALID_DELIVERY_ACTION",404)
        aid=payload.get("id")
        if (set(payload)-allowed or not re.fullmatch(r"v3\.[A-Za-z0-9_-]{43}",receipt)
                or (aid is not None and (not isinstance(aid,str) or not 1<=len(aid)<=2048))
                or type(seconds) is not int or not (1 if action=="renew" else 0)<=seconds<=3600):
            self._error("INVALID_DELIVERY_RECEIPT",422)
        digest_=hashlib.sha256(receipt.encode()).hexdigest()
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            row=c.execute("SELECT * FROM v3_agent_deliveries WHERE receipt_hash=?",(digest_,)).fetchone()
            if not row or (aid is not None and row["assignment"]!=aid):
                self._error("INVALID_DELIVERY_RECEIPT",409)
            result={"id":row["assignment"],"queue":"managed-v3","attempt":row["attempt"]}
            terminal={"ack":"acked","nack":"nacked"}.get(action)
            if terminal and row["status"]==terminal:
                return {**result,"status":terminal}
            current=time.time()
            if row["status"]!="leased" or row["expires"]<=current:
                self._error("INVALID_DELIVERY_RECEIPT",409)
            active=any(entry[0]["sprint_id"]==row["sprint"] and self._live(entry[0],entry[3],entry[4])
                       and entry[4]["assignment_id"]==row["assignment"] and entry[5]==row["phone"]
                       and entry[4]["status"] in ("active","prepared") for entry in self._bindings(c,row["project"]))
            if not active:
                self._error("INVALID_DELIVERY_RECEIPT",409)
            if action=="renew":
                expires=max(row["expires"],current+seconds)
                c.execute("UPDATE v3_agent_deliveries SET expires=? WHERE receipt_hash=?",(expires,digest_))
                return {**result,"status":"leased","expires_at":self._expires(expires)}
            c.execute("UPDATE v3_agent_deliveries SET status=?,available_after=? WHERE receipt_hash=?",
                      (terminal,current+seconds,digest_))
            return {**result,"status":terminal}

    def submit(self,project,phone,body,token):
        cid="continuity-v3-"+uuid4().hex
        def fail(code,status,field=None):
            raise ManagedContinuityError(code,status,cid,field=field)
        with self.store.connect() as c:
            # Unknown projects belong to the existing API; a known project
            # never falls back to old mutable legacy state.
            if not c.execute("SELECT 1 FROM sprints WHERE project=?",(project,)).fetchone():
                return None
            phone=phone.strip()
            expected=self.credentials.get(phone)
            if expected is None:
                fail("SCOPE_CONTROL_CREDENTIAL_UNAVAILABLE",503)
            if not token or not hmac.compare_digest(expected,hashlib.sha256(token.encode()).hexdigest()):
                fail("SCOPE_CONTROL_FORBIDDEN",403)
            payload=ManagedContinuityRuntime.parse_body(body,cid,allow_empty=True)
            identity=set(payload)<= {"message"}
            requested=payload.get("assignment_id")
            bindings=[]
            for entry in self._bindings(c,project):
                state,archive,domain,kind,a,owner=entry
                live=self._live(state,kind,a)
                if (identity and live and owner==phone) or (not identity and a["assignment_id"]==requested):
                    bindings.append(entry)
            if not identity and not isinstance(requested,str):
                fail("INVALID_MANAGED_SPRINT_REQUEST",400,field="assignment_id")
            if not bindings:
                fail("MANAGED_ASSIGNMENT_NOT_FOUND",404)
            if not identity and len(bindings)!=1:
                fail("CONTINUITY_RUNTIME_FAILED",500)
            state,archive,domain,kind,a,owner=bindings[0]
            if owner!=phone:
                fail("MANAGED_IDENTITY_MISMATCH",403)
            scope=self._scope_snapshot(state,domain,a,token)
            if kind=="coordinator" and active_amendment(domain.get("scope_control") or {}) is not None and scope is None:
                fail("V3_SCOPE_RECOVERY_REQUIRED",409)
            sprint=state["sprint_id"]
            if not identity:
                try:
                    require_delivery(c,project,sprint,requested)
                    require_scope(domain,requested,payload.get("scope_context"))
                except LegacyScopeControlError as exc:
                    fail(exc.code,exc.status_code)
            if identity:
                if kind!="coordinator" and unresolved_for_assignment(archive,domain,a.get("source_assignment_id",a["assignment_id"])):
                    fail("V3_COORDINATOR_RECOVERY_REQUIRED",409)
                response=self._identity(state,archive,domain,kind,a,owner)
                delivery=self._latest_delivery(c,project,sprint,a["assignment_id"])
                response["execution_authorized"]=(delivery is None or delivery["status"]=="acked") and (not scope or scope["acknowledged"])
                if scope:
                    response["effective_scope"]=scope
                    response["instruction_precedence"]=scope["instruction_precedence"]
                return response
            if kind=="coordinator":
                # Existing frozen receipts and new supported decisions are
                # bound to the exact Coordinator context and request fingerprint.
                if (set(payload)-{"scope_context"}!={"assignment_id","idempotency_key","action","parameters"}
                        or not isinstance(payload.get("parameters"),dict) or not isinstance(payload.get("action"),str)
                        or not isinstance(payload.get("idempotency_key"),str) or not 1<=len(payload["idempotency_key"])<=200):
                    fail("INVALID_MANAGED_SPRINT_REQUEST",400)
                previous=next((r for r in archive.get("recovery_records",[]) if r.get("context_id")==requested and
                               r.get("coordinator_id")==a["coordinator_id"] and r.get("idempotency_key")==payload["idempotency_key"]),None)
                if previous is None:
                    encoded=json.dumps([payload["idempotency_key"],payload["parameters"]],ensure_ascii=False).encode()
                    if token.encode() in encoded or list(detect(encoded,"blob",SecretPolicy.configured())):
                        fail("INVALID_MANAGED_SPRINT_REQUEST",400)
                    try:
                        return submit_coordinator(self.store,project,sprint,requested,a["coordinator_id"],payload,self.policies)
                    except LegacyScopeControlError as exc:
                        fail(exc.code,exc.status_code)
                    except ValueError:
                        fail("V3_COORDINATOR_RECOVERY_REQUIRED",409)
                fingerprint=recovery_request_fingerprint(requested,previous["graph_revision"],payload["action"],
                    previous.get("import_attempt_id"),previous.get("assignment_id"),payload["parameters"],previous.get("join_target"))
                if fingerprint!=previous["request_fingerprint"]:
                    fail("RECOVERY_CONFLICT",409)
                if previous["status"]=="completed" and isinstance(previous.get("response"),dict):
                    # Rebuild only the non-secret public receipt.
                    return {"recovery_id":previous["recovery_id"],"action":previous["action"],"status":"RECOVERY_COMPLETED",
                            "produced_record_ids":previous.get("produced_record_ids",[]),"deduplicated":True}
                current=next((r for r in domain.get("legacy_recoveries",[]) if r.get("recovery_id")==previous["recovery_id"]),None)
                if current and (current["status"]=="completed" or current.get("repair_join")):
                    return {"recovery_id":current["recovery_id"],"action":current["action"],"status":"RECOVERY_COMPLETED" if current["status"]=="completed" else "RECOVERY_PENDING",
                            "produced_record_ids":current["produced_record_ids"],"deduplicated":True}
                if previous["status"]=="failed":
                    error=previous.get("normalized_error") or {}
                    fail(error.get("code","RECOVERY_CONFLICT"),error.get("http_status",409))
                fail("V3_COORDINATOR_RECOVERY_REQUIRED",409)
            if kind=="assignment":
                ManagedContinuityRuntime._validate_schema(payload,"managed-assignment-result-v1.schema.json",cid)
                if payload["from_commit"]!=a["initial_head_commit"]:
                    fail("RESULT_CONFLICT",409)
                w=record(state["workspaces"],"workspace_id",a["workspace_id"])
                if payload["git_branch"]!=w["legacy_branch"]:
                    fail("RESULT_HEAD_MISMATCH",409)
                if payload["status"] not in _allowed_outcomes(_node(domain,domain["assignment_meta"][requested]["graph_revision"],a["node_id"])):
                    fail("RESULT_CONFLICT",409)
                # Never accept STOP/NEED_DECISION until v3 Coordinator handling is available.
                if payload["status"] in ("STOP","NEED_DECISION"):
                    fail("V3_COORDINATOR_RECOVERY_REQUIRED",409)
                fingerprint=digest(payload)
                prior=next((r for r in domain["result_receipts"] if r["assignment_id"]==requested),None)
                if prior:
                    if prior.get("request_fingerprint")!=fingerprint or prior["result_commit"]!=payload["git_commit"]:
                        fail("RESULT_CONFLICT",409)
                    return {"assignment_id":requested,"outcome":prior["outcome"],"result_commit":prior["result_commit"],
                            "result_key":prior["result_key"],"status":"ALREADY_ACCEPTED","deduplicated":True}
                staged=c.execute("SELECT artifact,head FROM v3_agent_staged WHERE project=? AND sprint=? AND assignment=?",
                                 (project,sprint,requested)).fetchone()
                bundle=None
                if a["migration_state"]=="awaiting_job":
                    if not staged or staged["head"]!=payload["git_commit"]:
                        fail("RESULT_COMMIT_NOT_FOUND",409)
                    bundle=self.store.artifacts/(staged["artifact"]+".bundle")
            else:
                ManagedContinuityRuntime._validate_schema(payload,"managed-review-decision-v1.schema.json",cid)
                feedback=payload.get("feedback","").strip()
                if payload["status"]=="REJECT" and not feedback:
                    fail("INVALID_MANAGED_SPRINT_REQUEST",400,field="feedback")
                if list(detect(feedback.encode(),"blob",SecretPolicy.configured())) or token in feedback:
                    fail("INVALID_MANAGED_SPRINT_REQUEST",400,field="feedback")
        # Use transactional write methods (including fingerprint/HEAD CAS) so
        # two app replicas cannot acknowledge different results or reviews.
        try:
            if kind=="assignment":
                result=submit_result(self.store,project,sprint,requested,payload["status"],bundle=bundle,
                                     result_root=self.result_root,expected_head=payload["git_commit"],request_fingerprint=fingerprint,scope_context=payload.get("scope_context"))
                replay=result["replay"]
                return {"assignment_id":requested,"outcome":payload["status"],"result_commit":payload["git_commit"],
                        "result_key":result["result_key"],"status":"ALREADY_ACCEPTED" if replay else "REVIEWS_PENDING",
                        "deduplicated":replay}
            result=review(self.store,project,sprint,requested,a["reviewer_id"],payload["status"],feedback,policies=self.policies,scope_context=payload.get("scope_context"))
            replay=result["replay"]
            return {"assignment_id":requested,"source_assignment_id":a["source_assignment_id"],
                    "result_key":a["result_key"],"decision":payload["status"],"deduplicated":replay,
                    "status":"ALREADY_ACCEPTED" if replay else ("REVIEW_ACCEPTED" if payload["status"]=="APPROVE" else "REWORK_ENQUEUED")}
        except LegacyScopeControlError as exc:
            fail(exc.code,exc.status_code)
        except ValueError as exc:
            if kind=="assignment" and str(exc)=="result HEAD mismatch":
                fail("RESULT_HEAD_MISMATCH",409)
            fail("RESULT_CONFLICT" if kind=="assignment" else "REVIEW_CONFLICT",409)
