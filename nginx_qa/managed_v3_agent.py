"""Authenticated v3 compatibility adapter for phone-specific result/review.

Uses legacy JSON schemas and response envelopes, but never exposes archived
host paths, old ports, process receipts or secret references. The caller
must provision fresh per-role credentials or an authorized sequential session.
Scope and Coordinator handling remain bound to the native durable authority.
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
from . import managed_v3_session as seq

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
    seq.init_tables(c)
    from .managed_v3_ai import init_phone_responses
    init_phone_responses(c)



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
    def __init__(self,store,credentials, result_root, policies=None, *, sessions=None, integration=None):
        self.store, self.credentials, self.result_root = store,credentials,Path(result_root)
        self.policies=policies or {}
        if (not isinstance(credentials,dict) or any(
                not isinstance(phone,str) or not re.fullmatch(r"[0-9]{1,32}",phone)
                or not isinstance(sha,str) or not re.fullmatch(r"[0-9a-f]{64}",sha)
                for phone,sha in credentials.items()) or len(set(credentials.values()))!=len(credentials)):
            raise ValueError("invalid v3 agent credential file")
        self.sessions=seq.validate({} if sessions is None else sessions,credentials,cluster=bool(store.cluster))
        if store.cluster:
            store.pin("agent-auth",digest([credentials,self.sessions]))
        self.integration=integration or {}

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
            for gate in domain.get("merge_gates",[]):
                req=gate.get("ai_request") or {}
                if gate["phase"]=="awaiting_ai" and req.get("phone") and req["deadline"]>time.time():
                    yield state,archive,domain,"resolver",{
                        "assignment_id":req["id"],"status":"active","gate":gate["id"],
                        "head":req["head"],"parents":req["parents"],"round":req["round"],
                        "deadline":req["deadline"]},req["phone"]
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

    def authorize(self,c,token,project,sprint,assignment,phone):
        return seq.authorize(self,c,token,project,sprint,assignment,phone)

    def role_configured(self,project,sprint,phone):
        return phone in self.credentials or seq.configured(self,project,sprint,phone)

    def start_identity(self,token):
        if self.store.cluster:
            with self.store.connect() as c:
                session,cfg=seq.launcher(self,token,c)
                result={"answer":"С каким Git-репозиторием ты работаешь?",
                        "reply_url":"/api/v1/agents/whoami/repository",
                        "project_id":cfg["project"],"lease_seconds":300}
                if "workers" in cfg:
                    row=c.execute("SELECT archive_json FROM sprints WHERE project=? AND sprint=?",
                                  (cfg["project"],cfg["sprint"])).fetchone()
                    result.update(git_address="https://"+json.loads(row[0])["repository"]["canonical_remote"]+".git",
                                  cluster_lease_seconds=seq.HOST_TTL,cluster_session=session)
                return result
        _,cfg=seq.launcher(self,token)
        return {"answer":"С каким Git-репозиторием ты работаешь?",
                "reply_url":"/api/v1/agents/whoami/repository",
                "project_id":cfg["project"],"lease_seconds":300}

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
                  "assignment_kind":kind,"assignment":dict(a) if kind in ("assignment","coordinator","resolver") else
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

    def _resolver_context(self,c,state,archive,domain,a,phone):
        from . import managed_v3_ai as ai
        from .managed_v3_integration import require_scope_authorization, exact_inputs
        gate=record(domain["merge_gates"],"id",a["gate"])
        try:
            require_scope_authorization(domain,gate)
            exact_inputs(self.store,c,state,domain,gate)
            if ai.policy_for(self.integration,archive)!=gate.get("ai_policy") or gate["ai_request"]["phone"]!=phone:
                self._error("AI_POLICY_CHANGED",409)
            return ai.phone_context(self.store,gate)
        except ai.ContextBlocked as exc:
            self._error(exc.code,409)
        except ValueError:
            self._error("AI_RESOLUTION_NOT_AVAILABLE",409)

    def _submit_resolver(self,project,sprint,assignment,phone,payload,token):
        from . import managed_v3_ai as ai
        from .managed_v3_integration import exact_inputs, require_scope_authorization
        if set(payload)!={"assignment_id","proposal"}:
            self._error("INVALID_AI_PROPOSAL",422)
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            self.authorize(c,token,project,sprint,assignment,phone)
            state,archive,domain=load(c,project,sprint)
            try:
                require_delivery(c,project,sprint,assignment)
            except LegacyScopeControlError as exc:
                self._error(exc.code,exc.status_code)
            delivery=self._latest_delivery(c,project,sprint,assignment)
            if not delivery or delivery["status"]!="acked":
                self._error("DELIVERY_ACK_REQUIRED",428)
            gate=next((g for g in domain.get("merge_gates",[]) if g["phase"]=="awaiting_ai"
                       and (g.get("ai_request") or {}).get("id")==assignment),None)
            if not gate or state["legacy_status"]!="active":
                self._error("AI_RESOLUTION_NOT_AVAILABLE",409)
            req=gate["ai_request"]
            if req.get("phone")!=phone or req["deadline"]<=time.time():
                self._error("AI_RESOLUTION_NOT_AVAILABLE",409)
            try:
                exact_inputs(self.store,c,state,domain,gate)
                require_scope_authorization(domain,gate)
                if ai.policy_for(self.integration,archive)!=gate.get("ai_policy"):
                    self._error("AI_POLICY_CHANGED",409)
                data=ai.phone_context(self.store,gate)
                ai.validate_edits(data,payload["proposal"])
                response={"request":assignment,"model":req["model"],"proposal":payload["proposal"]}
                raw=json.dumps(response,ensure_ascii=False,separators=(",",":"))
                if len(raw.encode("utf-8"))>ai.MAX_RESPONSE or token in raw:
                    self._error("INVALID_AI_PROPOSAL",422)
            except ai.ContextBlocked as exc:
                self._error(exc.code,409)
            except (ValueError,TypeError,KeyError):
                self._error("INVALID_AI_PROPOSAL",422)
            sha=digest(response)
            old=c.execute("SELECT proposal_hash FROM v3_phone_ai_responses WHERE request=?",(assignment,)).fetchone()
            if old and old[0]!=sha:
                self._error("AI_PROPOSAL_CONFLICT",409)
            if not old:
                c.execute("INSERT INTO v3_phone_ai_responses VALUES(?,?,?,?,?,?)",
                          (assignment,project,sprint,phone,sha,raw))
                c.execute("UPDATE v3_workflow_due SET next_at=0 WHERE project=? AND sprint=?",(project,sprint))
            return {"assignment_id":assignment,"status":"PROPOSAL_RECEIVED","deduplicated":old is not None,
                    "verification_required":True}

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
                if seq.reserved_token(token):
                    self._error("SEQUENTIAL_PROJECT_MISMATCH",403)
                return None
            matches=[entry for entry in self._bindings(c,project) if entry[4]["assignment_id"]==assignment]
            if not matches:
                self._error("SCOPE_ASSIGNMENT_NOT_FOUND",404)
            if len(matches)!=1:
                self._error("CONTINUITY_RUNTIME_FAILED",500)
            state,archive,domain,kind,a,phone=matches[0]
            self.authorize(c,token,project,state["sprint_id"],assignment,phone)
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
        session=cfg=None
        if token.startswith(seq.CAP_PREFIX):
            self._error("SEQUENTIAL_LAUNCHER_REQUIRED",403)
        with self.store.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            if token.startswith(seq.SESSION_PREFIX):
                session,cfg=seq.launcher(self,token,c)
                if explicit is not None and explicit!=cfg["project"]:
                    self._error("SEQUENTIAL_PROJECT_MISMATCH",403)
                explicit=cfg["project"]
            rows=c.execute("""SELECT project,sprint,archive_json FROM sprints
                WHERE json_extract(archive_json,'$.repository.canonical_remote')=? OR project=?
                ORDER BY project,sprint""",(repository,explicit if isinstance(explicit,str) else None)).fetchall()
            if not rows:
                if session:
                    self._error("SEQUENTIAL_PROJECT_MISMATCH",403)
                return None
            if not session:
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
                        if self._live(entry[0],entry[3],entry[4])]
            old_grant=None
            if session:
                candidates=[e for e in candidates if e[0]["sprint_id"]==cfg["sprint"] and e[5] in cfg["phones"]]
                old_grant=c.execute("SELECT * FROM v3_sequence_grants WHERE session=?",(session,)).fetchone()
                # Never change identity merely because a new task appeared.
                # A role remains selected until that exact binding settles.
                # A durable Coordinator blocker suspends a formerly valid
                # worker/reviewer identity. Its grant must not pin the session
                # to a task which the native authority forbids from advancing.
                candidates=[e for e in candidates if e[3] in ("coordinator","resolver") or
                            not unresolved_for_assignment(e[1],e[2],e[4].get("source_assignment_id",e[4]["assignment_id"]))]
                pinned=[e for e in candidates if old_grant and
                        (e[0]["project_id"],e[0]["sprint_id"],e[4]["assignment_id"],e[5])==
                        (old_grant["project"],old_grant["sprint"],old_grant["assignment"],old_grant["phone"])]
                if pinned:
                    candidates=pinned
                else:
                    # Prefer available recovery and then review handoffs over new work.
                    candidates.sort(key=lambda e: {"coordinator":0,"resolver":1,"review":2,"assignment":3}[e[3]])
            else:
                candidates=[e for e in candidates if e[5]==phone and
                            not seq.configured(self,project,e[0]["sprint_id"],phone)]
            if not candidates:
                self._error("MANAGED_ASSIGNMENT_NOT_FOUND",404)
            entry=candidates[0]
            state,archive,domain,kind,a,owner=entry
            phone=owner
            aid,sprint=a["assignment_id"],state["sprint_id"]
            previous=self._latest_delivery(c,project,sprint,aid)
            cap=nonce=expires=None
            if session:
                if previous:
                    origin=c.execute("SELECT session FROM v3_sequence_deliveries WHERE receipt_hash=?",
                                     (previous["receipt_hash"],)).fetchone()
                    live_delivery=previous["status"]=="acked" or (previous["status"]=="leased" and previous["expires"]>time.time())
                    if live_delivery and (not origin or origin[0]!=session):
                        self._error("SEQUENTIAL_DELIVERY_OWNERSHIP_CONFLICT",409)
                cap,nonce,expires=seq.grant(self,c,session,cfg,token,entry)
            scope=self._scope_snapshot(state,domain,a,token)
            if kind=="coordinator" and active_amendment(domain.get("scope_control") or {}) is not None and scope is None:
                self._error("V3_SCOPE_RECOVERY_REQUIRED",409)
            if kind not in ("coordinator","resolver") and unresolved_for_assignment(archive,domain,a.get("source_assignment_id",aid)):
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
            elif kind=="resolver":
                actor={"id":"managed-ai-resolver","name":"AI conflict resolver","phone":phone,
                       "profile":"Propose bounded tracked-file replacements. Do not approve, execute or publish the merge."}
                instructions=[{"message":"Resolve the provided conflict or repair the rejected candidate. Submit only the proposal edits."}]
                response["resolver_context"]=self._resolver_context(c,state,archive,domain,a,phone)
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
            if session:
                response["sequence"]={"session":session,"capability":cap,"expires_at":self._expires(expires),
                                      "header":ROLE_TOKEN_HEADER,"assignment_id":aid,"phone":phone}
            if previous and previous["status"]=="acked":
                response.update(execution_authorized=not scope or scope["acknowledged"],delivery_acknowledged=True,identity_reused=True)
                return response
            current=time.time()
            if session and previous and previous["status"]=="leased" and previous["expires"]>current:
                receipt=seq.derive(token,digest([project,sprint,aid,previous["attempt"]]),"delivery",DELIVERY_PREFIX)
                if not hmac.compare_digest(seq.fingerprint(receipt),previous["receipt_hash"]):
                    self._error("SEQUENTIAL_DELIVERY_OWNERSHIP_CONFLICT",409)
                response.update(execution_authorized=False,delivery_ack_required=True,identity_reused=True,
                    delivery={"receipt":receipt,"attempt":previous["attempt"],"expires_at":self._expires(previous["expires"]),
                              "lease_seconds":lease,"ack_endpoint":"/api/v1/queue-deliveries/ack",
                              "nack_endpoint":"/api/v1/queue-deliveries/nack","renew_endpoint":"/api/v1/queue-deliveries/renew",
                              "ack_strategy":"durable_identity_before_execution"})
                return response
            if previous and ((previous["status"]=="leased" and previous["expires"]>current) or
                             previous["available_after"]>current):
                self._error("V3_DELIVERY_ALREADY_LEASED",409)
            if previous and previous["status"]=="leased":
                c.execute("UPDATE v3_agent_deliveries SET status='expired' WHERE receipt_hash=?",(previous["receipt_hash"],))
            attempt=previous["attempt"]+1 if previous else 1
            receipt=(seq.derive(token,digest([project,sprint,aid,attempt]),"delivery",DELIVERY_PREFIX)
                     if session else DELIVERY_PREFIX+secrets.token_urlsafe(32))
            if session and previous:
                # A fresh delivery attempt also invalidates the former worker grant.
                cap,nonce,cap_expiry=seq.grant(self,c,session,cfg,token,entry,rotate=True)
                response["sequence"].update(capability=cap,expires_at=self._expires(cap_expiry))
            expires=current+lease
            c.execute("""INSERT INTO v3_agent_deliveries
                (receipt_hash,project,sprint,assignment,phone,attempt,status,expires)
                VALUES(?,?,?,?,?,?,'leased',?)""",
                (hashlib.sha256(receipt.encode()).hexdigest(),project,sprint,aid,phone,attempt,expires))
            if session:
                c.execute("INSERT INTO v3_sequence_deliveries VALUES(?,?)",(seq.fingerprint(receipt),session))
            response.update(execution_authorized=False,delivery_ack_required=True,identity_reused=False,
                delivery={"receipt":receipt,"attempt":attempt,"expires_at":self._expires(expires),
                          "lease_seconds":lease,"ack_endpoint":"/api/v1/queue-deliveries/ack",
                          "nack_endpoint":"/api/v1/queue-deliveries/nack",
                          "renew_endpoint":"/api/v1/queue-deliveries/renew",
                          "ack_strategy":"durable_identity_before_execution"})
            return response

    def settle_delivery(self,action,body,token=""):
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
            origin=c.execute("SELECT session FROM v3_sequence_deliveries WHERE receipt_hash=?",(digest_,)).fetchone()
            if origin:
                grant=seq.capability(self,c,token)
                if grant["session"]!=origin[0]:
                    self._error("SEQUENTIAL_CAPABILITY_MISMATCH",403)
                self.authorize(c,token,row["project"],row["sprint"],row["assignment"],row["phone"])
            elif seq.reserved_token(token) or seq.configured(self,row["project"],row["sprint"],row["phone"]):
                self._error("SEQUENTIAL_CAPABILITY_MISMATCH",403)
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
                if seq.reserved_token(token):
                    self._error("SEQUENTIAL_PROJECT_MISMATCH",403)
                return None
            phone=phone.strip()
            cap=seq.capability(self,c,token) if token.startswith(seq.CAP_PREFIX) else None
            if token.startswith(seq.SESSION_PREFIX):
                fail("SEQUENTIAL_CAPABILITY_REQUIRED",403)
            if cap is not None:
                if cap["project"]!=project or cap["phone"]!=phone:
                    fail("SEQUENTIAL_CAPABILITY_MISMATCH",403)
            else:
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
                if cap is not None and (state["sprint_id"],a["assignment_id"])!=(cap["sprint"],cap["assignment"]):
                    continue
                if (identity and live and owner==phone) or (not identity and a["assignment_id"]==requested):
                    bindings.append(entry)
            if not identity and not isinstance(requested,str):
                fail("INVALID_MANAGED_SPRINT_REQUEST",400,field="assignment_id")
            if not identity and cap is not None:
                # Inspect the decoded payload too (JSON escapes must not be a
                # way to persist the worker capability in result history).
                serialized=json.dumps(payload,ensure_ascii=False)
                if token in serialized or re.search(r"(?:seq|v3cap)\.[A-Za-z0-9_-]{43}",serialized):
                    fail("INVALID_MANAGED_SPRINT_REQUEST",400)
            if not bindings:
                fail("MANAGED_ASSIGNMENT_NOT_FOUND",404)
            if not identity and len(bindings)!=1:
                fail("CONTINUITY_RUNTIME_FAILED",500)
            state,archive,domain,kind,a,owner=bindings[0]
            if owner!=phone:
                fail("MANAGED_IDENTITY_MISMATCH",403)
            self.authorize(c,token,project,state["sprint_id"],a["assignment_id"],phone)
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
                if kind not in ("coordinator","resolver") and unresolved_for_assignment(archive,domain,a.get("source_assignment_id",a["assignment_id"])):
                    fail("V3_COORDINATOR_RECOVERY_REQUIRED",409)
                response=self._identity(state,archive,domain,kind,a,owner)
                if kind=="resolver":
                    response["resolver_context"]=self._resolver_context(c,state,archive,domain,a,phone)
                delivery=self._latest_delivery(c,project,sprint,a["assignment_id"])
                response["execution_authorized"]=(delivery is None or delivery["status"]=="acked") and (not scope or scope["acknowledged"])
                if kind=="resolver" and delivery is None:
                    response["execution_authorized"]=False
                if scope:
                    response["effective_scope"]=scope
                    response["instruction_precedence"]=scope["instruction_precedence"]
                return response
            if kind=="resolver":
                return self._submit_resolver(project,sprint,requested,phone,payload,token)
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
