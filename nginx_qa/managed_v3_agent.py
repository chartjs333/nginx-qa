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
from uuid import uuid4

from .managed_continuity import ManagedContinuityRuntime, ManagedContinuityError, _graph_revision, _recovery_settles_context, _is_rework_limit_context
from .managed_runtime_v3 import _require, digest
from .managed_v3_workflow import load, record, submit_result, review, _node, _allowed_outcomes, unresolved_for_assignment
from .managed_v3_publication import install_bundle
from .legacy_scope_control import active_amendment, assignment_binding
from .managed_git_safety import SecretPolicy, detect
from .sprint_types import recovery_request_fingerprint

ROLE_TOKEN_HEADER = "X-Nginx-QA-Scope-Token"


def init_tables(c):
    c.execute("""CREATE TABLE IF NOT EXISTS v3_agent_staged(
        project TEXT NOT NULL,sprint TEXT NOT NULL,assignment TEXT NOT NULL,
        artifact TEXT NOT NULL,head TEXT NOT NULL,
        PRIMARY KEY(project,sprint,assignment),FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")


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
                for phone,sha in credentials.items())):
            raise ValueError("invalid v3 agent credential file")

    def _bindings(self,c,project):
        for row in c.execute("SELECT sprint FROM sprints WHERE project=? ORDER BY sprint",(project,)):
            state,archive,domain=load(c,project,row["sprint"])
            for a in state["assignments"]:
                node=_node(domain,domain["assignment_meta"][a["assignment_id"]]["graph_revision"],a["node_id"])
                actor=node.get("agent",{})
                yield state,archive,domain,"assignment",a,str(actor.get("phone",""))
            for r in domain["review_assignments"]:
                yield state,archive,domain,"review",r,str(r["reviewer_phone"])
            for ctx in archive.get("coordinator_contexts",[]):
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
                                                          "failed_assignment_id","source_commit","result_commit")}}
                yield state,archive,domain,"coordinator",record_,str(actor["phone"])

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
                live=state["legacy_status"]=="active" and a["status"] in ("active","prepared")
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
            if (assignment_binding(archive,a["assignment_id"]) is not None or
                    active_amendment(archive.get("scope_control") or {}) is not None):
                fail("V3_SCOPE_RECOVERY_REQUIRED",409)
            sprint=state["sprint_id"]
            if identity:
                if kind!="coordinator" and unresolved_for_assignment(archive,domain,a.get("source_assignment_id",a["assignment_id"])):
                    fail("V3_COORDINATOR_RECOVERY_REQUIRED",409)
                response={"managed":True,"project_id":project,"sprint_id":sprint,
                          "assignment_kind":kind,"assignment":dict(a) if kind in ("assignment","coordinator") else {k:a.get(k) for k in ("assignment_id","source_assignment_id","result_key","result_commit","reviewer_id","reviewer_phone","reviewer_index","status","decision")}}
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
            if kind=="coordinator":
                # Existing, immutable Coordinator requests are safe replay
                # handles. New recovery or repair requests remain blocked.
                if set(payload)-{"scope_context"}!={"assignment_id","idempotency_key","action","parameters"} or not isinstance(payload.get("parameters"),dict):
                    fail("INVALID_MANAGED_SPRINT_REQUEST",400)
                previous=next((r for r in archive.get("recovery_records",[]) if r.get("context_id")==requested and
                               r.get("coordinator_id")==a["coordinator_id"] and r.get("idempotency_key")==payload["idempotency_key"]),None)
                if previous is None:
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
                if current and current["status"]=="completed":
                    return {"recovery_id":current["recovery_id"],"action":current["action"],"status":"RECOVERY_COMPLETED",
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
                                     result_root=self.result_root,expected_head=payload["git_commit"],request_fingerprint=fingerprint)
                replay=result["replay"]
                return {"assignment_id":requested,"outcome":payload["status"],"result_commit":payload["git_commit"],
                        "result_key":result["result_key"],"status":"ALREADY_ACCEPTED" if replay else "REVIEWS_PENDING",
                        "deduplicated":replay}
            result=review(self.store,project,sprint,requested,a["reviewer_id"],payload["status"],feedback,policies=self.policies)
            replay=result["replay"]
            return {"assignment_id":requested,"source_assignment_id":a["source_assignment_id"],
                    "result_key":a["result_key"],"decision":payload["status"],"deduplicated":replay,
                    "status":"ALREADY_ACCEPTED" if replay else ("REVIEW_ACCEPTED" if payload["status"]=="APPROVE" else "REWORK_ENQUEUED")}
        except ValueError as exc:
            if kind=="assignment" and str(exc)=="result HEAD mismatch":
                fail("RESULT_HEAD_MISMATCH",409)
            fail("RESULT_CONFLICT" if kind=="assignment" else "REVIEW_CONFLICT",409)
