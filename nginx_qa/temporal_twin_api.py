"""HTTP boundary: reuses nginx-qa operator authentication and native sprint receipts."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
import sqlite3
import threading
from pathlib import Path

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from .legacy_scope_control import LegacyScopeControlError, ADMIN_TOKEN_HEADER
from .decision_notifications import known_secret_values
from .inbound_proposals import contains_recognized_secret
from .temporal_twin import TwinStore, TwinError, MAX_BYTES, digest, slug, require

TOKEN = re.compile(r"[A-Za-z0-9_-]{43,128}\Z")
SOURCE_REGISTRY = "NGINX_QA_TWIN_SOURCE_REGISTRY"
OPERATOR_REGISTRY = "NGINX_QA_TWIN_OPERATOR_REGISTRY"
DB_ENV = "NGINX_QA_TWIN_DATABASE"


def scoped_auth(request: Request, env: str, scope: str):
    """Registry contains only SHA-256 of high-entropy scoped machine credentials."""
    try:
        entries = json.loads(os.environ.get(env, "{}"))
    except (ValueError, TypeError) as exc:
        raise TwinError("TWIN_AUTH_UNAVAILABLE", 503) from exc
    require(isinstance(entries, dict) and len(entries) <= 1024, "TWIN_AUTH_UNAVAILABLE", 503)
    expected = entries.get(scope)
    require(isinstance(expected, str) and re.fullmatch(r"[0-9a-f]{64}", expected) is not None,
            "TWIN_MACHINE_AUTH_REQUIRED", 401)
    headers = request.headers.getlist("authorization")
    require(len(headers) == 1 and headers[0].startswith("Bearer "), "TWIN_MACHINE_AUTH_REQUIRED", 401)
    token = headers[0][7:]
    require(TOKEN.fullmatch(token) is not None and hmac.compare_digest(hashlib.sha256(token.encode("ascii")).hexdigest(), expected),
            "TWIN_MACHINE_AUTH_REQUIRED", 401)


def native_evidence(runtime, project: str, sprint: str, result: str, proposal: str):
    """No caller-supplied approvals, no import/start, no bypass of native reviewers.

    A successful native result must return exactly the proposal-digest marker.
    The existing store validates its own relational invariants when read.
    """
    require(runtime is not None, "TWIN_MANAGED_RUNTIME_UNAVAILABLE", 503)
    state = runtime.store.runtime_state(project, sprint)
    require(isinstance(state, dict) and state.get("identity", {}).get("project_id") == project
            and state.get("sprint_id") == sprint and state.get("status") == "completed",
            "TWIN_MANAGED_SPRINT_NOT_COMPLETED", 409)
    receipts = [r for r in state.get("result_receipts", []) if r.get("result_key") == result]
    require(len(receipts) == 1, "TWIN_MANAGED_RESULT_NOT_FOUND", 409)
    row = receipts[0]
    require(row.get("outcome") == "DONE" and row.get("redaction_applied") is False
            and row.get("result_summary_redacted") == "TEMPORAL_TWIN_PROPOSAL_SHA256=" + proposal,
            "TWIN_MANAGED_RESULT_NOT_BOUND", 409)
    assignments = [a for a in state.get("assignments", []) if a.get("assignment_id") == row.get("assignment_id")]
    require(len(assignments) == 1 and assignments[0].get("status") == "completed"
            and assignments[0].get("result_commit") == row.get("result_commit")
            and assignments[0].get("outcome") == "DONE", "TWIN_MANAGED_RESULT_NOT_ACCEPTED", 409)
    journals = [j for j in state.get("transition_journal", []) if j.get("result_key") == result]
    require(len(journals) == 1 and journals[0].get("state") == "TRANSITION_COMMITTED"
            and journals[0].get("disposition") == "accepted", "TWIN_MANAGED_RESULT_NOT_ACCEPTED", 409)
    reviews = [r for r in state.get("reviews", []) if r.get("result_key") == result]
    require(len(reviews) == 2 and {r.get("reviewer_index") for r in reviews} == {1, 2}
            and len({r.get("reviewer_id") for r in reviews}) == 2
            and all(r.get("decision") == "APPROVE" and r.get("result_commit") == row.get("result_commit")
                    and r.get("source_assignment_id") == row.get("assignment_id")
                    and r.get("reviewer_id") and r.get("reviewer_id") != assignments[0].get("agent_id")
                    for r in reviews),
            "TWIN_MANAGED_REVIEW_QUORUM_REQUIRED", 409)
    return {"sprintId": sprint, "resultKey": result, "resultCommit": row["result_commit"],
            "reviewerIds": sorted(r["reviewer_id"] for r in reviews)}


def register_temporal_twin_api(host):
    app = host.app
    singleton_lock = threading.Lock()
    cached = None

    def get_store():
        nonlocal cached
        path = os.environ.get(DB_ENV, "")
        require(bool(path), "TWIN_DISABLED", 503)
        with singleton_lock:
            if cached is None or str(cached.database) != path:
                cached = TwinStore(Path(path))
            return cached

    def project_exists(project):
        # Same canonical project registry as the existing API; aliases are rejected.
        with host.git_config_file_lock():
            _, _, entry, _ = host.project_for_group_api(host.read_git_config_file(), project)
            require(str(entry.get("project_phone")) == project, "TWIN_PROJECT_NOT_CANONICAL", 409)

    async def bounded_body(request):
        raw = bytearray()
        async for chunk in request.stream():
            require(len(raw)+len(chunk) <= MAX_BYTES, "TWIN_PAYLOAD_TOO_LARGE", 413)
            raw.extend(chunk)
        try:
            data = host.parse_strict_json_object(bytes(raw))
        except (ValueError, RecursionError, UnicodeError) as exc:
            raise TwinError("TWIN_INVALID_JSON") from exc
        return data

    def verify(project,sprint,result,ident):
        return native_evidence(host.managed_continuity_runtime_for_requests(), project,sprint,result,ident)

    def check_sprint(project,sprint):
        runtime=host.managed_continuity_runtime_for_requests()
        require(runtime is not None,"TWIN_MANAGED_RUNTIME_UNAVAILABLE",503)
        state=runtime.store.runtime_state(project,sprint)
        require(isinstance(state,dict) and state.get("identity",{}).get("project_id")==project
                and state.get("sprint_id")==sprint,"TWIN_MANAGED_SPRINT_NOT_FOUND",404)
        return state

    def lookup(project,sprint,ident):
        state=check_sprint(project,sprint)
        if state.get("status")!="completed":return None
        accepted={r.get("result_key") for r in state.get("transition_journal",[]) if r.get("state")=="TRANSITION_COMMITTED" and r.get("disposition")=="accepted"}
        matching=[r for r in state.get("result_receipts",[]) if r.get("result_key") in accepted and r.get("result_summary_redacted")=="TEMPORAL_TWIN_PROPOSAL_SHA256="+ident
                  and r.get("redaction_applied") is False and r.get("outcome")=="DONE"]
        require(len(matching)==1,"TWIN_MANAGED_RESULT_NOT_BOUND",409)
        return matching[0]["result_key"]

    async def run(request, project, twin, method, *args, actor="human", body=False):
        try:
            slug(project); slug(twin)
            scope = project + "/" + twin
            if actor == "human":
                host.scope_api_operator(request)
            elif actor == "source":
                scoped_auth(request, SOURCE_REGISTRY, scope + "/" + slug(args[0]))
            else:
                scoped_auth(request, OPERATOR_REGISTRY, scope)
            data = await bounded_body(request) if body else None
            if body:
                configured=tuple(known_secret_values())+(request.headers.get(ADMIN_TOKEN_HEADER,""),)
                auth=request.headers.get("authorization","")
                if auth.startswith("Bearer "): configured+=(auth[7:],)
                registered=[]
                for env in (SOURCE_REGISTRY,OPERATOR_REGISTRY):
                    try:
                        values=json.loads(os.environ.get(env,"{}"))
                        if isinstance(values,dict): registered.extend(x for x in values.values() if isinstance(x,str))
                    except ValueError: pass
                require(not contains_recognized_secret([project,twin,args,data], configured_values=configured,
                                                        registered_token_sha256=registered),
                        "TWIN_CREDENTIAL_IN_REQUEST_FORBIDDEN")
            def invoke():
                project_exists(project)
                store = get_store()
                fn = getattr(store, method)
                if body:
                    if method == "apply":
                        return fn(project,twin,*args,data,verify)
                    if method == "bind":
                        return fn(project,twin,*args,data,check_sprint)
                    return fn(project,twin,*args,data)
                if method=="reconcile_approved":
                    return fn(project,twin,lookup,verify)
                return fn(project,twin,*args)
            result = await asyncio.to_thread(invoke)
            return JSONResponse(result, headers={"Cache-Control":"no-store"})
        except LegacyScopeControlError as exc:
            raise HTTPException(exc.status_code, {"error":exc.code}) from exc
        except TwinError as exc:
            raise HTTPException(exc.status, {"error":exc.code}) from exc
        except (sqlite3.Error, OSError, RuntimeError) as exc:
            raise HTTPException(503, {"error":"TWIN_STORAGE_OR_RUNTIME_UNAVAILABLE"}) from exc

    base = "/api/v1/temporal-twins/{project}/{twin}"

    @app.post(base)
    async def create_twin(project: str, twin: str, request: Request):
        return await run(request,project,twin,"create",body=True)

    @app.get(base)
    async def twin_head(project: str, twin: str, request: Request):
        return await run(request,project,twin,"head")

    @app.get(base+"/snapshots/{snapshot_id}")
    async def twin_snapshot(project: str,twin: str,snapshot_id: str,request: Request):
        return await run(request,project,twin,"snapshot",snapshot_id)

    @app.get(base+"/timeline")
    async def twin_timeline(project: str,twin: str,request: Request,after: int=0,limit: int=100):
        return await run(request,project,twin,"timeline",after,limit)

    @app.get(base+"/audit")
    async def twin_audit(project: str,twin: str,request: Request,after: int=0,limit: int=100):
        return await run(request,project,twin,"history",after,limit)

    @app.get(base+"/observations")
    async def twin_observations(project: str,twin: str,request: Request,after: int=0,limit: int=100):
        return await run(request,project,twin,"observations",after,limit)

    @app.put(base+"/sources/{source}/consent")
    async def twin_consent(project: str,twin: str,source: str,request: Request):
        return await run(request,project,twin,"consent",source,body=True)

    @app.post(base+"/sources/{source}/information-requests")
    async def twin_request_info(project: str,twin: str,source: str,request: Request):
        return await run(request,project,twin,"request_information",source,body=True)

    @app.get(base+"/sources/{source}/information-requests")
    async def twin_source_requests(project: str,twin: str,source: str,request: Request,after: int=0,limit: int=100):
        return await run(request,project,twin,"source_requests",source,after,limit,actor="source")

    @app.post(base+"/sources/{source}/observations")
    async def twin_observe(project: str,twin: str,source: str,request: Request):
        return await run(request,project,twin,"observe",source,actor="source",body=True)

    @app.post(base+"/proposals")
    async def twin_propose(project: str,twin: str,request: Request):
        return await run(request,project,twin,"propose",body=True)

    @app.post(base+"/restore-plans")
    async def twin_restore_plan(project: str,twin: str,request: Request):
        return await run(request,project,twin,"plan_restore",body=True)

    @app.get(base+"/proposals/{proposal_id}")
    async def twin_get_proposal(project: str,twin: str,proposal_id: str,request: Request):
        return await run(request,project,twin,"proposal",proposal_id)

    @app.post(base+"/proposals/{proposal_id}/apply")
    async def twin_apply(project: str,twin: str,proposal_id: str,request: Request):
        return await run(request,project,twin,"apply",proposal_id,body=True)

    @app.post(base+"/proposals/{proposal_id}/bindings")
    async def twin_bind(project: str,twin: str,proposal_id: str,request: Request):
        return await run(request,project,twin,"bind",proposal_id,body=True)

    @app.get(base+"/bindings")
    async def twin_bindings(project: str,twin: str,request: Request):
        return await run(request,project,twin,"pending_bindings")

    @app.post(base+"/reconcile-approved")
    async def twin_reconcile(project: str,twin: str,request: Request):
        # Machine can only settle operator-prebound, natively reviewed proposals.
        return await run(request,project,twin,"reconcile_approved",actor="machine")

    @app.post(base+"/forecasts")
    async def twin_forecast(project: str,twin: str,request: Request):
        return await run(request,project,twin,"forecast",body=True)

    @app.get(base+"/desired")
    async def twin_desired(project: str,twin: str,request: Request):
        # Scoped machine identity; no forecasts or history available.
        return await run(request,project,twin,"head",actor="machine")
