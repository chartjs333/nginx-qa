"""Private Unix-socket V3 agent endpoint and bounded Server Edition ASGI proxy."""
from __future__ import annotations

import asyncio
import http.client
import json
import os
from pathlib import Path
import re
import socket
from urllib.parse import unquote

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .managed_continuity import ManagedContinuityError, ManagedContinuityRuntime
from .managed_runtime_v3 import RuntimeStore, read_json, digest
from .managed_v3_cluster_db import ClusterUnavailable
from .managed_v3_agent import AgentProtocol, ROLE_TOKEN_HEADER
from .legacy_scope_control import LegacyScopeControlError
from . import managed_v3_session as seq

ROUTE = "/api/v1/projects/{project}/agents/{phone}/whoami"
MATCH = re.compile(r"/api/v1/projects/[^/]+/agents/[^/]+/whoami\Z")
PROJECT_GUARD = re.compile(r"/api/v1/projects/([^/]+)/(?:pending-sprints/[^/]+/start|agents/import|assignments/[^/]+/(?:effective-scope(?:/ack)?|scope-request-context)|sprints/(?:start-from-git|[^/]+/(?:scope-amendments(?:/[^/]+)?|scope-requests(?:/[^/]+)*)))\Z")
SPRINT_GUARD = re.compile(r"/api/v1/sprints/([^/]+)/repair\Z")
REPOSITORY_ROUTE = "/api/v1/agents/whoami/repository"
IDENTITY_ROUTE = "/api/v1/agents/whoami"
DELIVERY_ROUTE = "/api/v1/queue-deliveries/{action}"
DELIVERY_MATCH = re.compile(r"/api/v1/queue-deliveries/(?:ack|nack|renew)\Z")
BODY_LIMIT = 4*1024*1024
REPLY_LIMIT = 4*1024*1024
NOT_MANAGED = "x-nginx-qa-v3-unmanaged"
OPERATOR_HEADER = "x-nginx-qa-private-operator"


def create_app(protocol):
    app=FastAPI(docs_url=None,redoc_url=None,openapi_url=None)
    @app.get("/internal/v3/ready")
    async def ready():
        def check():
            with protocol.store.connect() as c:
                c.execute("SELECT 1").fetchone()
        try:
            await asyncio.to_thread(check)
            return JSONResponse({"ready":True},headers={"Cache-Control":"no-store"})
        except (ClusterUnavailable,ValueError,OSError,RuntimeError):
            return JSONResponse({"ready":False},503,headers={"Cache-Control":"no-store"})

    @app.api_route(IDENTITY_ROUTE,methods=["GET","POST"])
    async def sequential_identity(request: Request):
        try:
            return JSONResponse(await asyncio.to_thread(protocol.start_identity,request.headers.get(ROLE_TOKEN_HEADER,"")),
                                headers={"Cache-Control":"private, no-store"})
        except ManagedContinuityError as exc:
            return JSONResponse(exc.envelope,exc.http_status)
        except ClusterUnavailable:
            return JSONResponse({"detail":{"error":"MANAGED_CLUSTER_UNAVAILABLE"}},503)
    @app.post(ROUTE)
    async def whoami(project: str, phone: str, request: Request):
        raw=bytearray()
        async for chunk in request.stream():
            if len(raw)+len(chunk)>BODY_LIMIT:
                return JSONResponse({"error":"MANAGED_FORWARD_BODY_TOO_LARGE"},413)
            raw.extend(chunk)
        try:
            response=await asyncio.to_thread(protocol.submit,unquote(project).strip(),phone,bytes(raw),request.headers.get(ROLE_TOKEN_HEADER,""))
            if response is None:
                return JSONResponse({},404,headers={NOT_MANAGED:"1"})
            return JSONResponse(response,headers={"Cache-Control":"private, no-store"})
        except ManagedContinuityError as exc:
            return JSONResponse(exc.envelope,exc.http_status)
        except ClusterUnavailable:
            return JSONResponse({"detail":{"error":"MANAGED_CLUSTER_UNAVAILABLE"}},503)
        except Exception:
            # Avoid displaying archived host paths, secrets or SQLite errors.
            return JSONResponse({"detail":{"error":"CONTINUITY_RUNTIME_FAILED","correlation_id":"v3-agent-runtime"}},500)
    @app.post(REPOSITORY_ROUTE)
    @app.post(DELIVERY_ROUTE)
    async def discovery_or_delivery(request: Request,action: str | None=None):
        raw=bytearray()
        limit=4096 if action is not None else BODY_LIMIT
        async for chunk in request.stream():
            if len(raw)+len(chunk)>limit:
                return JSONResponse({"error":"MANAGED_FORWARD_BODY_TOO_LARGE"},413)
            raw.extend(chunk)
        try:
            if action is None:
                result=await asyncio.to_thread(protocol.discover,bytes(raw),request.headers.get(ROLE_TOKEN_HEADER,""))
            else:
                result=await asyncio.to_thread(protocol.settle_delivery,action,bytes(raw),request.headers.get(ROLE_TOKEN_HEADER,""))
            if result is None:
                return JSONResponse({},404,headers={NOT_MANAGED:"1"})
            return JSONResponse(result,headers={"Cache-Control":"private, no-store"})
        except ManagedContinuityError as exc:
            return JSONResponse(exc.envelope,exc.http_status,headers={"Cache-Control":"private, no-store"})
        except ClusterUnavailable:
            return JSONResponse({"detail":{"error":"MANAGED_CLUSTER_UNAVAILABLE"}},503)
        except Exception:
            return JSONResponse({"detail":{"error":"CONTINUITY_RUNTIME_FAILED","correlation_id":"v3-agent-runtime"}},500)
    @app.get("/api/v1/projects/{project}/assignments/{assignment}/effective-scope")
    @app.post("/api/v1/projects/{project}/assignments/{assignment}/effective-scope/ack")
    async def effective_scope(project: str,assignment: str,request: Request):
        raw=bytearray()
        async for chunk in request.stream():
            if len(raw)+len(chunk)>256*1024:
                return JSONResponse({"error":"SCOPE_ACK_TOO_LARGE"},413)
            raw.extend(chunk)
        try:
            result=await asyncio.to_thread(protocol.scope,unquote(project).strip(),assignment,bytes(raw),
                request.headers.get(ROLE_TOKEN_HEADER,""),acknowledge=request.method=="POST")
            if result is None:
                return JSONResponse({},404,headers={NOT_MANAGED:"1"})
            return JSONResponse(result,headers={"Cache-Control":"private, no-store"})
        except LegacyScopeControlError as exc:
            return JSONResponse({"detail":{"error":exc.code}},exc.status_code)
        except ManagedContinuityError as exc:
            return JSONResponse(exc.envelope,exc.http_status)
        except ClusterUnavailable:
            return JSONResponse({"detail":{"error":"MANAGED_CLUSTER_UNAVAILABLE"}},503)
        except Exception:
            return JSONResponse({"detail":{"error":"CONTINUITY_RUNTIME_FAILED","correlation_id":"v3-agent-runtime"}},500)
    @app.get("/api/v1/projects/{project}/assignments/{assignment}/scope-request-context")
    async def scope_request_context(project: str,assignment: str,request: Request):
        from .managed_v3_scope import request_context
        return await scope_dispatch(request_context,protocol,unquote(project).strip(),assignment,
                                    request.headers.get(ROLE_TOKEN_HEADER,""))

    async def scope_dispatch(fn,*args):
        from .scope_workflow import ScopeDecisionError
        try:
            response=await asyncio.to_thread(fn,*args)
            if response is None:
                return JSONResponse({},404,headers={NOT_MANAGED:"1"})
            if response.get("error") and response.get("status_code"):
                return JSONResponse({"detail":response},response["status_code"])
            return JSONResponse(response,headers={"Cache-Control":"private, no-store"})
        except (LegacyScopeControlError,ScopeDecisionError) as exc:
            return JSONResponse({"detail":{"error":exc.code}},exc.status_code)
        except ManagedContinuityError as exc:
            return JSONResponse(exc.envelope,exc.http_status)
        except ClusterUnavailable:
            return JSONResponse({"detail":{"error":"MANAGED_CLUSTER_UNAVAILABLE"}},503)
        except Exception:
            return JSONResponse({"detail":{"error":"CONTINUITY_RUNTIME_FAILED","correlation_id":"v3-scope"}},500)

    @app.get("/api/v1/projects/{project}/sprints/{sprint}/scope-requests")
    @app.post("/api/v1/projects/{project}/sprints/{sprint}/scope-requests")
    @app.post("/api/v1/projects/{project}/sprints/{sprint}/scope-requests/{request_id}/validate")
    @app.post("/api/v1/projects/{project}/sprints/{sprint}/scope-requests/{request_id}/decisions")
    async def scope_requests(project: str,sprint: str,request: Request,request_id: str=""):
        from .managed_v3_scope import control
        raw=bytearray()
        async for chunk in request.stream():
            if len(raw)+len(chunk)>256*1024:
                return JSONResponse({"detail":{"error":"SCOPE_REQUEST_TOO_LARGE"}},413)
            raw.extend(chunk)
        action=("list" if request.method=="GET" else "create" if not request_id
                else "validate" if request.url.path.endswith("/validate") else "decide")
        if seq.reserved_token(request.headers.get(ROLE_TOKEN_HEADER,"")) and action!="create":
            return JSONResponse({"detail":{"error":"SEQUENTIAL_PROTOCOL_ROUTE_FORBIDDEN"}},403)
        actor=request.headers.get(OPERATOR_HEADER,"")
        if not re.fullmatch(r"credentialed_operator|operator-[0-9a-f]{16}",actor):
            actor=""
        return await scope_dispatch(control,protocol,unquote(project).strip(),sprint,action,request_id,
                                    bytes(raw),request.headers.get(ROLE_TOKEN_HEADER,""),actor)

    @app.get("/internal/v3/scope/{project}")
    @app.get("/internal/v3/scope/{project}/{sprint}")
    async def private_scope_snapshot(project: str,sprint: str | None=None):
        from .managed_v3_scope import private_snapshot
        return await scope_dispatch(private_snapshot,protocol,project,sprint)

    @app.post("/internal/v3/scope/{project}/{sprint}/decision")
    async def private_scope_decision(project: str,sprint: str,request: Request):
        from .managed_v3_scope import control
        raw=bytearray()
        async for chunk in request.stream():
            if len(raw)+len(chunk)>BODY_LIMIT:
                return JSONResponse({"detail":{"error":"SCOPE_REQUEST_TOO_LARGE"}},413)
            raw.extend(chunk)
        data=json.loads(raw)
        actor=request.headers.get(OPERATOR_HEADER,"")
        if not re.fullmatch(r"credentialed_operator|operator-[0-9a-f]{16}",actor):
            actor=""
        action=data["action"]
        if action not in ("create","validate","decide") or (data.get("notification") and (
                action=="create" or (action=="decide" and data["payload"].get("action") not in ("approve","reject")))):
            return JSONResponse({"detail":{"error":"NOTIFICATION_ACTION_FORBIDDEN"}},400)
        return await scope_dispatch(control,protocol,project,sprint,action,data["request_id"],
                                    json.dumps(data["payload"]).encode(),request.headers.get(ROLE_TOKEN_HEADER,""),actor,data.get("notification"))

    @app.post("/internal/v3/scope/{project}/{sprint}/source/{assignment}/{commit}")
    async def private_scope_source(project: str,sprint: str,assignment: str,commit: str,request: Request):
        from .managed_v3_scope import stage_canonical_source,request_context
        from .managed_runtime_v3 import MAX_BUNDLE
        import tempfile
        token=request.headers.get(ROLE_TOKEN_HEADER,"")
        admission=await scope_dispatch(request_context,protocol,project,assignment,token)
        if admission.status_code!=200 or json.loads(admission.body)["sprint_id"]!=sprint:
            return admission if admission.status_code!=200 else JSONResponse({"detail":{"error":"SCOPE_SPRINT_CONFLICT"}},409)
        if not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})",commit):
            return JSONResponse({"detail":{"error":"SCOPE_SOURCE_INVALID"}},400)
        with tempfile.TemporaryDirectory(prefix="v3-scope-source-",dir=protocol.store.scratch) as temp:
            bundle=Path(temp)/"source.bundle"
            size=0
            with bundle.open("wb") as f:
                async for chunk in request.stream():
                    size+=len(chunk)
                    if size>MAX_BUNDLE:
                        return JSONResponse({"detail":{"error":"SCOPE_SOURCE_TOO_LARGE"}},413)
                    f.write(chunk)
            return await scope_dispatch(stage_canonical_source,protocol,project,sprint,assignment,commit,bundle,token)

    @app.get("/api/v1/projects/{project}/sprints/{sprint}/scope-amendments/preflight")
    @app.post("/api/v1/projects/{project}/sprints/{sprint}/scope-amendments")
    async def scope_amendment_preflight(project: str,sprint: str,request: Request):
        from .managed_v3_workflow import load,scope_projection
        from .scope_workflow import scope_revision,execution_revision
        project=unquote(project).strip()
        with protocol.store.connect() as c:
            if not c.execute("SELECT 1 FROM sprints WHERE project=?",(project,)).fetchone():
                return JSONResponse({},404,headers={NOT_MANAGED:"1"})
            if not re.fullmatch(r"credentialed_operator|operator-[0-9a-f]{16}",request.headers.get(OPERATOR_HEADER,"")):
                return JSONResponse({"detail":{"error":"OPERATOR_SESSION_REQUIRED"}},401)
            if not c.execute("SELECT 1 FROM sprints WHERE project=? AND sprint=?",(project,sprint)).fetchone():
                return JSONResponse({"detail":{"error":"SCOPE_SPRINT_CONFLICT"}},409)
            state,archive,domain=load(c,project,sprint)
            # The legacy one-shot endpoint applies only to its old sequential
            # conditional graph. Managed native execution uses the versioned
            # human ledger and never bypasses its validation or ACK.
            if request.method=="POST":
                return JSONResponse({"detail":{"error":"SCOPE_HUMAN_DECISION_REQUIRED"}},409)
            projection=scope_projection(state,domain)
            return JSONResponse({"schema_version":1,"runtime_type":"managed_workspace_v1","applicable":False,
                "project_id":project,"sprint_id":sprint,"execution_revision":execution_revision(projection),
                "effective_scope_revision":scope_revision(projection),"amendment_mode":"versioned_v2",
                "accepts_new_amendment":state["legacy_status"]=="active",
                "versioned_apply_mechanism":"human_scope_workflow",
                "scope_request_endpoint":f"/api/v1/projects/{project}/sprints/{sprint}/scope-requests","mutated":False,
                "source_repository":{"repository_key":archive["repository"]["canonical_remote"],"resolution":"verified_bundle"}},
                headers={"Cache-Control":"private, no-store"})

    @app.post("/api/v1/sprints/{sprint}/repair")
    async def graph_repair(sprint: str,request: Request):
        from .managed_v3_repair import repair
        with protocol.store.connect() as c:
            if not c.execute("SELECT 1 FROM sprints WHERE sprint=?",(sprint,)).fetchone():
                return JSONResponse({},404,headers={NOT_MANAGED:"1"})
        if not re.fullmatch(r"credentialed_operator|operator-[0-9a-f]{16}",request.headers.get(OPERATOR_HEADER,"")):
            return JSONResponse({"detail":{"error":"OPERATOR_SESSION_REQUIRED"}},401)
        raw=bytearray()
        async for chunk in request.stream():
            if len(raw)+len(chunk)>BODY_LIMIT:
                return JSONResponse({"detail":{"error":"MANAGED_FORWARD_BODY_TOO_LARGE"}},413)
            raw.extend(chunk)
        try:
            payload=ManagedContinuityRuntime.parse_body(bytes(raw),"v3-graph-repair")
        except ManagedContinuityError as exc:
            return JSONResponse(exc.envelope,exc.http_status)
        return await scope_dispatch(repair,protocol.store,sprint,payload)

    # Guard the remaining incompatible routes for already imported projects.
    # An unsupported operation is never permitted to mutate a different
    # authority merely because it lacks a v3 implementation.
    @app.api_route("/{path:path}",methods=["GET","POST","PUT","PATCH","DELETE"])
    async def legacy_guard(path: str,request: Request):
        path="/"+path
        project=PROJECT_GUARD.fullmatch(path)
        sprint=SPRINT_GUARD.fullmatch(path)
        known=False
        with protocol.store.connect() as c:
            if project:
                known=bool(c.execute("SELECT 1 FROM sprints WHERE project=? LIMIT 1",(unquote(project[1]).strip(),)).fetchone())
            elif sprint:
                known=bool(c.execute("SELECT 1 FROM sprints WHERE sprint=? LIMIT 1",(sprint[1],)).fetchone())
        if known:
            return JSONResponse({"detail":{"error":"V3_PROTOCOL_OPERATION_NOT_AVAILABLE","correlation_id":"v3-compatibility-guard"}},409)
        return JSONResponse({},404,headers={NOT_MANAGED:"1"})
    return app


class UnixConnection(http.client.HTTPConnection):
    def __init__(self,path):
        super().__init__("localhost",timeout=150)
        self.path=path

    def connect(self):
        self.sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def proxy_request(path,method,route,body,token,actor=""):
    connection=UnixConnection(path)
    try:
        connection.request(method,route,body=body,headers={
            "Content-Type":"application/json",ROLE_TOKEN_HEADER:token,OPERATOR_HEADER:actor})
        response=connection.getresponse()
        result=response.read(REPLY_LIMIT+1)
        if len(result)>REPLY_LIMIT:
            raise ValueError("v3 response exceeded limit")
        return response.status,result,response.getheader(NOT_MANAGED)=="1"
    finally:
        connection.close()


def proxy_bundle(path,route,bundle,token):
    connection=UnixConnection(path)
    try:
        with Path(bundle).open("rb") as stream:
            connection.request("POST",route,body=stream,headers={"Content-Length":str(Path(bundle).stat().st_size),
                "Content-Type":"application/octet-stream",ROLE_TOKEN_HEADER:token})
            response=connection.getresponse()
            result=response.read(REPLY_LIMIT+1)
            if len(result)>REPLY_LIMIT:
                raise ValueError("v3 response exceeded limit")
            return response.status,result,response.getheader(NOT_MANAGED)=="1"
    finally:
        connection.close()


class AgentProxy:
    """No fallback on transport failure: an imported sprint must never run on v2."""
    def __init__(self,app,path,operator=None,scope_bridge=False):
        self.app,self.path,self.operator,self.scope_bridge=app,path,operator,scope_bridge

    async def __call__(self,scope,receive,send):
        if scope["type"]!="http":
            return await self.app(scope,receive,send)
        path,method=scope["path"],scope["method"]
        tokens=[v for k,v in scope["headers"] if k.lower()==ROLE_TOKEN_HEADER.lower().encode()]
        reserved=any(seq.reserved_token(v.decode("latin1")) for v in tokens)
        if reserved and len(tokens)!=1:
            return await JSONResponse({"detail":{"error":"INVALID_MANAGED_SPRINT_REQUEST"}},400)(scope,receive,send)
        # The host owns notification metadata and canonical checkout routing.
        # It uses the private native bridge, never the legacy writer.
        if self.scope_bridge and re.fullmatch(r"/api/v1/projects/[^/]+/sprints/[^/]+/scope-requests(?:/[^/]+/(?:validate|decisions))?",path):
            if reserved and not (method=="POST" and path.endswith("/scope-requests")
                                 and tokens[0].decode("latin1").startswith(seq.CAP_PREFIX)):
                return await JSONResponse({"detail":{"error":"SEQUENTIAL_PROTOCOL_ROUTE_FORBIDDEN"}},403)(scope,receive,send)
            return await self.app(scope,receive,send)
        if reserved:
            is_launcher=tokens[0].decode("latin1").startswith(seq.SESSION_PREFIX)
            allowed=(path==IDENTITY_ROUTE and method in ("GET","POST")) or (path==REPOSITORY_ROUTE and method=="POST")
            if not is_launcher:
                allowed=(method=="POST" and (MATCH.fullmatch(path) or DELIVERY_MATCH.fullmatch(path))) or bool(
                    method in ("GET","POST") and re.fullmatch(
                        r"/api/v1/projects/[^/]+/assignments/[^/]+/(?:effective-scope(?:/ack)?|scope-request-context)",path))
                if not self.scope_bridge and method=="POST" and re.fullmatch(r"/api/v1/projects/[^/]+/sprints/[^/]+/scope-requests",path):
                    allowed=True
            if not allowed:
                return await JSONResponse({"detail":{"error":"SEQUENTIAL_PROTOCOL_ROUTE_FORBIDDEN"}},403)(scope,receive,send)
        routed=(reserved and path==IDENTITY_ROUTE and method in ("GET","POST")) or (method=="POST" and (MATCH.fullmatch(path) or path==REPOSITORY_ROUTE or DELIVERY_MATCH.fullmatch(path))) or (
            method in ("GET","POST","PUT","PATCH","DELETE") and (PROJECT_GUARD.fullmatch(path) or SPRINT_GUARD.fullmatch(path)))
        if not routed:
            if reserved:
                return await JSONResponse({"detail":{"error":"SEQUENTIAL_PROTOCOL_ROUTE_FORBIDDEN"}},403)(scope,receive,send)
            return await self.app(scope,receive,send)
        raw=bytearray()
        limit=4096 if DELIVERY_MATCH.fullmatch(path) else BODY_LIMIT
        while True:
            message=await receive()
            if message["type"]=="http.disconnect":
                return
            raw.extend(message.get("body",b""))
            if len(raw)>limit:
                return await JSONResponse({"error":"MANAGED_FORWARD_BODY_TOO_LARGE"},413)(scope,receive,send)
            if not message.get("more_body"):
                break
        # Legacy receipts remain the responsibility of the existing queue
        # authority. Never forward a v3 capability to it, including after
        # restart, expiry or an unavailable private service.
        if DELIVERY_MATCH.fullmatch(path):
            from .managed_v3_agent import DELIVERY_PREFIX
            try:
                from .managed_continuity import ManagedContinuityRuntime
                payload=ManagedContinuityRuntime.parse_body(bytes(raw),"v3-delivery")
                receipt=payload.get("receipt") if isinstance(payload,dict) else None
            except ManagedContinuityError as exc:
                return await JSONResponse(exc.envelope,exc.http_status)(scope,receive,send)
            if not isinstance(receipt,str) or not receipt.startswith(DELIVERY_PREFIX):
                if reserved:
                    return await JSONResponse({"detail":{"error":"SEQUENTIAL_PROTOCOL_ROUTE_FORBIDDEN"}},403)(scope,receive,send)
                delivered=False
                async def legacy_receive():
                    nonlocal delivered
                    if delivered:
                        return await receive()
                    delivered=True
                    return {"type":"http.request","body":bytes(raw),"more_body":False}
                return await self.app(scope,legacy_receive,send)
        tokens=[v for k,v in scope["headers"] if k.lower()==ROLE_TOKEN_HEADER.lower().encode()]
        if len(tokens)>1:
            return await JSONResponse({"detail":{"error":"INVALID_MANAGED_SPRINT_REQUEST"}},400)(scope,receive,send)
        actor=""
        # Only the trusted host authenticates this private marker. Never copy
        # the caller's private header, even if it is present.
        if self.operator and ((method=="POST" and (SPRINT_GUARD.fullmatch(path) or
                re.search(r"/scope-requests/[^/]+/(validate|decisions)$",path))) or
                re.search(r"/scope-amendments(?:/preflight)?$",path)):
            from fastapi import HTTPException
            try:
                actor=self.operator(Request(scope))
            except HTTPException:
                pass  # unmanaged requests retain their original auth route
        try:
            route=scope.get("raw_path") or scope["path"].encode("ascii")
            status,body,unmanaged=await asyncio.to_thread(proxy_request,self.path,method,route.decode("ascii"),
                                                         bytes(raw),(tokens[0] if tokens else b"").decode("latin1"),*([actor] if actor else []))
        except (OSError,ValueError,http.client.HTTPException,AttributeError):
            return await JSONResponse({"detail":{"error":"MANAGED_RUNTIME_UNAVAILABLE","correlation_id":"v3-agent-proxy"}},
                                      503)(scope,receive,send)
        if unmanaged and status==404 and reserved:
            return await JSONResponse({"detail":{"error":"SEQUENTIAL_PROJECT_MISMATCH"}},403)(scope,receive,send)
        if unmanaged and status==404 and not DELIVERY_MATCH.fullmatch(path):
            delivered=False
            async def replay():
                nonlocal delivered
                if delivered:
                    return await receive()
                delivered=True
                return {"type":"http.request","body":bytes(raw),"more_body":False}
            return await self.app(scope,replay,send)
        from starlette.responses import Response
        return await Response(body,status,media_type="application/json",headers={"Cache-Control":"private, no-store"})(scope,receive,send)


def main():
    import uvicorn
    path=Path(os.environ.get("NGINX_QA_V3_AGENT_SOCKET","/agent-control/agent.sock"))
    config=read_json(Path("/workflow/workflow.json"))
    credentials=read_json(Path("/agent-auth/roles.json"))
    sessions_file=Path("/agent-auth/sessions.json")
    sessions=read_json(sessions_file) if sessions_file.exists() else {}
    store=RuntimeStore("/managed-v3","/managed-artifacts")
    if store.cluster:
        store.pin("workflow",digest(config))
    protocol=AgentProtocol(store,credentials,"/managed-results",config.get("nodes",{}),
                           sessions=sessions,integration=config.get("integration",{}))
    uvicorn.run(create_app(protocol),uds=str(path),access_log=False,log_level="warning")


if __name__=="__main__":
    main()
