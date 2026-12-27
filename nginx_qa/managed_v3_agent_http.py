"""Private Unix-socket V3 agent endpoint and bounded Server Edition ASGI proxy."""
from __future__ import annotations

import asyncio
import http.client
import json
import os
from pathlib import Path
import re
import socket

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .managed_continuity import ManagedContinuityError
from .managed_runtime_v3 import RuntimeStore, read_json
from .managed_v3_agent import AgentProtocol, ROLE_TOKEN_HEADER

ROUTE = "/api/v1/projects/{project}/agents/{phone}/whoami"
MATCH = re.compile(r"/api/v1/projects/[^/]+/agents/[^/]+/whoami\Z")
BODY_LIMIT = 4*1024*1024
REPLY_LIMIT = 4*1024*1024
NOT_MANAGED = "x-nginx-qa-v3-unmanaged"


def create_app(protocol):
    app=FastAPI(docs_url=None,redoc_url=None,openapi_url=None)
    @app.post(ROUTE)
    async def whoami(project: str, phone: str, request: Request):
        raw=bytearray()
        async for chunk in request.stream():
            if len(raw)+len(chunk)>BODY_LIMIT:
                return JSONResponse({"error":"MANAGED_FORWARD_BODY_TOO_LARGE"},413)
            raw.extend(chunk)
        try:
            response=await asyncio.to_thread(protocol.submit,project,phone,bytes(raw),request.headers.get(ROLE_TOKEN_HEADER,""))
            if response is None:
                return JSONResponse({},404,headers={NOT_MANAGED:"1"})
            return JSONResponse(response)
        except ManagedContinuityError as exc:
            return JSONResponse(exc.envelope,exc.http_status)
        except Exception:
            # Avoid displaying archived host paths, secrets or SQLite errors.
            return JSONResponse({"detail":{"error":"CONTINUITY_RUNTIME_FAILED","correlation_id":"v3-agent-runtime"}},500)
    return app


class UnixConnection(http.client.HTTPConnection):
    def __init__(self,path):
        super().__init__("localhost",timeout=150)
        self.path=path

    def connect(self):
        self.sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def proxy_request(path,route,body,token):
    connection=UnixConnection(path)
    try:
        connection.request("POST",route,body=body,headers={
            "Content-Type":"application/json",ROLE_TOKEN_HEADER:token})
        response=connection.getresponse()
        result=response.read(REPLY_LIMIT+1)
        if len(result)>REPLY_LIMIT:
            raise ValueError("v3 response exceeded limit")
        return response.status,result,response.getheader(NOT_MANAGED)=="1"
    finally:
        connection.close()


class AgentProxy:
    """No fallback on transport failure: an imported sprint must never run on v2."""
    def __init__(self,app,path):
        self.app,self.path=app,path

    async def __call__(self,scope,receive,send):
        if scope["type"]!="http" or scope["method"]!="POST" or not MATCH.fullmatch(scope["path"]):
            return await self.app(scope,receive,send)
        raw=bytearray()
        while True:
            message=await receive()
            if message["type"]=="http.disconnect":
                return
            raw.extend(message.get("body",b""))
            if len(raw)>BODY_LIMIT:
                return await JSONResponse({"error":"MANAGED_FORWARD_BODY_TOO_LARGE"},413)(scope,receive,send)
            if not message.get("more_body"):
                break
        tokens=[v for k,v in scope["headers"] if k.lower()==ROLE_TOKEN_HEADER.lower().encode()]
        if len(tokens)>1:
            return await JSONResponse({"detail":{"error":"INVALID_MANAGED_SPRINT_REQUEST"}},400)(scope,receive,send)
        try:
            route=scope.get("raw_path") or scope["path"].encode("ascii")
            status,body,unmanaged=await asyncio.to_thread(proxy_request,self.path,route.decode("ascii"),
                                                         bytes(raw),(tokens[0] if tokens else b"").decode("latin1"))
        except (OSError,ValueError,http.client.HTTPException,AttributeError):
            return await JSONResponse({"detail":{"error":"MANAGED_RUNTIME_UNAVAILABLE","correlation_id":"v3-agent-proxy"}},
                                      503)(scope,receive,send)
        if unmanaged and status==404:
            delivered=False
            async def replay():
                nonlocal delivered
                if delivered:
                    return await receive()
                delivered=True
                return {"type":"http.request","body":bytes(raw),"more_body":False}
            return await self.app(scope,replay,send)
        from starlette.responses import Response
        return await Response(body,status,media_type="application/json")(scope,receive,send)


def main():
    import uvicorn
    path=Path(os.environ.get("NGINX_QA_V3_AGENT_SOCKET","/agent-control/agent.sock"))
    config=read_json(Path("/workflow/workflow.json"))
    credentials=read_json(Path("/agent-auth/roles.json"))
    protocol=AgentProtocol(RuntimeStore("/managed-v3","/managed-artifacts"),credentials,"/managed-results",config.get("nodes",{}))
    uvicorn.run(create_app(protocol),uds=str(path),access_log=False,log_level="warning")


if __name__=="__main__":
    main()
