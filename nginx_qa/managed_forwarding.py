"""Authenticated, local-host RPC for the managed background owner.

Only four fixed POST route shapes are admitted. The rendezvous file lives
next to the managed database in its already validated, service-private root.
No URL or destination host is taken from a request. A mutual challenge
prevents a stale port from receiving request credentials. Once a request
is sent it is never automatically replayed; durable API idempotency remains
the caller's responsibility after an ambiguous disconnect.
"""
from __future__ import annotations

import asyncio
import base64
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import stat
import struct
from typing import Callable

from starlette.requests import Request
from starlette.responses import JSONResponse, Response

ROUTES = re.compile(
    r"/api/v1/(?:projects/[^/]+/(?:sprints/start-from-git|pending-sprints/[^/]+/start|agents/[^/]+/whoami)|sprints/[^/]+/repair)\Z"
)
MAX_BODY = 4 * 1024 * 1024
MAX_RESPONSE = 32 * 1024 * 1024
MAX_META = 64 * 1024
MAX_CONNECTIONS = 8
HOP = {b"connection", b"keep-alive", b"proxy-authenticate", b"proxy-authorization",
       b"te", b"trailer", b"transfer-encoding", b"upgrade", b"content-length"}


class ForwardingError(RuntimeError):
    pass


def _proof(key: bytes, role: bytes, challenge: bytes, nonce: bytes) -> bytes:
    return hmac.digest(key, b"nginx-qa/managed-forward/v1/" + role + challenge + nonce, "sha256")


async def _frame_read(reader, limit):
    size = struct.unpack("!I", await reader.readexactly(4))[0]
    if size > limit:
        raise ForwardingError("frame exceeds limit")
    return await reader.readexactly(size)


async def _frame_write(writer, data, limit):
    if len(data) > limit:
        raise ForwardingError("frame exceeds limit")
    writer.write(struct.pack("!I", len(data)))
    writer.write(data)
    await writer.drain()


def _encode(data):
    return json.dumps(data, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def _b64(data):
    return base64.b64encode(data).decode("ascii")


def _unb64(data):
    return base64.b64decode(data, validate=True)


def _headers(headers):
    values = list(headers)
    blocked = HOP | {name.strip().lower() for key,value in values
                     if key.lower() == b"connection" for name in value.split(b",")}
    return [(key.lower(),value) for key,value in values if key.lower() not in blocked]


def _wire_headers(headers):
    return [[_b64(k),_b64(v)] for k,v in _headers(headers)]


def _read_headers(values):
    return _headers([(_unb64(k),_unb64(v)) for k,v in values])


def _read_private_descriptor(path):
    # Reject symlinks and non-regular files, check the opened descriptor (not
    # a separate path stat) on POSIX. Windows relies on the private root ACL.
    mode = os.lstat(path).st_mode
    if not stat.S_ISREG(mode):
        raise ForwardingError("invalid rendezvous file")
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    with os.fdopen(fd, "rb") as file:
        info = os.fstat(file.fileno())
        if not stat.S_ISREG(info.st_mode) or (
            os.name != "nt" and (info.st_uid != os.getuid() or info.st_mode & 0o077)
        ):
            raise ForwardingError("unsafe rendezvous file")
        raw = file.read(1025)
    if len(raw)>1024:
        raise ForwardingError("invalid rendezvous size")
    doc=json.loads(raw)
    port,key=doc["port"],bytes.fromhex(doc["key"])
    if doc.get("version")!=1 or type(port) is not int or not 1<=port<=65535 or len(key)!=32:
        raise ForwardingError("invalid rendezvous")
    return port,key


def _publish(path, port, key):
    temporary = path.with_name(path.name+"."+secrets.token_hex(12)+".tmp")
    try:
        fd=os.open(temporary,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        with os.fdopen(fd,"wb") as file:
            file.write(_encode({"version":1,"port":port,"key":key.hex()}))
            file.flush(); os.fsync(file.fileno())
        os.replace(temporary,path)
    finally:
        temporary.unlink(missing_ok=True)


async def _close(writer):
    if writer is not None:
        writer.close()
        try:
            await asyncio.wait_for(writer.wait_closed(), 2)
        except (OSError,TimeoutError):
            pass


class ManagedForwarder:
    def __init__(self, path, app, is_owner: Callable[[],bool], *, timeout=600, discovery_timeout=5):
        self.path=Path(path)
        self.app=app
        self.is_owner=is_owner
        self.timeout=timeout
        self.discovery_timeout=discovery_timeout
        self._server=None
        self._key=None
        self._connections=set()
        self._outbound=0
        self._draining=False

    async def start(self):
        if self._server is not None:
            return
        self._draining=False
        self._key=secrets.token_bytes(32)
        server=await asyncio.start_server(self._receive,"127.0.0.1",0,limit=MAX_META)
        try:
            port=server.sockets[0].getsockname()[1]
            _publish(self.path,port,self._key)
        except BaseException:
            server.close()
            await server.wait_closed()
            raise
        self._server=server

    async def close(self):
        self._draining=True
        if self._server is None:
            return
        self._server.close()
        await self._server.wait_closed()
        # Stop publication first; already authenticated/in-flight operations
        # finish while ownership and the local supervisor are still held.
        try:
            _,key=_read_private_descriptor(self.path)
            if hmac.compare_digest(key,self._key):
                self.path.unlink(missing_ok=True)
        except (OSError,ValueError,KeyError,TypeError,ForwardingError):
            pass
        while self._connections:
            await asyncio.gather(*tuple(self._connections),return_exceptions=True)
        self._server=None
        self._key=None

    async def _receive(self, reader, writer):
        task=asyncio.current_task()
        if self._draining or len(self._connections)>=MAX_CONNECTIONS:
            await _close(writer)
            return
        self._connections.add(task)
        try:
            async with asyncio.timeout(5):
                challenge=secrets.token_bytes(32)
                writer.write(challenge)
                await writer.drain()
                data=await reader.readexactly(64)
                nonce,proof=data[:32],data[32:]
                if not hmac.compare_digest(proof,_proof(self._key,b"client",challenge,nonce)):
                    return
                writer.write(_proof(self._key,b"server",challenge,nonce))
                await writer.drain()
                # One authenticated RPC per connection. Only fixed routes.
                meta=json.loads(await _frame_read(reader,MAX_META))
                body=await _frame_read(reader,MAX_BODY)
            if not self.is_owner() or self._draining:
                await self._respond(writer,503,[(b"retry-after",b"1"),(b"content-type",b"application/json")],b'{"error":"MANAGED_OWNER_NOT_READY"}')
                return
            if meta.get("method")!="POST" or not ROUTES.fullmatch(meta.get("path","")):
                await self._respond(writer,403,[(b"content-type",b"application/json")],b'{"error":"MANAGED_FORWARD_ROUTE_FORBIDDEN"}')
                return
            # Do not impose a short server-side cancellation deadline on a
            # possibly durable mutation. A disconnected caller is ambiguous.
            status,headers,content=await self._dispatch(meta,body)
            async with asyncio.timeout(10):
                await self._respond(writer,status,headers,content)
        except (OSError,TimeoutError,ValueError,KeyError,TypeError,ForwardingError,asyncio.IncompleteReadError):
            pass
        except Exception:
            # No raw headers, payloads, tokens or exceptions in the log.
            try:
                await self._respond(writer,500,[(b"content-type",b"application/json")],b'{"error":"MANAGED_FORWARD_EXECUTION_FAILED"}')
            except Exception:
                pass
        finally:
            self._connections.discard(task)
            await _close(writer)

    async def _respond(self,writer,status,headers,content):
        await _frame_write(writer,_encode({"status":status,"headers":_wire_headers(headers)}),MAX_META)
        await _frame_write(writer,content,MAX_RESPONSE)

    async def _dispatch(self,meta,body):
        headers=_read_headers(meta["headers"])
        headers.append((b"content-length",str(len(body)).encode("ascii")))
        scope={"type":"http","asgi":{"version":"3.0","spec_version":"2.4"},
               "http_version":meta["http_version"],"method":"POST","scheme":meta["scheme"],
               "path":meta["path"],"raw_path":_unb64(meta["raw_path"]),
               "root_path":meta["root_path"],"query_string":_unb64(meta["query"]),
               "headers":headers,"client":tuple(meta["client"]) if meta["client"] else None,
               "server":tuple(meta["server"]) if meta["server"] else None,
               "state":{}}
        sent=False
        status=None
        response_headers=[]
        chunks=[]
        size=0
        async def receive():
            nonlocal sent
            if not sent:
                sent=True
                return {"type":"http.request","body":body,"more_body":False}
            # Streaming middleware may monitor for disconnect. The original
            # client disconnect must not cancel an accepted managed mutation.
            await asyncio.Future()
        async def send(message):
            nonlocal status,response_headers,size
            if message["type"]=="http.response.start":
                status=message["status"]
                response_headers=message.get("headers",[])
            elif message["type"]=="http.response.body":
                piece=message.get("body",b"")
                size+=len(piece)
                if size>MAX_RESPONSE:
                    raise ForwardingError("response exceeds limit")
                chunks.append(piece)
        await self.app(scope,receive,send)
        if status is None:
            raise ForwardingError("no response")
        return status,response_headers,b"".join(chunks)

    async def _connect(self):
        end=asyncio.get_running_loop().time()+self.discovery_timeout
        while True:
            writer=None
            try:
                port,key=await asyncio.to_thread(_read_private_descriptor,self.path)
                async with asyncio.timeout(min(1.5,max(0.01,end-asyncio.get_running_loop().time()))):
                    reader,writer=await asyncio.open_connection("127.0.0.1",port,limit=MAX_META)
                    challenge=await reader.readexactly(32)
                    nonce=secrets.token_bytes(32)
                    writer.write(nonce+_proof(key,b"client",challenge,nonce))
                    await writer.drain()
                    proof=await reader.readexactly(32)
                    if not hmac.compare_digest(proof,_proof(key,b"server",challenge,nonce)):
                        raise ForwardingError("owner authentication failed")
                    return reader,writer
            except asyncio.CancelledError:
                await _close(writer)
                raise
            except (OSError,TimeoutError,ValueError,KeyError,TypeError,ForwardingError,asyncio.IncompleteReadError):
                await _close(writer)
                if asyncio.get_running_loop().time()>=end:
                    raise ForwardingError("managed owner unavailable") from None
                await asyncio.sleep(.1)

    async def forward(self, request: Request, *, body: bytes | None = None):
        if request.method!="POST" or not ROUTES.fullmatch(request.scope["path"]):
            return JSONResponse(status_code=403,content={"error":"MANAGED_FORWARD_ROUTE_FORBIDDEN"})
        if self._outbound>=MAX_CONNECTIONS:
            return JSONResponse(status_code=503,content={"error":"MANAGED_FORWARD_BUSY"},headers={"Retry-After":"1"})
        self._outbound+=1
        writer=None
        submitted=False
        try:
            if body is None:
                bounded=bytearray()
                async for chunk in request.stream():
                    if len(bounded)+len(chunk)>MAX_BODY:
                        return JSONResponse(status_code=413,content={"error":"MANAGED_FORWARD_BODY_TOO_LARGE"})
                    bounded.extend(chunk)
                body=bounded
            elif len(body)>MAX_BODY:
                return JSONResponse(status_code=413,content={"error":"MANAGED_FORWARD_BODY_TOO_LARGE"})
            s=request.scope
            meta=_encode({"method":"POST","path":s["path"],"raw_path":_b64(s.get("raw_path",s["path"].encode())),
                          "query":_b64(s.get("query_string",b"")),"root_path":s.get("root_path",""),
                          "scheme":s.get("scheme","http"),"http_version":s.get("http_version","1.1"),
                          "client":s.get("client"),"server":s.get("server"),"headers":_wire_headers(s["headers"])})
            if len(meta)>MAX_META:
                return JSONResponse(status_code=431,content={"error":"MANAGED_FORWARD_HEADERS_TOO_LARGE"})
            reader,writer=await self._connect()
            # No retry after this point, even if write or read fails.
            submitted=True
            async with asyncio.timeout(self.timeout):
                await _frame_write(writer,meta,MAX_META)
                await _frame_write(writer,body,MAX_BODY)
                result=json.loads(await _frame_read(reader,MAX_META))
                content=await _frame_read(reader,MAX_RESPONSE)
            response=Response(content,status_code=result["status"])
            response.raw_headers=_read_headers(result["headers"])+[(b"content-length",str(len(content)).encode())]
            return response
        except (OSError,TimeoutError,ValueError,KeyError,TypeError,ForwardingError,asyncio.IncompleteReadError):
            return JSONResponse(status_code=504 if submitted else 503,
                content={"error":"MANAGED_FORWARD_RESULT_UNKNOWN" if submitted else "MANAGED_OWNER_UNAVAILABLE"},
                headers={"Retry-After":"1","Cache-Control":"no-store"})
        finally:
            self._outbound-=1
            await _close(writer)
