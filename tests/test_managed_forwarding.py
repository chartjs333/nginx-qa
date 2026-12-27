import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import FastAPI, Request
from starlette.responses import JSONResponse, Response
from nginx_qa.managed_forwarding import ManagedForwarder, MAX_BODY
from nginx_qa.process_coordinator import ProcessLeaderLock


ROUTE = "/api/v1/projects/example/sprints/start-from-git"
ROUTES = [ROUTE, "/api/v1/projects/example/pending-sprints/p1/start",
          "/api/v1/sprints/s1/repair", "/api/v1/projects/example/agents/9000/whoami"]


def worker(root):
    app=FastAPI()
    lock=ProcessLeaderLock(root/"owner.lock")
    assert lock.try_acquire()
    @app.post("/{path:path}")
    async def handle(request: Request):
        body=await request.body()
        if body==b"crash":
            with (root/"effect").open("ab") as f:
                f.write(b"x");f.flush();os.fsync(f.fileno())
            os._exit(17)
        if request.headers.get("authorization")!="Bearer test":
            return JSONResponse({"error":"denied"},403)
        return Response(body,status_code=207,headers={"x-role":request.headers.get("x-role",""),
            "x-query":request.url.query,"x-host":request.headers["host"],"x-scheme":request.url.scheme,
            "set-cookie":"result=ok; Secure","content-type":"application/octet-stream"})
    async def run():
        f=ManagedForwarder(root/"owner.forward.json",app,lambda:lock.owned)
        await f.start()
        print("ready",flush=True)
        try:
            await asyncio.Future()
        finally:
            await f.close()
            lock.release()
    asyncio.run(run())


class ForwardingTests(unittest.IsolatedAsyncioTestCase):
    async def test_process_forwarding_and_failover_without_replay(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); children=[]
            def start():
                p=subprocess.Popen([sys.executable,"-m","tests.test_managed_forwarding","worker",tmp],
                                   stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                children.append(p)
                self.assertEqual(p.stdout.readline().strip(),"ready")
                return p
            leader=await asyncio.to_thread(start)
            app=FastAPI()
            forward=ManagedForwarder(root/"owner.forward.json",app,lambda:False,
                                     timeout=3,discovery_timeout=.5)
            @app.post("/{path:path}")
            async def handle(request: Request):
                return await forward.forward(request)
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="https://api.example") as c:
                    headers={"authorization":"Bearer test","x-role":"architect"}
                    for path in ROUTES:
                        result=await c.post(path+"?q=one%20two",headers=headers,content=b"\x00\xff")
                        self.assertEqual(result.status_code,207,result.text)
                        self.assertEqual(result.content,b"\x00\xff")
                        self.assertEqual(result.headers["x-role"],"architect")
                        self.assertEqual(result.headers["x-query"],"q=one%20two")
                        self.assertEqual(result.headers["x-host"],"api.example")
                        self.assertEqual(result.headers["x-scheme"],"https")
                        self.assertEqual(result.headers["set-cookie"],"result=ok; Secure")
                    denied=await c.post(ROUTE,content=b"test")
                    self.assertEqual(denied.status_code,403)
                    self.assertEqual((await c.post("/not-managed",headers=headers)).status_code,403)
                    self.assertEqual((await c.post(ROUTE,headers=headers,content=b"x"*(MAX_BODY+1))).status_code,413)
                    crash=await c.post(ROUTE,headers=headers,content=b"crash")
                    self.assertEqual(crash.status_code,504,crash.text)
                    self.assertEqual(crash.json()["error"],"MANAGED_FORWARD_RESULT_UNKNOWN")
                    self.assertEqual(await asyncio.to_thread(leader.wait,5),17)
                    self.assertEqual((root/"effect").read_bytes(),b"x")
                    self.assertEqual((await c.post(ROUTE,headers=headers)).status_code,503)
                    successor=await asyncio.to_thread(start)
                    self.assertEqual((await c.post(ROUTE,headers=headers,content=b"new")).status_code,207)
                    self.assertEqual((root/"effect").read_bytes(),b"x")
            finally:
                for p in children:
                    if p.poll() is None:
                        p.kill()
                    await asyncio.to_thread(p.wait,5)
                    p.stdout.close();p.stderr.close()

    async def test_forged_owner_never_receives_credentials(self):
        from nginx_qa.managed_forwarding import _publish
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"owner.forward.json"
            seen=[]
            disconnected=asyncio.Event()
            async def fake(reader,writer):
                try:
                    writer.write(b"c"*32);await writer.drain()
                    seen.append(await reader.readexactly(64))
                    try:
                        writer.write(b"f"*32);await writer.drain()
                        seen.append(await reader.read())
                    except (ConnectionResetError, BrokenPipeError):
                        # Rejection can reset the socket while the forged proof
                        # is being written, or while waiting for request bytes.
                        pass
                finally:
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except (ConnectionResetError, BrokenPipeError):
                        pass
                    finally:
                        disconnected.set()
            server=await asyncio.start_server(fake,"127.0.0.1",0)
            try:
                _publish(path,server.sockets[0].getsockname()[1],b"k"*32)
                app=FastAPI()
                forward=ManagedForwarder(path,app,lambda:False,discovery_timeout=.2)
                @app.post("/{path:path}")
                async def handle(request:Request):
                    return await forward.forward(request)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as c:
                    result=await c.post(ROUTE,headers={"authorization":"SECRET"},content=b"PRIVATE")
                    self.assertEqual(result.status_code,503)
                await asyncio.wait_for(disconnected.wait(), timeout=5)
                self.assertTrue(seen)
                self.assertNotIn(b"SECRET",b"".join(seen))
                self.assertNotIn(b"PRIVATE",b"".join(seen))
                self.assertTrue(all(len(x) in (0,64) for x in seen))
            finally:
                server.close();await server.wait_closed()

    async def test_real_routes_delegate_to_forwarder(self):
        import main
        forwarded=AsyncMock(return_value=JSONResponse({"forwarded":True},202))
        with patch.object(main,"managed_background_available",return_value=False), \
             patch.object(main,"forward_managed_request",forwarded):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),base_url="http://test") as c:
                for route in (ROUTES[0],ROUTES[2]):
                    result=await c.post(route,json={})
                    self.assertEqual(result.status_code,202,result.text)
        self.assertEqual(forwarded.await_count,2)


if __name__=="__main__":
    if len(sys.argv)==3 and sys.argv[1]=="worker":
        worker(Path(sys.argv[2]))
    else:
        unittest.main()
