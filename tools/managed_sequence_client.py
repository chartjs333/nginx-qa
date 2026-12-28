"""Trusted launcher for the legacy 'Who am I?' conversation over v3.

Keep this object and its launcher credential outside the AI worker's process,
tools and prompts. Give the worker only public_identity() and use submit()
to return its result. One launcher can reuse one worker across logical roles;
the server never trusts a role or phone selected by the worker.
"""
from __future__ import annotations

import json
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler

from nginx_qa.managed_v3_agent import ROLE_TOKEN_HEADER
from nginx_qa.managed_v3_session import SESSION_PREFIX, valid_token


class ProtocolError(RuntimeError):
    def __init__(self,status):
        self.status=status
        super().__init__(f"managed sequence HTTP {status}")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class SequentialClient:
    def __init__(self, origin, launcher_key, repository=None, project=None, *, lease_seconds=300):
        url=urlsplit(origin)
        if (not url.hostname or url.username or url.password or url.path not in ("","/")
                or url.query or url.fragment or (url.scheme!="https" and
                    not (url.scheme=="http" and url.hostname in ("127.0.0.1","localhost","::1")))):
            raise ValueError("sequence server requires HTTPS or explicit loopback HTTP")
        if not valid_token(launcher_key,SESSION_PREFIX):
            raise ValueError("invalid launcher credential")
        self.origin=origin.rstrip("/")
        self._key=launcher_key
        self._opener=build_opener(ProxyHandler({}),NoRedirect())
        if (repository is None)!=(project is None):
            raise ValueError("repository and project must both be specified or both be automatic")
        self.automatic=project is None
        self.discovery={"git_address":repository,"project_id":project,"lease_seconds":lease_seconds}
        self._claim=None
        self._lease_lost=False

    def _request(self,path,credential,payload=None,*,method="POST"):
        request=Request(self.origin+path,headers={"Content-Type":"application/json",ROLE_TOKEN_HEADER:credential},
                        data=None if payload is None else json.dumps(payload,ensure_ascii=False).encode(),method=method)
        try:
            with self._opener.open(request,timeout=150) as response:
                raw=response.read(4*1024*1024+1)
        except HTTPError as exc:
            raise ProtocolError(exc.code) from None
        if len(raw)>4*1024*1024:
            raise ValueError("sequence response limit exceeded")
        return json.loads(raw)

    def whoami(self):
        """Recover the same uncompleted assignment even after a process restart."""
        # Use a fixed route and origin, not a URL supplied by a worker or reply.
        start=self._request("/api/v1/agents/whoami",self._key,method="GET")
        if self.automatic:
            if (not isinstance(start.get("git_address"),str) or not isinstance(start.get("project_id"),str)
                    or type(start.get("cluster_lease_seconds")) is not int):
                raise ValueError("pooled cluster identity required")
            self.discovery.update(git_address=start["git_address"],project_id=start["project_id"])
        elif start.get("project_id")!=self.discovery["project_id"]:
            raise ValueError("sequence project mismatch")
        claim=self._request("/api/v1/agents/whoami/repository",self._key,self.discovery)
        seq=claim["sequence"]
        if (claim.get("project_id")!=self.discovery["project_id"] or seq["assignment_id"]!=claim["active_task"]["id"]
                or seq["phone"]!=claim["agent"]["phone"]):
            raise ValueError("sequence assignment mismatch")
        self._claim=claim
        self._lease_lost=False
        return self.public_identity()

    def heartbeat(self):
        """Renew the current pooled host lease without exposing the launcher key."""
        if not self.automatic or self._claim is None:
            raise ValueError("no pooled launcher assignment")
        try:
            reply=self._request("/api/v1/agents/whoami",self._key,method="GET")
            if (reply.get("project_id")!=self._claim["project_id"]
                    or reply.get("cluster_session")!=self._claim["sequence"]["session"]):
                raise ValueError("pooled identity moved")
        except (ProtocolError,OSError,ValueError):
            self._lease_lost=True
            raise

    def keepalive(self):
        """Use with a trusted launcher around a long external agent call.
        A failed heartbeat fences local result submission; the server also
        checks lease expiry independently."""
        from contextlib import contextmanager
        import threading
        @contextmanager
        def active():
            if not self.automatic:
                yield
                return
            stop=threading.Event()
            def maintain():
                while not stop.wait(20):
                    try:
                        self.heartbeat()
                    except (ProtocolError,OSError,ValueError):
                        return
            thread=threading.Thread(target=maintain,daemon=True)
            thread.start()
            try:
                yield
            finally:
                stop.set()
                thread.join(timeout=5)
        return active()

    def public_identity(self):
        """Return the card for an untrusted worker, never either credential."""
        if self._claim is None:
            raise ValueError("no active sequence identity")
        # Detach the result: a worker cannot mutate the retained grant.
        obj=json.loads(json.dumps(self._claim))
        obj["sequence"].pop("capability")
        if "delivery" in obj:
            obj["delivery"].pop("receipt")
        return obj

    def _current(self,assignment):
        if self._lease_lost:
            raise ValueError("pooled launcher lease was lost; discard in-flight result")
        if self._claim is None or self._claim["active_task"]["id"]!=assignment:
            raise ValueError("worker result is not for the current assignment")
        return self._claim,self._claim["sequence"]["capability"]

    def acknowledge(self,assignment):
        """Call AFTER durable receipt of this exact identity by the worker."""
        claim,cap=self._current(assignment)
        if claim.get("delivery_acknowledged"):
            return self.public_identity()
        self._request("/api/v1/queue-deliveries/ack",cap,{"id":assignment,"receipt":claim["delivery"]["receipt"]})
        renewed=self.whoami()
        if renewed["active_task"]["id"]!=assignment:
            raise ValueError("assignment changed during delivery acknowledgement")
        return renewed

    def acknowledge_scope(self,assignment,scope_context):
        """The worker must explicitly acknowledge the current effective scope."""
        claim,cap=self._current(assignment)
        path=f"/api/v1/projects/{quote(claim['project_id'],safe='')}/assignments/{quote(assignment,safe='')}/effective-scope/ack"
        self._request(path,cap,{"schema_version":1,"scope_context":scope_context})
        renewed=self.whoami()
        if renewed["active_task"]["id"]!=assignment:
            raise ValueError("assignment changed during scope acknowledgement")
        return renewed

    def submit(self,payload):
        """The launcher chooses the URL; a worker cannot claim another role."""
        claim,cap=self._current(payload.get("assignment_id"))
        if not claim.get("execution_authorized"):
            raise ValueError("delivery or effective scope has not been acknowledged")
        path=f"/api/v1/projects/{quote(claim['project_id'],safe='')}/agents/{quote(claim['agent']['phone'],safe='')}/whoami"
        return self._request(path,cap,payload)
