"""ACK-only client for the repository's legacy polling/report entry points.

Set NGINX_QA_AGENT_QUEUE_URL, NGINX_QA_AGENT_RESULT_URL and
NGINX_QA_AGENT_DELIVERY_FILE (a private, persistent file unique to each agent).
Receipts never go to stdout. Renew explicitly during long-running work.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from nginx_qa.process_coordinator import ProcessLeaderLock


class DeliveryError(RuntimeError):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def request_json(url, method="GET", value=None):
    data = None if value is None else json.dumps(value, ensure_ascii=False).encode()
    req = Request(url, data=data, headers={"Content-Type": "application/json"}, method=method)
    with build_opener(NoRedirect()).open(req, timeout=30) as response:
        return json.load(response)


def _origin(url):
    u = urlsplit(url)
    if u.scheme not in ("http", "https") or not u.hostname or u.username or u.password or u.fragment:
        raise DeliveryError("Invalid HTTP endpoint")
    if u.scheme == "http" and u.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise DeliveryError("Remote endpoints must use HTTPS")
    return (u.scheme, u.hostname, u.port or (443 if u.scheme == "https" else 80))


class AgentDelivery:
    def __init__(self, state, queue_url, result_url=None):
        self.state = Path(state)
        self.queue_url = queue_url
        self.result_url = result_url
        origin = _origin(queue_url)
        if (not re.fullmatch(r"/(?:work|test|work-design|test-design)/[^/]+|/(?:worker|tester|consultant)/all/[^/]+|/api/v1/groups/[^/]+/agents/[^/]+/tasks", urlsplit(queue_url).path)):
            raise DeliveryError("Configure a phone-bound or group task queue")
        if result_url and _origin(result_url) != origin:
            raise DeliveryError("Result endpoint must have the same origin")
        self.state.parent.mkdir(parents=True, exist_ok=True)
        self.lock = ProcessLeaderLock(self.state.with_name(self.state.name + ".lock"))

    @classmethod
    def from_env(cls):
        try:
            return cls(os.environ["NGINX_QA_AGENT_DELIVERY_FILE"], os.environ["NGINX_QA_AGENT_QUEUE_URL"],
                       os.environ.get("NGINX_QA_AGENT_RESULT_URL"))
        except KeyError:
            raise DeliveryError("Set NGINX_QA_AGENT_DELIVERY_FILE and NGINX_QA_AGENT_QUEUE_URL") from None

    def _enter(self):
        if not self.lock.try_acquire():
            raise DeliveryError("Another client is using this delivery file")

    def _save(self, state):
        fd, name = tempfile.mkstemp(prefix=".delivery-", dir=self.state.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf8") as handle:
                json.dump(state, handle, ensure_ascii=False)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(name, self.state)
        finally:
            if os.path.exists(name):
                os.unlink(name)

    def _load(self):
        if not self.state.exists():
            raise DeliveryError("No saved delivery")
        if self.state.is_symlink() or (os.name != "nt" and self.state.stat().st_mode & 0o077):
            raise DeliveryError("Delivery file must be private")
        value = json.loads(self.state.read_text(encoding="utf8"))
        if value["queue_url"] != self.queue_url or value.get("result_url") != self.result_url:
            raise DeliveryError("Delivery endpoints changed; restore original configuration")
        return value

    def claim(self, seconds=300):
        if not 1 <= seconds <= 3600:
            raise DeliveryError("Lease must be 1–3600 seconds")
        self._enter()
        try:
            if self.state.exists():
                raise DeliveryError("Saved delivery exists: renew, ACK or NACK before polling")
            u = urlsplit(self.queue_url)
            query = [(k,v) for k,v in parse_qsl(u.query) if k != "lease_seconds"]
            query.append(("lease_seconds", str(seconds)))
            item = request_json(urlunsplit(u._replace(query=urlencode(query))))
            delivery = item.get("delivery", {})
            if not isinstance(item.get("id"), str) or not isinstance(delivery.get("receipt"), str):
                raise DeliveryError("Server did not return a reliable delivery; task cannot be executed")
            self._save({"queue_url": self.queue_url, "result_url": self.result_url, "item": item})
            return {k: v for k,v in item.items() if k != "delivery"}
        finally:
            self.lock.release()

    def _settle(self, state, action, **extra):
        u = urlsplit(self.queue_url)
        url = urlunsplit((u.scheme,u.netloc,"/api/v1/queue-deliveries/"+action,"",""))
        item = state["item"]
        result = request_json(url,"POST",{"id":item["id"],"receipt":item["delivery"]["receipt"],**extra})
        if action == "renew":
            if result.get("expires_at") is not None:
                item["delivery"]["expires_at"] = result["expires_at"]
            self._save(state)
        else:
            self.state.unlink()
        return result

    def settle(self, action, seconds=300):
        self._enter()
        try:
            state = self._load()
            return self._settle(state,action,**({"lease_seconds":seconds} if action=="renew" else {}))
        finally:
            self.lock.release()

    def complete_report(self, report):
        if not self.result_url:
            raise DeliveryError("Set NGINX_QA_AGENT_RESULT_URL")
        fingerprint = hashlib.sha256(json.dumps(report,ensure_ascii=False,sort_keys=True).encode()).hexdigest()
        self._enter()
        try:
            state = self._load()
            if state.get("result_sent") != fingerprint:
                if state.get("result_sent") or state.get("result_sending"):
                    raise DeliveryError("Previous result is different or uncertain; reconcile manually, do not repost")
                state["result_sending"] = fingerprint
                self._save(state)
                request_json(self.result_url, "POST", report)
                state["result_sent"] = fingerprint
                state.pop("result_sending")
                self._save(state)
            return self._settle(state,"ack")
        finally:
            self.lock.release()


def poll_from_env(interval=5, attempts=None):
    client = AgentDelivery.from_env()
    i = 0
    while attempts is None or i < attempts:
        i += 1
        try:
            print(json.dumps(client.claim(), ensure_ascii=False))
            return 0
        except HTTPError as exc:
            if exc.code != 404:
                print(f"Queue HTTP {exc.code}; stopping without consuming a task")
                return 1
        if attempts is None or i < attempts:
            time.sleep(interval)
    return 1


def complete_report_from_env(report):
    AgentDelivery.from_env().complete_report(report)
    print("Result accepted and delivery acknowledged")


def cli():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("claim","ack","nack","renew"))
    parser.add_argument("--lease-seconds", type=int, default=300)
    args = parser.parse_args()
    try:
        client = AgentDelivery.from_env()
        if args.action == "claim":
            print(json.dumps(client.claim(args.lease_seconds), ensure_ascii=False))
        else:
            client.settle(args.action,args.lease_seconds)
            print(args.action+" accepted")
    except HTTPError as exc:
        parser.exit(1,f"HTTP {exc.code}; saved delivery retained if present\n")
    except (DeliveryError,OSError,ValueError) as exc:
        parser.exit(1, (str(exc) if isinstance(exc,DeliveryError) else "Delivery IO failed")+"\n")


if __name__ == "__main__":
    cli()
