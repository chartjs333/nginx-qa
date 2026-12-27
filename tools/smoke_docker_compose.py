"""Smoke test against a disposable running Docker Compose instance.

Run phase 'claim', recreate the container with the same volume, then phase
'verify'. No third-party HTTP client or real Git remote is required.
"""
import argparse
import json
from pathlib import Path
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

CHANNEL = "/worker/all/9999"
POLL = CHANNEL + "?to_phone=9998"
ACK = "/api/v1/queue-deliveries/ack"
MESSAGE = "compose-persistence-smoke"


def run(phase, base, state):
    def request(path, expected=200, payload=None, decode=True):
        body = None if payload is None else json.dumps(payload).encode()
        req = Request(base + path, data=body, headers={"Content-Type": "application/json"})
        try:
            with urlopen(req, timeout=15) as response:
                status, raw = response.status, response.read()
        except HTTPError as error:
            status, raw = error.code, error.read()
        if status != expected:
            raise AssertionError(f"{path}: expected {expected}, got {status}: {raw[:500]!r}")
        return json.loads(raw) if decode else raw

    assert b"<html" in request("/", decode=False).lower()
    request("/api/v1/group-templates")
    settings = request("/api/v1/sequential-sprint-prompt/settings")
    assert settings["directory_template"].endswith("/prompts/{repository}")
    request("/scheduled-tasks?limit=1")
    if phase == "claim":
        assert request("/queues?queue=worker-all&limit=1")["queues"]["worker-all"] == 0
        created = request(CHANNEL, 201, {
            "message": MESSAGE, "from_phone": "9997", "to_phone": "9998",
        })
        request(POLL, 428)
        leased = request(POLL + "&lease_seconds=1")
        assert leased["id"] == created["id"] and leased["message"] == MESSAGE
        assert leased["delivery"]["attempt"] == 1
        state.write_text(json.dumps({
            "id": leased["id"], "receipt": leased["delivery"]["receipt"],
        }), encoding="utf-8")
    else:
        original = json.loads(state.read_text(encoding="utf-8"))
        time.sleep(1.1)
        leased = request(POLL + "&lease_seconds=60")
        assert leased["id"] == original["id"] and leased["message"] == MESSAGE
        assert leased["delivery"]["attempt"] == 2
        request(ACK, 409, original)
        request(ACK, 200, {"id": leased["id"], "receipt": leased["delivery"]["receipt"]})
        request(POLL + "&lease_seconds=60", 404)
        assert request("/queues?queue=worker-all&limit=1")["queues"]["worker-all"] == 0
        request("/history?limit=10")
    print(f"Docker {phase} smoke passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["claim", "verify"])
    parser.add_argument("--url", default="http://127.0.0.1:8025")
    parser.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    run(args.phase, args.url.rstrip("/"), args.state)
