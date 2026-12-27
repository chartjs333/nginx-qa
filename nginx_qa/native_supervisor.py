"""Bounded client for the Server Edition Linux execution authority.

Only an operator-provisioned job name crosses this protocol, never argv, paths,
environment variables, credentials or saved host PIDs.
"""
from __future__ import annotations

import json
import re
import socket
from pathlib import Path

SOCKET_PATH = Path("/control/supervisor.sock")
IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,96}\Z")


class SupervisorUnavailable(RuntimeError):
    """No confirmed reply. The caller must query status/retry the same generation."""


class SupervisorRejected(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _id(value: str, *, previous=False) -> str:
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value) or (value == "-" and not previous):
        raise ValueError("invalid supervisor identifier")
    return value


def request(operation: str, *, job=None, generation=None, previous=None,
            socket_path=SOCKET_PATH) -> dict:
    if operation == "status":
        command = "status"
    elif operation == "start":
        command = f"start {_id(job)} {_id(generation)} {_id(previous, previous=True)}"
    elif operation == "stop":
        command = f"stop {_id(generation)}"
    else:
        raise ValueError("invalid supervisor operation")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(2)
            sock.connect(str(socket_path))
            sock.sendall((command + "\n").encode("ascii"))
            with sock.makefile("rb") as stream:
                raw = stream.readline(4097)
            if not raw.endswith(b"\n") or len(raw) > 4096:
                raise ValueError("invalid response framing")
            reply = json.loads(raw)
            if not isinstance(reply, dict) or type(reply.get("ok")) is not bool:
                raise ValueError("invalid response")
            if reply["ok"] and (
                reply.get("phase") not in ("idle", "pending", "running", "completed", "failed", "stopped")
                or not isinstance(reply.get("generation"), str)
                or not isinstance(reply.get("job"), str)
            ):
                raise ValueError("invalid response state")
    except (OSError, ValueError, TypeError, AttributeError) as exc:
        raise SupervisorUnavailable("native supervisor unavailable; command outcome may be unknown") from exc
    if not reply["ok"]:
        code = reply.get("error")
        if code not in ("busy", "unknown_job", "generation_conflict", "invalid_command"):
            raise SupervisorUnavailable("invalid supervisor response")
        raise SupervisorRejected(code)
    return reply
