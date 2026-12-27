"""Thin managed-operation adapter for the C++ pool authority.

The native pool owns preparation, placement, reconciliation, health, retry,
termination and durable checkpoints. This module does not launch children,
maintain in-memory ownership or interpret container PIDs as host PIDs.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import re
import socket

from nginx_qa.native_supervisor import SupervisorRejected, SupervisorUnavailable

SOCKET = Path("/pool-control/pool.sock")
ID = re.compile(r"[A-Za-z0-9_-]{1,96}\Z")
HEALTH = re.compile(r"/(?!/)[A-Za-z0-9/_.~\-]{0,127}\Z")
ERRORS = frozenset({
    "invalid_command", "generation_conflict", "process_conflict", "unknown_run",
    "assignment_busy", "placement_conflict", "no_capacity", "no_compatible_executor",
})


def _id(value):
    if not isinstance(value, str) or value == "-" or not ID.fullmatch(value):
        raise ValueError("invalid managed identity")
    return value


def _integer(value, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("invalid managed resource or time limit")
    return str(value)


@dataclass(frozen=True)
class ManagedAttempt:
    """Explicit isolated-execution attempt; not a host Windows process receipt."""

    generation: str
    project: str
    sprint: str
    assignment: str
    process: str
    job: str
    cpu_percent: int
    memory_bytes: int
    process_count: int
    wall_time_seconds: int
    max_attempts: int
    port: int
    health_path: str
    startup_seconds: int = 15
    backoff_seconds: int = 5
    artifact: str | None = None
    git_head: str | None = None
    git_branch: str | None = None
    git_cwd: str | None = None

    def wire(self):
        ids = [_id(value) for value in (self.generation, self.project, self.sprint,
                                        self.assignment, self.process, self.job)]
        if not isinstance(self.health_path, str) or not HEALTH.fullmatch(self.health_path):
            raise ValueError("invalid local health path")
        wire = ids + [
            _integer(self.cpu_percent, 1, 6400),
            _integer(self.memory_bytes, 16 * 1024**2, 1024**4),
            _integer(self.process_count, 4, 65536),
            _integer(self.wall_time_seconds, 1, 86400),
            _integer(self.max_attempts, 1, 10),
            _integer(self.port, 1024, 65535),
            self.health_path,
            _integer(self.startup_seconds, 1, 300),
            _integer(self.backoff_seconds, 0, 3600),
        ]
        fields = (self.artifact, self.git_head, self.git_branch, self.git_cwd)
        if any(x is not None for x in fields):
            if (not all(isinstance(x, str) for x in fields) or
                    not re.fullmatch(r"[0-9a-f]{64}", self.artifact) or
                    not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", self.git_head) or
                    not _relative(self.git_branch, branch=True) or not _relative(self.git_cwd)):
                raise ValueError("invalid isolated Git workspace")
            wire.extend(fields)
        return " ".join(wire)


def _relative(value, *, branch=False):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9/_.-]{1,128}", value):
        return False
    if value == "." and not branch:
        return True
    return (".." not in value and (not branch or value != "HEAD") and
            all(p and p[0] not in ".-" and not p.endswith((".", ".lock"))
                for p in value.split("/")))


class NativeManagedProcessAdapter:
    """Use the same managed identifiers through a namespace-aware C++ backend.

    This is deliberately not a substitute for the v2 host managed runtime store:
    a native attempt has its own workspace and namespace-local port/PID.
    """

    def __init__(self, socket_path=SOCKET, *, timeout=12):
        self.socket_path = Path(socket_path)
        self.timeout = timeout

    def _request(self, command):
        if not hasattr(socket, "AF_UNIX"):
            raise SupervisorUnavailable("managed pool requires Unix domain sockets")
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                # Placement may inspect both slots and a bounded number of IPC calls.
                sock.settimeout(self.timeout)
                sock.connect(str(self.socket_path))
                sock.sendall((command + "\n").encode("ascii"))
                with sock.makefile("rb") as file:
                    line = file.readline(65537)
            if not line.endswith(b"\n") or len(line) > 65536:
                raise ValueError("invalid pool response frame")
            reply = json.loads(line)
            if not isinstance(reply, dict) or type(reply.get("ok")) is not bool:
                raise ValueError("invalid pool response")
        except (OSError, ValueError, UnicodeError) as exc:
            raise SupervisorUnavailable("managed pool unavailable; command outcome may be unknown") from exc
        if not reply["ok"]:
            code = reply.get("error")
            if code not in ERRORS:
                raise SupervisorUnavailable("invalid native pool error")
            raise SupervisorRejected(code)
        return reply

    def prepare(self, attempt: ManagedAttempt):
        return self._request("prepare " + attempt.wire())

    def launch_prepared(self, generation):
        return self._request("launch " + _id(generation))

    def stop(self, generation):
        return self._request("stop " + _id(generation))

    def reconcile(self, generation):
        """Return the durable reconciled snapshot (native daemon reconciles continuously)."""
        return self._request("status " + _id(generation))

    def pool_status(self):
        return self._request("pool")

    def checkpoints(self, generation):
        result = self.reconcile(generation)
        return {"generation": result["generation"], "sequence": result["checkpoint_sequence"],
                "checkpoints": result["checkpoints"]}


def export_stopped_host_attempt(context, *, generation, job, expected_legacy_command,
                                isolated_workspace=False, startup_seconds=15):
    """Translate a *quiesced* host managed record to a new isolated attempt.

    The caller is the trusted legacy supervisor/operator, not a public process
    request. Do not reuse a host process ID, PID receipt, or host port lease for
    the new execution. No existing Git workspace or resolved secret is copied.
    """
    import hashlib

    if isolated_workspace is not True:
        raise ValueError("explicit approval of an independent workspace is required")
    process = context.process
    lease = context.lease
    if (process.get("state") not in ("STOPPED", "FAILED") or
            lease.get("status") != "released" or
            lease.get("process_id") != process.get("process_id")):
        raise ValueError("host attempt must be terminal with a released lease")
    assignment = process.get("assignment_id")
    related = context.runtime_state.get("processes")
    if not isinstance(related, list) or any(
        p.get("assignment_id") == assignment and
        p.get("state") in ("PREPARED", "STARTING", "HEALTHY", "STOPPING")
        for p in related if isinstance(p, dict)
    ):
        raise ValueError("a live host attempt still owns this assignment")
    command = process.get("command_redacted")
    if (not isinstance(expected_legacy_command, (list, tuple)) or
            not expected_legacy_command or not isinstance(command, list) or
            command != list(expected_legacy_command)):
        raise ValueError("host command is not the explicitly approved mapping")
    if process.get("environment_redacted") != {}:
        raise ValueError("native migration does not carry host environment or secrets")
    limits = process.get("resource_limits")
    health = process.get("health_endpoint")
    if not isinstance(limits, dict) or not isinstance(health, dict):
        raise ValueError("invalid frozen host resource or health policy")
    if health.get("host") != "127.0.0.1" or health.get("port") != lease.get("port"):
        raise ValueError("invalid frozen host port binding")
    previous_id = _id(process.get("process_id"))
    generation = _id(generation)
    new_process = "native-" + hashlib.sha256(
        (previous_id + "\0" + generation).encode("ascii")
    ).hexdigest()[:40]
    remaining = 1
    if process.get("restart_policy") == "on_failure":
        # A migration is an explicit new attempt; preserve the remaining retry
        # ceiling, including cases where the old policy was exhausted.
        limit = process.get("max_restart_attempts")
        used = process.get("restart_attempt")
        if type(limit) is not int or type(used) is not int or not 0 <= used <= limit <= 20:
            raise ValueError("invalid frozen retry policy")
        remaining = max(1, min(10, 1 + limit - used))
    attempt = ManagedAttempt(
        generation=generation, project=context.project_id, sprint=context.sprint_id,
        assignment=assignment, process=new_process, job=job,
        cpu_percent=limits.get("cpu_percent"), memory_bytes=limits.get("memory_bytes"),
        process_count=limits.get("process_count"), wall_time_seconds=limits.get("wall_time_seconds"),
        max_attempts=remaining, port=health.get("port"), health_path=health.get("path"),
        startup_seconds=startup_seconds, backoff_seconds=process.get("restart_backoff_seconds", 5),
    )
    attempt.wire()  # fail before returning unsupported identities/limits
    return attempt
