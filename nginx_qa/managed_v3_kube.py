"""Private pod setup and read-only readiness checks for the v3 control plane.

Kubernetes projected Secret/ConfigMap files are symlinks, while the existing
v3 authority and credential readers deliberately require ordinary files.
Copy the explicitly selected inputs once into a pod-private emptyDir.
No privileged init container, fsGroup rewrite of shared Git storage, or
application-side Kubernetes credentials are needed.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import stat
import tempfile

NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}\Z")
MAX_FILE = 1024 * 1024


def _name(value):
    if not isinstance(value, str) or not NAME.fullmatch(value) or value in (".", ".."):
        raise ValueError("invalid pod input name")
    return value


def private_dir(root, name):
    path = root / _name(name)
    path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError("pod scratch directory is not private")
    return path


def check_artifact_root(path):
    """Check the shared filesystem without changing its owner or permissions."""
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != 0 or info.st_gid != 10001
            or stat.S_IMODE(info.st_mode) != 0o770):
        raise ValueError("shared artifact root must be root:10001 mode 0770")


def prepare(plan, *, inputs=Path("/inputs"), output=Path("/prepared")):
    """Prepare only trusted deployment input. Never print credential contents."""
    if not isinstance(plan, dict) or set(plan) != {"dirs", "files"}:
        raise ValueError("invalid pod preparation plan")
    dirs, files = plan["dirs"], plan["files"]
    if (not isinstance(dirs, list) or not isinstance(files, list)
            or len(dirs) > 32 or len(files) > 64 or not all(isinstance(d, str) for d in dirs)
            or len(set(dirs)) != len(dirs)):
        raise ValueError("invalid pod preparation plan")
    destinations = {name: private_dir(output, name) for name in dirs}
    seen = set()
    for entry in files:
        if not isinstance(entry, list) or len(entry) != 4:
            raise ValueError("invalid pod input")
        source, name, target, optional = entry
        _name(source); _name(name); _name(target)
        if target not in destinations or type(optional) is not bool or (target, name) in seen:
            raise ValueError("invalid or duplicated pod input")
        seen.add((target, name))
        src = inputs / source / name
        # The source is the kubelet's trusted, read-only projected volume.
        # The destination is never a symlink and never the shared artifact PVC.
        try:
            with src.open("rb") as stream:
                raw = stream.read(MAX_FILE + 1)
        except FileNotFoundError:
            if optional:
                (destinations[target] / name).unlink(missing_ok=True)
                continue
            raise ValueError("required pod input missing") from None
        if len(raw) > MAX_FILE:
            raise ValueError("pod input exceeds size limit")
        directory = destinations[target]
        destination = directory / name
        fd, temporary = tempfile.mkstemp(prefix=".input-", dir=directory)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(temporary, 0o400)
            os.replace(temporary, destination)
        finally:
            Path(temporary).unlink(missing_ok=True)


def ready(role):
    """Database/marker/policy readiness, not liveness and not initialization."""
    from .managed_git_safety import SecretPolicy
    from .managed_runtime_v3 import digest, read_json
    from .managed_v3_cluster_db import Authority

    authority = Authority.configured()
    if authority is None:
        return False
    marker = Path("/managed-artifacts/.cluster-authority")
    if marker.is_symlink() or not marker.is_file() or marker.read_text(encoding="ascii").strip() != authority.identity:
        return False
    if role == "controller":
        policy = ("workflow", digest(read_json(Path("/workflow/workflow.json"))))
    elif role == "publisher":
        policy = ("publication", digest(read_json(Path("/publication/targets.json"))))
    else:
        raise ValueError("unknown readiness role")
    return pinned_ready(authority, (policy, ("secret-scan", SecretPolicy.configured().digest)))


def pinned_ready(authority, checks):
    # Probes must not take the exclusive normal writer/placement advisory
    # locks. A read-only snapshot also guarantees they cannot mutate policies.
    with authority.raw() as raw, raw.transaction():
        raw.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        authority.check(raw)
        for name, expected in checks:
            row = raw.execute("SELECT digest FROM v3_cluster_policy WHERE name=%s", (name,)).fetchone()
            if not row or row[0] != expected:
                return False
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    setup = commands.add_parser("prepare")
    setup.add_argument("--plan", required=True)
    setup.add_argument("--check-artifacts", action="store_true")
    probe = commands.add_parser("ready")
    probe.add_argument("--role", choices=("controller", "publisher"), required=True)
    args = parser.parse_args()
    try:
        if args.command == "prepare":
            if args.check_artifacts:
                check_artifact_root(Path("/managed-artifacts"))
            prepare(json.loads(args.plan))
        elif not ready(args.role):
            raise ValueError("control plane not ready")
    except (OSError, ValueError, RuntimeError, TypeError, KeyError):
        # Configuration/credential contents and database diagnostics are private.
        parser.exit(1, "managed v3 Kubernetes preparation/readiness failed\n")


if __name__ == "__main__":
    main()
