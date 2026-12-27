"""Fail-closed local Git history scanning. Reports never contain object contents."""
from __future__ import annotations

import json
import errno
from contextlib import contextmanager
import time
import os
from pathlib import Path
import re
import subprocess
import tempfile

RULES = {
    "private-key": rb"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----",
    "github-token": rb"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})\b",
    "aws-access-key": rb"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b",
    "slack-token": rb"\bxox[baprs]-[A-Za-z0-9-]{12,}\b",
    "jwt": rb"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b",
    "credential-url": rb"\bhttps?://[^\s/@:]{1,128}:[^\s/@]{4,256}@",
    "literal-credential": rb"""(?im)\b(?:password|passwd|api[_-]?key|access[_-]?token|client[_-]?secret|secret[_-]?key)\s*[:=]\s*["'][A-Za-z0-9_+/=.@!#$%^&*-]{12,}["']""",
}
PATTERNS = {name: re.compile(value) for name, value in RULES.items()}
MAX_OBJECT = 64 * 1024 * 1024
MAX_FINDINGS = 1000
OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")


class HistoryBlocked(ValueError):
    def __init__(self, report):
        self.report = report
        super().__init__("Git history scan blocked operation; inspect redacted scan report")


def git_env():
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "WINDIR", "TEMP", "TMP") if k in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0",
               GIT_NO_REPLACE_OBJECTS="1", GIT_CONFIG_COUNT="0", GIT_ALLOW_PROTOCOL="file")
    return env


def git(root, *args, env=None, allowed=(0,), timeout=600):
    proc = subprocess.run(["git", "-c", "core.hooksPath=" + os.devnull, "-c", "core.fsmonitor=false",
                           "-c", "pack.windowMemory=32m", "-c", "pack.threads=1",
                           "-c", "core.deltaBaseCacheLimit=16m", "-c", "gc.auto=0",
                           "-c", "maintenance.auto=false", "-c", "gc.autoDetach=false",
                           "-C", str(root), *args], env=env or git_env(), stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if proc.returncode not in allowed:
        # stderr may contain a credential or untrusted repository content.
        raise ValueError("Git operation failed: " + args[0])
    return proc


@contextmanager
def git_tempdir(*, prefix, scratch=None):
    """Bounded retry for transient pack-index sharing and cleanup races."""
    temporary=tempfile.TemporaryDirectory(prefix=prefix,dir=scratch)
    try:
        yield Path(temporary.name)
    finally:
        for attempt in range(11):
            try:
                temporary.cleanup()
                break
            except OSError as exc:
                transient=exc.errno in (errno.ENOTEMPTY,errno.EBUSY,errno.EACCES,errno.EPERM)
                if not transient or attempt==10:
                    raise
                time.sleep(.2*(attempt+1))


def scan_history(repo, *revisions):
    """Scan reachable raw objects (including removed files and commit messages).

    Use temporary files for object inventory, bounded per-object memory, and a
    fresh cat-file per batch. Oversized/unreadable objects block the operation.
    No raw matches, filenames, or Git stderr enter the report.
    """
    findings = []
    count = 0
    with tempfile.TemporaryFile(dir=repo) as inventory:
        command = ["git", "-C", str(repo), "rev-list", "--objects", "--no-object-names", *revisions]
        p = subprocess.run(command, env=git_env(), stdin=subprocess.DEVNULL, stdout=inventory,
                           stderr=subprocess.DEVNULL, timeout=600)
        if p.returncode:
            raise ValueError("Git history inventory failed")
        inventory.seek(0)
        command = ["git", "-C", str(repo), "cat-file", "--batch"]
        with subprocess.Popen(command, env=git_env(), stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as reader:
            try:
                for line in inventory:
                    oid = line.decode("ascii").strip()
                    if not OID.fullmatch(oid):
                        raise ValueError("invalid Git object identity")
                    count += 1
                    reader.stdin.write(line)
                    reader.stdin.flush()
                    fields = reader.stdout.readline(256).decode("ascii").split()
                    if len(fields) != 3 or fields[0] != oid:
                        raise ValueError("Git object unavailable during scan")
                    _, meta, size = fields
                    size = int(size)
                    if size > MAX_OBJECT:
                        findings.append({"object": oid, "type": meta, "rule": "object-too-large"})
                        break
                    raw = reader.stdout.read(size)
                    if len(raw) != size or reader.stdout.read(1) != b"\n":
                        raise ValueError("Git object changed during scan")
                    findings.extend({"object": oid, "type": meta, "rule": name}
                                    for name, pattern in PATTERNS.items() if pattern.search(raw))
                    if len(findings) >= MAX_FINDINGS:
                        break
            finally:
                # Close the protocol normally: on Windows Git's launcher may
                # have a child holding a memory-mapped pack index. Killing the
                # launcher immediately leaves that child and its handles alive.
                reader.stdin.close()
                reader.stdout.close()
                try:
                    code=reader.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    reader.kill()
                    reader.wait()
                    raise ValueError("Git object reader did not exit")
                if code and not findings:
                    raise ValueError("Git object reader exited unsuccessfully")
    return {"version": 1, "objects_scanned": count, "findings": findings[:MAX_FINDINGS],
            "clean": not findings, "truncated": len(findings) >= MAX_FINDINGS}


def write_report(path, report):
    if path is None:
        return
    path = Path(path)
    with path.open("x", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())


def scan_bundle(bundle, *, expected_head=None, scratch=None):
    """Never inspect worker Git config; import a self-contained object bundle."""
    with git_tempdir(prefix="v3-history-",scratch=scratch) as repo:
        heads = git(repo, "bundle", "list-heads", str(Path(bundle).absolute())).stdout.decode("ascii").splitlines()
        head = [line.split()[0] for line in heads if line.split()[1:] == ["HEAD"]]
        if len(head) != 1 or not OID.fullmatch(head[0]) or (expected_head and expected_head != head[0]):
            raise ValueError("bundle HEAD identity mismatch")
        git(repo, "init", "--bare", "--template=", "--object-format=" + ("sha256" if len(head[0]) == 64 else "sha1"))
        # Explicit refspec; no other refs or Git configuration imported.
        git(repo, "fetch", "--no-tags", str(Path(bundle).absolute()), "HEAD:refs/heads/result")
        git(repo, "fsck", "--strict", "--no-reflogs")
        return scan_history(repo, "refs/heads/result")
