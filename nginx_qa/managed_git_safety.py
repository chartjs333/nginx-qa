"""Fail-closed local Git history scanning. Reports never contain object contents."""
from __future__ import annotations

import json
import hashlib
import math
from collections import Counter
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
    "gitlab-token": rb"\bgl(?:pat|rt|ptt|cbt)-[A-Za-z0-9_-]{16,}\b",
    "openai-token": rb"\bsk-(?:proj-|svcacct-)?[A-Za-z0-9_-]{24,}\b",
    "managed-sequence-token": rb"(?<![A-Za-z0-9_-])(?:seq|v3cap)\.[A-Za-z0-9_-]{43}(?![A-Za-z0-9_-])",
    "google-api-key": rb"\bAIza[0-9A-Za-z_-]{35}\b",
    "stripe-secret": rb"\b(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}\b",
    "npm-token": rb"\bnpm_[A-Za-z0-9]{32,}\b",
    "putty-key": rb"(?m)^PuTTY-User-Key-File-[23]:[ \t]+ssh-",
    "bearer-token": rb"(?i)\bbearer[ \t]+[A-Za-z0-9._~+/=-]{24,}",
    "connection-url": rb"(?i)\b(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis(?:s)?|amqp(?:s)?|mssql|ftp)://[^\s/@:]{1,128}:[^\s/@]{1,512}@",
    "connection-password": rb"(?i)(?:^|;)\s*(?:password|pwd|accountkey|sharedaccesssignature)\s*=\s*[^;\s\"']{8,}",
    "jwt": rb"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b",
    "credential-url": rb"\bhttps?://[^\s/@:]{1,128}:[^\s/@]{4,256}@",
    "literal-credential": rb"""(?im)\b(?:password|passwd|api[_-]?key|access[_-]?token|client[_-]?secret|secret[_-]?key)\s*[:=]\s*["'][A-Za-z0-9_+/=.@!#$%^&*-]{12,}["']""",
}
PATTERNS = {name: re.compile(value) for name, value in RULES.items()}
MAX_OBJECT = 64 * 1024 * 1024
MAX_FINDINGS = 1000
OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")


# A bounded token candidate, not an arbitrary full-line or binary regex.
# Hex object IDs and digest literals are common in Git and handled separately
# from explicitly named credential assignments.
_ENTROPY = re.compile(rb"(?<![A-Za-z0-9_+/=-])[A-Za-z0-9_+/-]{24,256}={0,2}(?![A-Za-z0-9_+/=-])")
_HEX = re.compile(rb"[0-9a-fA-F]+\Z")
_ASSIGNMENT = re.compile(rb"""(?im)(?:^|[\s{,;])(?:export[ \t]+)?["']?[A-Z0-9_-]*(?:PASSWORD|PASSWD|TOKEN|SECRET|API[_-]?KEY|PRIVATE[_-]?KEY|ACCESS[_-]?KEY|DATABASE[_-]?URL|CONNECTION[_-]?STRING)["']?[ \t]*[:=][ \t]*(?:"([^"\r\n]{1,512})"|'([^'\r\n]{1,512})'|([^\s#,;}{]{1,512}))""")
_PLACEHOLDER = re.compile(rb"(?i)(?:\$\{[^}]+\}|\$[a-z_][a-z0-9_]*|<[^>]+>|(?:change[_-]?me|replace[_-]?me|placeholder|example|dummy|your[_-]?(?:token|password|secret|key)|none|null|true|false)(?:[-_][a-z0-9_-]*)?)\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")


def valid_local_bare_config(content):
    """Allow only inert core settings emitted by Git init across platforms."""
    lines=[line.strip(" \t") for line in content.replace("\r\n","\n").split("\n")]
    lines=[line for line in lines if line]
    if not lines or lines[0].lower()!="[core]":
        return False
    required={"repositoryformatversion":{"0"},"filemode":{"true","false"},"bare":{"true"}}
    optional={key:{"true","false"} for key in ("ignorecase","symlinks","longpaths","logallrefupdates")}
    allowed={**required,**optional}
    seen=set()
    for line in lines[1:]:
        match=re.fullmatch(r"([A-Za-z]+)[ \t]*=[ \t]*([A-Za-z0-9]+)",line)
        if not match:
            return False
        key,value=(part.lower() for part in match.groups())
        if key in seen or key not in allowed or value not in allowed[key]:
            return False
        seen.add(key)
    return required.keys()<=seen


class SecretPolicy:
    """Trusted local policy; exact match hashes are the only suppressions.

    The operator supplies a JSON file, not repository-controlled configuration.
    Custom patterns add detections, never replace built-ins. No skipping whole
    paths, entire commits, size limits, or Git failures.
    """
    def __init__(self, document=None):
        document = {} if document is None else document
        if not isinstance(document, dict) or set(document) - {"rules", "allowlist"}:
            raise ValueError("invalid secret scan policy")
        rules, allowlist = document.get("rules", {}), document.get("allowlist", [])
        if not isinstance(rules, dict) or len(rules) > 32 or not isinstance(allowlist, list) or len(allowlist) > 1000:
            raise ValueError("invalid secret scan policy limits")
        self.patterns = dict(PATTERNS)
        for name, pattern in rules.items():
            if not isinstance(name, str) or not re.fullmatch(r"custom-[a-z0-9-]{1,48}", name) or not isinstance(pattern, str) or not 1 <= len(pattern) <= 1024:
                raise ValueError("invalid custom secret rule")
            try:
                compiled = re.compile(pattern.encode("utf-8"))
            except (re.error, UnicodeError):
                raise ValueError("invalid custom secret rule pattern") from None
            if compiled.search(b""):
                raise ValueError("empty custom secret rule")
            self.patterns[name] = compiled
        self.allowed = set()
        for entry in allowlist:
            if (not isinstance(entry, dict) or set(entry) != {"rule", "match_sha256", "reason"}
                    or entry["rule"] not in {*self.patterns, "env-credential", "high-entropy"}
                    or not isinstance(entry["match_sha256"], str) or not _SHA256.fullmatch(entry["match_sha256"])
                    or not isinstance(entry["reason"], str) or not entry["reason"].strip()
                    or len(entry["reason"]) > 256):
                raise ValueError("invalid secret allowlist entry")
            self.allowed.add((entry["rule"], entry["match_sha256"]))
        self.digest = hashlib.sha256(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    @classmethod
    def configured(cls):
        path = os.environ.get("NGINX_QA_MANAGED_SECRET_POLICY")
        if not path:
            return cls()
        with Path(path).open("rb") as f:
            raw = f.read(128 * 1024 + 1)
        if len(raw) > 128 * 1024:
            raise ValueError("secret scan policy too large")
        return cls(json.loads(raw))

    def permits(self, rule, match):
        return (rule, hashlib.sha256(match).hexdigest()) in self.allowed


def _entropy(value):
    counts = Counter(value)
    return -sum((n / len(value)) * math.log2(n / len(value)) for n in counts.values())


def detect(raw, meta, policy):
    """Yield rule IDs only, not matched bytes or hashes of secrets."""
    for name, pattern in policy.patterns.items():
        if any(not policy.permits(name, m.group()) for m in pattern.finditer(raw)):
            yield name
    if meta not in ("blob", "commit", "tag"):
        return
    for match in _ASSIGNMENT.finditer(raw):
        value = next(x for x in match.groups() if x is not None)
        if (len(value) >= 8 and not _PLACEHOLDER.fullmatch(value)
                and not value.startswith((b"process.env.", b"os.environ", b"getenv(", b"secrets.", b"$("))
                and not policy.permits("env-credential", value)):
            yield "env-credential"
            break
    # Entropy over binary objects produces meaningless false positives; built-in
    # signatures and named credentials still scan them above.
    if b"\0" in raw:
        return
    for match in _ENTROPY.finditer(raw):
        value = match.group().rstrip(b"=")
        if _HEX.fullmatch(value) and len(value) in (24, 32, 40, 64, 128):
            continue
        if (len(value) >= 28 and any(48 <= ch <= 57 for ch in value)
                and any(65 <= ch <= 90 for ch in value) and any(97 <= ch <= 122 for ch in value)
                and _entropy(value) >= 4.3 and not policy.permits("high-entropy", match.group())):
            yield "high-entropy"
            break


class HistoryBlocked(ValueError):
    def __init__(self, report):
        self.report = report
        super().__init__("Git history scan blocked operation; inspect redacted scan report")


def git_env():
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "WINDIR", "TEMP", "TMP") if k in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0",
               GIT_NO_REPLACE_OBJECTS="1", GIT_CONFIG_COUNT="0", GIT_ALLOW_PROTOCOL="file")
    return env


class GitOperationFailed(ValueError):
    """Value-free category; do not expose subprocess stderr/argv."""
    def __init__(self, operation, stderr):
        super().__init__("Git operation failed: " + operation)
        message = stderr.lower()
        if any(x in message for x in (b"certificate verification failed", b"ssl certificate problem",
                                     b"certificate verify failed", b"certificate subject name",
                                     b"certificate subject name does not match", b"certificate does not match",
                                     b"host key verification failed", b"remote host identification has changed")):
            self.category = "GIT_TRANSPORT_TRUST_FAILED"
        elif any(x in message for x in (b"authentication failed", b"permission denied", b"access denied",
                                     b"not authorized", b"write access", b"returned error: 401",
                                     b"returned error: 403", b"could not read username",
                                     b"invalid username or token", b"repository not found")):
            self.category = "GIT_AUTH_OR_ACCESS_DENIED"
        elif any(x in message for x in (b"could not resolve", b"failed to connect", b"connection refused",
                                       b"connection timed out", b"connection reset", b"network is unreachable")):
            self.category = "GIT_NETWORK_FAILED"
        else:
            self.category = "GIT_OPERATION_FAILED"


def git(root, *args, env=None, allowed=(0,), timeout=600):
    proc = subprocess.run(["git", "-c", "core.hooksPath=" + os.devnull, "-c", "core.fsmonitor=false",
                           "-c", "pack.windowMemory=32m", "-c", "pack.threads=1",
                           "-c", "core.deltaBaseCacheLimit=16m", "-c", "gc.auto=0",
                           "-c", "maintenance.auto=false", "-c", "gc.autoDetach=false",
                           "-C", str(root), *args], env=env or git_env(), stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if proc.returncode not in allowed:
        # stderr may contain a credential or untrusted repository content.
        raise GitOperationFailed(args[0], proc.stderr)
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


def scan_history(repo, *revisions, policy=None):
    """Scan reachable raw objects (including removed files and commit messages).

    Use temporary files for object inventory, bounded per-object memory, and a
    fresh cat-file per batch. Oversized/unreadable objects block the operation.
    No raw matches, filenames, or Git stderr enter the report.
    """
    policy = policy if policy is not None else SecretPolicy.configured()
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
                                    for name in detect(raw, meta, policy))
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
    return {"version": 2, "policy_sha256": policy.digest, "objects_scanned": count, "findings": findings[:MAX_FINDINGS],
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


def scan_bundle(bundle, *, expected_head=None, scratch=None, policy=None):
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
        return scan_history(repo, "refs/heads/result", policy=policy)
