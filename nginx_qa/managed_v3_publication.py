"""Verified terminal Git results and a durable, non-destructive publication outbox."""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import shlex
import tempfile
import time

from .git_provider import canonical_remote_from_address
from .managed_git_safety import git, git_env, OID, scan_history, HistoryBlocked, git_tempdir, GitOperationFailed
from .managed_runtime_v3 import _require, canonical, digest, file_digest, MAX_BUNDLE


def init_tables(c):
    c.execute("""CREATE TABLE IF NOT EXISTS v3_results(
        project TEXT NOT NULL,sprint TEXT NOT NULL,assignment TEXT NOT NULL,
        artifact TEXT NOT NULL,head TEXT NOT NULL,generation TEXT,
        PRIMARY KEY(project,sprint,assignment), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_publications(
        id TEXT PRIMARY KEY,project TEXT NOT NULL,sprint TEXT NOT NULL,assignment TEXT NOT NULL,
        repository TEXT NOT NULL,branch TEXT NOT NULL,expected TEXT NOT NULL,head TEXT NOT NULL,
        artifact TEXT NOT NULL,status TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,
        next_at REAL NOT NULL DEFAULT 0,error TEXT,
        UNIQUE(project,sprint,assignment), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")
    c.execute("CREATE INDEX IF NOT EXISTS v3_publication_due ON v3_publications(status,next_at,id)")


@contextmanager
def bundle_repo(bundle, *, head=None, scratch=None):
    bundle = Path(bundle).absolute()
    _require(not bundle.is_symlink() and bundle.is_file() and 0 < bundle.stat().st_size <= MAX_BUNDLE,
             "invalid result bundle")
    with git_tempdir(prefix="v3-result-",scratch=scratch) as repo:
        heads = git(repo, "bundle", "list-heads", str(bundle)).stdout.decode("ascii").splitlines()
        found = [line.split()[0] for line in heads if line.split()[1:] == ["HEAD"]]
        _require(len(found) == 1 and OID.fullmatch(found[0]) and (head is None or head == found[0]),
                 "result bundle HEAD mismatch")
        head = found[0]
        git(repo, "init", "--bare", "--template=", "--object-format=" + ("sha256" if len(head)==64 else "sha1"))
        git(repo, "fetch", "--no-tags", str(bundle), "HEAD:refs/heads/result")
        git(repo, "fsck", "--strict", "--no-reflogs")
        yield repo, head


def install_bundle(store, bundle, *, source_commit=None, read_only=False):
    bundle = Path(bundle)
    _require(not bundle.is_symlink() and bundle.is_file() and 0 < bundle.stat().st_size <= MAX_BUNDLE, "invalid bundle")
    sha = file_digest(bundle)
    with bundle_repo(bundle,scratch=store.scratch) as (repo, head):
        if source_commit:
            git(repo, "merge-base", "--is-ancestor", source_commit, head)
            _require(not read_only or source_commit == head, "read-only assignment changed its commit")
        report = scan_history(repo, "refs/heads/result")
        if not report["clean"]:
            raise HistoryBlocked(report)
    # Import via the same verified, fsynced content-addressed artifact gate.
    with tempfile.TemporaryDirectory(prefix="v3-artifact-",dir=store.scratch) as name:
        import shutil
        temp = Path(name)
        shutil.copyfile(bundle, temp / (sha + ".bundle"))
        store._install_artifact(temp, sha)
    return sha, head


def capture_result(store, c, state, archive, assignment, *, bundle=None, result_root=None, publish_result=True):
    """Bind result to exact terminal native generation, or explicit operator
    bundle for an agent-only assignment. Never read a worker path from legacy.
    """
    project, sprint, aid = state["project_id"], state["sprint_id"], assignment["assignment_id"]
    existing = c.execute("SELECT artifact,head,generation FROM v3_results WHERE project=? AND sprint=? AND assignment=?",
                         (project,sprint,aid)).fetchone()
    if existing:
        if bundle is not None:
            _require(file_digest(Path(bundle)) == existing[0], "conflicting result bundle")
        return tuple(existing)
    workspace = next(w for w in state["workspaces"] if w["workspace_id"] == assignment["workspace_id"])
    attempt = c.execute("SELECT generation,phase,snapshot_json FROM attempts WHERE project=? AND sprint=? AND assignment=?",
                        (project,sprint,aid)).fetchone()
    if attempt:
        _require(attempt[1] == "completed", "native result requires completed execution")
        _require(bundle is None and result_root is not None, "native result must come from supervisor gate")
        snapshot=json.loads(attempt[2]) if attempt[2] else {}
        slot=snapshot.get("slot")
        _require(slot in ("slot-a","slot-b") and snapshot.get("generation")==attempt[0],
                 "terminal supervisor receipt has no valid slot identity")
        if store.cluster:
            from .managed_v3_cluster import result_bundle
            bundle=result_bundle(store,c,snapshot)
        else:
            bundle = Path(result_root) / slot / (attempt[0] + ".bundle")
    else:
        _require(bundle is not None, "agent-only assignment requires an explicit result bundle")
    artifact, head = install_bundle(store, bundle, source_commit=workspace["head"],
                                    read_only=workspace["legacy_branch"] is None)
    generation = attempt[0] if attempt else None
    c.execute("INSERT INTO v3_results VALUES(?,?,?,?,?,?)", (project,sprint,aid,artifact,head,generation))
    if workspace["legacy_branch"] and publish_result:
        lease = next(l for l in state["branch_leases"] if l["lease_id"] == assignment["branch_lease_id"])
        _require(lease["status"] == "active" and lease["mode"] == "write", "publication requires active write lease")
        repository = archive["repository"]["canonical_remote"]
        branch = workspace["legacy_branch"]
        _require(re.fullmatch(r"[A-Za-z0-9/_.-]{1,128}", branch), "invalid publication branch")
        c.execute("""INSERT INTO v3_publications
            (id,project,sprint,assignment,repository,branch,expected,head,artifact,status)
            VALUES(?,?,?,?,?,?,?,?,?,'pending')""",
            (digest([project,sprint,aid]),project,sprint,aid,repository,branch,
             assignment["initial_head_commit"],head,artifact))
    return artifact, head, generation


@contextmanager
def remote_env(repository, config, *, allow_local=False):
    """Only operator configuration determines transport and credentials."""
    _require(isinstance(config, dict) and set(config) <= {"url","allow_create","token_file","ssh_key","known_hosts","ca_file"},
             "invalid publication target configuration")
    url = config.get("url")
    _require(isinstance(url, str) and bool(url) and url == url.strip(), "missing or invalid publication target URL")
    _require("allow_create" not in config or type(config["allow_create"]) is bool, "invalid publication creation policy")
    for field in ("token_file", "ssh_key", "known_hosts", "ca_file"):
        _require(field not in config or isinstance(config[field], str) and bool(config[field]),
                 "invalid publication credential path")
    local = allow_local and Path(url).is_absolute()
    _require(local or (canonical_remote_from_address(url) == repository and
                        (url.startswith("https://") or url.startswith("ssh://"))), "remote identity mismatch")
    if not local:
        _require((url.startswith("https://") and "token_file" in config and
                  not ({"ssh_key", "known_hosts"} & set(config))) or
                 (url.startswith("ssh://") and {"ssh_key", "known_hosts"} <= set(config) and
                  not ({"token_file", "ca_file"} & set(config))),
                 "explicit transport credentials required")
    env = git_env()
    env["GIT_ALLOW_PROTOCOL"] = "file" if local else url.split(":", 1)[0]
    with tempfile.TemporaryDirectory(prefix="v3-auth-") as name:
        if "token_file" in config:
            _require(url.startswith("https://") and "ssh_key" not in config, "invalid token transport")
            token = Path(config["token_file"]).absolute()
            _require(token.is_file() and not token.is_symlink(), "missing token file")
            script = Path(name) / "askpass"
            script.write_text('#!/bin/sh\ncase "$1" in *Username*) printf "%s\\n" x-access-token;; *) cat "$V3_TOKEN_FILE";; esac\n')
            script.chmod(0o700)
            env.update(GIT_ASKPASS=str(script), V3_TOKEN_FILE=str(token))
        if "ca_file" in config:
            _require(not local and url.startswith("https://"), "CA file requires HTTPS transport")
            ca = Path(config["ca_file"]).absolute()
            _require(ca.is_file() and not ca.is_symlink(), "missing trusted CA file")
            env["GIT_SSL_CAINFO"] = str(ca)
        if url.startswith("ssh://"):
            key, hosts = (Path(config[k]).absolute() for k in ("ssh_key","known_hosts"))
            _require(key.is_file() and hosts.is_file() and not key.is_symlink() and not hosts.is_symlink(),
                     "SSH key and known_hosts are required")
            env["GIT_SSH_COMMAND"] = shlex.join(["ssh","-F",os.devnull,"-o","BatchMode=yes",
                "-o","IdentitiesOnly=yes","-o","IdentityAgent=none","-o","PreferredAuthentications=publickey",
                "-o","StrictHostKeyChecking=yes","-o","UserKnownHostsFile="+str(hosts),
                "-o","GlobalKnownHostsFile="+os.devnull,"-o","UpdateHostKeys=no",
                "-o","ForwardAgent=no","-o","ClearAllForwardings=yes","-o","ConnectTimeout=15",
                "-i",str(key)])
        yield url, env


class PublicationConflict(ValueError):
    pass


def remote_git(repo, *args, env):
    """Apply identical transport trust and redirect policy to every remote request."""
    return git(repo, "-c", "credential.helper=", "-c", "http.followRedirects=false",
               "-c", "http.sslVerify=true", *args, env=env, timeout=90)


def publish(row, bundle, config, *, allow_local=False, scratch=None):
    _require(file_digest(bundle) == row["artifact"], "publication artifact corrupt")
    with bundle_repo(bundle, head=row["head"],scratch=scratch) as (repo, head):
        git(repo, "merge-base", "--is-ancestor", row["expected"], head)
        report = scan_history(repo, "refs/heads/result")
        if not report["clean"]:
            raise HistoryBlocked(report)
        ref = "refs/heads/" + row["branch"]
        git(repo, "check-ref-format", ref)
        with remote_env(row["repository"], config, allow_local=allow_local) as (url, env):
            def remote(*args):
                return remote_git(repo, *args, env=env).stdout.decode("ascii").strip()
            observed = remote("ls-remote", "--heads", "--", url, ref)
            fields = observed.split()
            _require(not fields or (len(fields)==2 and OID.fullmatch(fields[0]) and fields[1]==ref),
                     "invalid remote branch reply")
            current = fields[0] if fields else ""
            if current == head:
                return
            if current != row["expected"] and (current or config.get("allow_create") is not True):
                raise PublicationConflict("remote branch head differs from expected lease")
            # Compare-and-swap remote head, while separately proving the
            # proposed change is a fast-forward. Never overwrite divergent work.
            remote("push", "--porcelain", "--force-with-lease="+ref+":"+current, "--", url,
                   "refs/heads/result:"+ref)


def publish_once(store, configs, *, limit=8, allow_local=False):
    _require(type(limit) is int and 1 <= limit <= 64, "invalid publication batch")
    with store.lock("publication"):
        with store.connect() as c:
            rows = c.execute("""SELECT * FROM v3_publications WHERE status IN ('pending','retry') AND next_at<=?
                AND repository IN (SELECT value FROM json_each(?))
                AND NOT EXISTS(SELECT 1 FROM v3_publications earlier
                    WHERE earlier.rowid<v3_publications.rowid AND earlier.repository=v3_publications.repository
                    AND earlier.branch=v3_publications.branch AND earlier.status!='published')
                ORDER BY next_at,id LIMIT ?""", (time.time(),canonical(list(configs)),limit)).fetchall()
        for row in rows:
            if row["repository"] not in configs:
                continue  # No credentials/remote guessed; await explicit target.
            status, error = "published", None
            try:
                publish(row, store.artifacts / (row["artifact"]+".bundle"),
                        configs[row["repository"]], allow_local=allow_local,scratch=store.scratch)
            except PublicationConflict:
                status,error = "conflict","REMOTE_HEAD_MISMATCH"
            except HistoryBlocked:
                status,error = "blocked","SECRET_SCAN_BLOCKED"
            except GitOperationFailed as exc:
                status,error = ("blocked" if exc.category in ("GIT_AUTH_OR_ACCESS_DENIED", "GIT_TRANSPORT_TRUST_FAILED") else "retry"),exc.category
            except (ValueError,OSError,TimeoutError):
                status,error = "retry","GIT_OPERATION_FAILED"
            except Exception as exc:
                import subprocess
                if not isinstance(exc, subprocess.TimeoutExpired):
                    raise
                status,error = "retry","GIT_TIMEOUT"
            with store.connect() as c:
                c.execute("""UPDATE v3_publications SET status=?,error=?,attempts=attempts+1,next_at=?
                            WHERE id=? AND status IN ('pending','retry')""",
                          (status,error,time.time()+min(3600,2**min(row["attempts"]+1,12)),row["id"]))
        return len(rows)


def retry_publication(store, publication_id):
    with store.lock("publication"), store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        row=c.execute("SELECT status FROM v3_publications WHERE id=?",(publication_id,)).fetchone()
        _require(row and row[0] in ("conflict","retry","blocked"),"publication is not retryable")
        c.execute("UPDATE v3_publications SET status='retry',next_at=0,error=NULL WHERE id=?",(publication_id,))
