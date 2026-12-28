"""Opt-in real HTTPS/SSH publication to a dedicated staging repository.

Creates two unique disposable branches, never updates the default branch.
Exact CAS cleanup removes only the commits created by this invocation.
Credentials are passed as file paths, never printed.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess

from nginx_qa.git_provider import canonical_remote_from_address
from nginx_qa.managed_git_safety import git, git_env, git_tempdir, GitOperationFailed
from nginx_qa.managed_runtime_v3 import file_digest
from nginx_qa.managed_v3_publication import publish, remote_env, remote_git, PublicationConflict


def run(url, config, denied_config=None, *, peer=None):
    repository = canonical_remote_from_address(url)
    if not repository:
        raise ValueError("invalid staging repository URL")
    branch = "nginxqa-smoke/" + secrets.token_hex(12)
    ref = "refs/heads/" + branch
    config = {"url": url, "allow_create": True, **config}
    if peer is not None and canonical_remote_from_address(peer.get("url")) != repository:
        raise ValueError("peer transport must identify the same staging repository")
    with git_tempdir(prefix="v3-external-smoke-") as repo:
        git(repo, "init", "--initial-branch=fixture", "--template=")
        env = dict(git_env(), GIT_AUTHOR_NAME="QA smoke", GIT_AUTHOR_EMAIL="qa@example.invalid",
                   GIT_COMMITTER_NAME="QA smoke", GIT_COMMITTER_EMAIL="qa@example.invalid")
        def commit(content):
            (repo / "fixture.txt").write_text(content, encoding="utf-8")
            git(repo, "add", "fixture.txt")
            git(repo, "commit", "-m", "QA publication fixture", env=env)
            return git(repo, "rev-parse", "HEAD").stdout.decode().strip()
        first = commit("publication smoke fixture\n")
        second = commit("publication smoke second revision\n")
        bundle = repo / "result.bundle"
        git(repo, "bundle", "create", str(bundle), "HEAD")
        row = {"repository":repository, "branch":branch, "expected":first,
               "head":second, "artifact":file_digest(bundle)}
        # A bound but non-listening loopback socket gives a genuine TCP
        # connection refusal without sending any staging credential anywhere.
        with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as closed:
            closed.bind(("127.0.0.1",0))
            port=closed.getsockname()[1]
            unavailable=f"https://127.0.0.1:{port}/fixture.git"
            fake=repo/"negative-token"
            fake.write_text("synthetic-not-a-credential")
            try:
                publish({**row,"repository":canonical_remote_from_address(unavailable)},bundle,
                        {"url":unavailable,"token_file":str(fake),"allow_create":True})
            except GitOperationFailed as exc:
                if exc.category!="GIT_NETWORK_FAILED":
                    raise RuntimeError("connection refusal was not classified as network failure") from None
            else:
                raise RuntimeError("connection refusal unexpectedly succeeded")
            finally:
                fake.unlink(missing_ok=True)
        def remote(*args, conf=config):
            with remote_env(repository, conf) as (address, auth):
                return remote_git(repo, *args, "--", address, ref, env=auth).stdout.decode().strip()
        def observed(expected):
            if remote("ls-remote", "--heads") != expected:
                raise RuntimeError("remote commit mismatch")
            if peer is not None and remote("ls-remote","--heads",conf=peer) != expected:
                raise RuntimeError("cross-transport repository mismatch")
        # Do not attempt cleanup unless the initial absence of this unique
        # branch has been established. In particular, a failed authentication
        # or pre-existing ref must not be reinterpreted as our own creation.
        absent=False
        try:
            observed("")
            absent=True
            # An invalid/read-only credential must never succeed in publishing.
            if denied_config is not None:
                denied = {"url":url, "allow_create":True, **denied_config}
                try:
                    publish(row,bundle,denied)
                except GitOperationFailed as exc:
                    if exc.category != "GIT_AUTH_OR_ACCESS_DENIED":
                        raise RuntimeError("negative credential failure was not classified as access denial") from None
                else:
                    raise RuntimeError("negative credential unexpectedly could publish")
            publish(row,bundle,config)
            publish(row,bundle,config)   # accepted push / lost ACK retry
            observed(second + "\t" + ref)
            third = commit("publication smoke third revision\n")
            bundle.unlink()
            git(repo,"bundle","create",str(bundle),"HEAD")
            stale = {**row,"head":third,"artifact":file_digest(bundle)}
            try:
                publish(stale,bundle,config)
            except PublicationConflict:
                pass
            else:
                raise RuntimeError("stale lease was not rejected")
            advanced = {**stale,"expected":second}
            publish(advanced,bundle,config)
            observed(third + "\t" + ref)
            return {"transport":url.split(":",1)[0], "push":True, "retry":True,
                    "conflict":True, "fast_forward":True, "network_failure":True,"access_denial":denied_config is not None}
        finally:
            existing_ref = remote("ls-remote","--heads") if absent else ""
            # Never delete another writer's branch, even if our attempt failed.
            if existing_ref:
                current = existing_ref.split()[0]
                if current not in {first,second,locals().get("third")}:
                    raise RuntimeError("smoke branch changed externally; manual cleanup required")
                with remote_env(repository, config) as (address, auth):
                    remote_git(repo, "push", "--force-with-lease="+ref+":"+current,
                               "--", address, ":"+ref, env=auth)
                observed("")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-staging", action="store_true", required=True)
    parser.add_argument("--https-url", required=True)
    parser.add_argument("--ssh-url", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--ca-file", help="optional independently trusted HTTPS CA bundle")
    parser.add_argument("--ssh-key", required=True)
    parser.add_argument("--known-hosts", required=True)
    parser.add_argument("--denied-token-file", required=True)
    parser.add_argument("--denied-ssh-key", required=True)
    args=parser.parse_args()
    if (not args.https_url.startswith("https://") or not args.ssh_url.startswith("ssh://")
            or not canonical_remote_from_address(args.https_url)
            or canonical_remote_from_address(args.https_url) != canonical_remote_from_address(args.ssh_url)):
        parser.error("HTTPS and SSH must target the same staging repository")
    try:
        tls = {"ca_file": args.ca_file} if args.ca_file else {}
        print(json.dumps(run(args.https_url,{"token_file":args.token_file, **tls},
                             {"token_file":args.denied_token_file, **tls})))
        print(json.dumps(run(args.ssh_url,{"ssh_key":args.ssh_key,"known_hosts":args.known_hosts},
                             {"ssh_key":args.denied_ssh_key,"known_hosts":args.known_hosts})))
    except (ValueError,OSError,RuntimeError,subprocess.TimeoutExpired):
        # Don't render remote URLs, stderr, credential paths, or secret contents.
        raise SystemExit("External publication smoke failed; inspect staging branch permissions and credential configuration") from None


if __name__ == "__main__":
    main()
