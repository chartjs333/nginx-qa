"""Real loopback Git Smart HTTPS and SSH qualification, without staging secrets.

Creates temporary Git repositories, a private CA, server/host/user keys and a
loopback-only OpenSSH server. No production credentials, refs or configuration
are read or modified. Requires Linux, OpenSSL and OpenSSH server/client.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit

from nginx_qa.git_provider import canonical_remote_from_address
from nginx_qa.managed_git_safety import GitOperationFailed, git, git_env, git_tempdir
from nginx_qa.managed_v3_publication import remote_env, remote_git
from tools.smoke_managed_publication_external import run


def command(*args):
    subprocess.run(args, check=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL, timeout=30)


def reject(url, config, category, repo):
    identity = canonical_remote_from_address(url)
    try:
        with remote_env(identity, {"url": url, **config}) as (address, env):
            remote_git(repo, "ls-remote", "--heads", "--", address, env=env)
    except GitOperationFailed as exc:
        if exc.category == category:
            return
        raise RuntimeError(f"expected {category}, got {exc.category}") from None
    raise RuntimeError(f"expected {category}, operation succeeded")


def private_file(path, value):
    path.write_text(value, encoding="utf-8")
    path.chmod(0o600)
    return str(path)


def certificate(root):
    ca, cakey = root / "ca.pem", root / "ca.key"
    crt, key, csr = root / "server.pem", root / "server.key", root / "server.csr"
    command("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=NGINX QA local test CA", "-keyout", str(cakey), "-out", str(ca))
    command("openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
            "-keyout", str(key), "-out", str(csr))
    ext = root / "server.ext"
    ext.write_text("basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n"
                   "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\n")
    command("openssl", "x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(cakey),
            "-CAcreateserial", "-days", "1", "-extfile", str(ext), "-out", str(crt))
    return ca, crt, key


@contextmanager
def https_server(root):
    ca, crt, key = certificate(root)
    remote = root / "https.git"
    git(root, "init", "--bare", str(remote))
    git(remote, "config", "http.receivepack", "true")
    token, readonly = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    token_path = private_file(root / "write-token", token + "\n")
    readonly_path = private_file(root / "read-token", readonly + "\n")
    invalid_path = private_file(root / "invalid-token", secrets.token_urlsafe(24) + "\n")
    def authorization(value):
        return "Basic " + base64.b64encode(("x-access-token:" + value).encode()).decode()
    good, read = authorization(token), authorization(readonly)
    backend = Path(git(root, "--exec-path").stdout.decode().strip()) / "git-http-backend"
    # Request path observations prove redirects are not followed. No credentials
    # are retained or logged, even on negative requests.
    observed = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            self.handle_git()

        def do_POST(self):
            self.handle_git()

        def handle_git(self):
            parsed = urlsplit(self.path)
            observed.append(parsed.path)
            if parsed.path.startswith("/redirect.git/"):
                self.send_response(302)
                self.send_header("Location", self.path.replace("/redirect.git/", "/https.git/", 1))
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if not parsed.path.startswith("/https.git/"):
                self.send_error(404)
                return
            credential = self.headers.get("Authorization", "")
            if not (secrets.compare_digest(credential, good) or secrets.compare_digest(credential, read)):
                self.send_response(401)
                self.send_header("WWW-Authenticate", 'Basic realm="local Git"')
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            writable = parsed.path.endswith("/git-receive-pack") or parsed.query == "service=git-receive-pack"
            if writable and not secrets.compare_digest(credential, good):
                self.send_error(403)
                return
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 4 * 1024 * 1024 or self.headers.get("Transfer-Encoding"):
                self.send_error(413)
                return
            body = self.rfile.read(length)
            env = git_env()
            env.update(GIT_PROJECT_ROOT=str(root), GIT_HTTP_EXPORT_ALL="1", REQUEST_METHOD=self.command,
                       PATH_INFO=parsed.path, QUERY_STRING=parsed.query, REMOTE_USER="fixture",
                       REMOTE_ADDR="127.0.0.1", CONTENT_TYPE=self.headers.get("Content-Type", ""),
                       CONTENT_LENGTH=str(length), SERVER_PROTOCOL="HTTP/1.1")
            proc = subprocess.run([str(backend)], input=body, env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, timeout=30)
            header, sep, payload = proc.stdout.partition(b"\r\n\r\n")
            if not sep:
                self.send_error(500)
                return
            headers = [line.decode("ascii").split(":", 1) for line in header.split(b"\r\n")]
            status = next((int(v.strip().split()[0]) for k, v in headers if k.lower() == "status"), 200)
            self.send_response(status)
            for name, value in headers:
                if name.lower() not in ("status", "content-length"):
                    self.send_header(name, value.strip())
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    class LocalServer(ThreadingHTTPServer):
        def handle_error(self, request, client_address):
            # Failed TLS/hostname verification can abort the connection before
            # an HTTP request is sent. This is an expected negative handshake.
            if isinstance(sys.exc_info()[1], (BrokenPipeError, ConnectionResetError, ssl.SSLEOFError)):
                return
            super().handle_error(request, client_address)

    with LocalServer(("127.0.0.1", 0), Handler) as server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(str(crt), str(key))
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_port
            yield (f"https://localhost:{port}/https.git", {"token_file": token_path, "ca_file": str(ca)},
                   {"token_file": readonly_path, "ca_file": str(ca)}, invalid_path, observed, remote)
        finally:
            server.shutdown()
            thread.join(timeout=10)


def keypair(path):
    command("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path))
    return path


def key_fields(path):
    return " ".join(path.with_suffix(".pub").read_text().split()[:2])


@contextmanager
def ssh_server(root):
    import pwd
    user = pwd.getpwuid(os.getuid()).pw_name
    sshd = shutil.which("sshd") or "/usr/sbin/sshd"
    host, other = (keypair(root / name) for name in ("host", "other-host"))
    key, readonly, invalid = (keypair(root / name) for name in ("key", "readonly", "invalid"))
    remote = root / "ssh.git"
    git(root, "init", "--bare", str(remote))
    gate = root / "git-gate.py"
    gate.write_text('''import os, shlex, sys
repo, git, mode = sys.argv[1:]
try:
    service, path = shlex.split(os.environ.get("SSH_ORIGINAL_COMMAND", ""))
except ValueError:
    raise SystemExit("Permission denied")
if path != repo or service not in ("git-upload-pack", "git-receive-pack"):
    raise SystemExit("Permission denied")
if service == "git-receive-pack" and mode != "write":
    raise SystemExit("Permission denied: read-only key")
os.execv(git, [git, service.removeprefix("git-"), path])
''')
    def authorized(k, mode):
        forced = shlex.join([sys.executable, str(gate), str(remote), shutil.which("git"), mode])
        return f'restrict,command="{forced}" {key_fields(k)}\n'
    authorized_keys = private_file(root / "authorized_keys", authorized(key, "write") + authorized(readonly, "read"))
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    known = private_file(root / "known_hosts", f"[127.0.0.1]:{port} {key_fields(host)}\n")
    wrong = private_file(root / "wrong_hosts", f"[127.0.0.1]:{port} {key_fields(other)}\n")
    empty = private_file(root / "empty_hosts", "")
    config = root / "sshd_config"
    config.write_text("\n".join((f"Port {port}", "ListenAddress 127.0.0.1", f"HostKey {host}",
                                 f"PidFile {root / 'sshd.pid'}", f"AuthorizedKeysFile {authorized_keys}",
                                 "PasswordAuthentication no", "KbdInteractiveAuthentication no", "UsePAM no",
                                 "StrictModes yes", f"AllowUsers {user}", "PermitRootLogin no",
                                 "DisableForwarding yes", "PermitTTY no", "MaxAuthTries 2", "LogLevel ERROR")) + "\n")
    command(sshd, "-t", "-f", str(config))
    with (root / "ssh-server.log").open("wb") as log:
        server = subprocess.Popen([sshd, "-D", "-e", "-f", str(config)], stdin=subprocess.DEVNULL,
                                  stdout=log, stderr=log)
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("loopback sshd exited before accepting connections")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise RuntimeError("loopback sshd did not become ready")
            yield (f"ssh://{user}@127.0.0.1:{port}{remote}", {"ssh_key": str(key), "known_hosts": known},
                   {"ssh_key": str(readonly), "known_hosts": known}, str(invalid), wrong, empty, remote)
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)


def main():
    if not sys.platform.startswith("linux") or os.getuid() == 0:
        raise SystemExit("Run the loopback smoke as an unprivileged Linux user with sshd and openssl")
    # OpenSSH StrictModes rejects authorized_keys beneath a writable /tmp
    # ancestor. Put the disposable server fixtures under the invoking user's
    # private home instead; retain StrictModes and real trust checks.
    home = Path.home().resolve(strict=True)
    if home.stat().st_uid != os.getuid() or home.stat().st_mode & 0o022:
        raise SystemExit("Loopback SSH qualification requires a privately owned home")
    with git_tempdir(prefix="v3-publication-transports-", scratch=home) as root:
        probe = root / "probe"
        git(root, "init", "--bare", str(probe))
        tls = root / "tls"
        tls.mkdir(mode=0o700)
        with https_server(tls) as (url, valid, read, invalid, observed, remote):
            result = run(url, valid, read)
            reject(url, {**valid, "token_file": invalid}, "GIT_AUTH_OR_ACCESS_DENIED", probe)
            reject(url, {"token_file": valid["token_file"]}, "GIT_TRANSPORT_TRUST_FAILED", probe)
            reject(url.replace("localhost", "127.0.0.1"), valid, "GIT_TRANSPORT_TRUST_FAILED", probe)
            redirects = sum(p.startswith("/https.git/") for p in observed)
            reject(url.replace("/https.git", "/redirect.git"), valid, "GIT_OPERATION_FAILED", probe)
            if sum(p.startswith("/https.git/") for p in observed) != redirects:
                raise RuntimeError("HTTPS redirect unexpectedly followed")
            if git(remote, "for-each-ref").stdout:
                raise RuntimeError("HTTPS disposable Git refs were not removed")
            print(json.dumps({**result, "invalid_token": True, "certificate_trust": True,
                              "hostname_verification": True, "redirect_blocked": True, "cleanup": True}), flush=True)
        ssh = root / "ssh"
        ssh.mkdir(mode=0o700)
        with ssh_server(ssh) as (url, valid, read, invalid, wrong, empty, remote):
            result = run(url, valid, read)
            reject(url, {**valid, "ssh_key": invalid}, "GIT_AUTH_OR_ACCESS_DENIED", probe)
            reject(url, {**valid, "known_hosts": wrong}, "GIT_TRANSPORT_TRUST_FAILED", probe)
            reject(url, {**valid, "known_hosts": empty}, "GIT_TRANSPORT_TRUST_FAILED", probe)
            if git(remote, "for-each-ref").stdout:
                raise RuntimeError("SSH disposable Git refs were not removed")
            print(json.dumps({**result, "invalid_key": True, "changed_host_key": True,
                              "unknown_host_key": True, "cleanup": True}), flush=True)


if __name__ == "__main__":
    try:
        main()
    except GitOperationFailed as exc:
        # Value-free diagnosis (never subprocess stderr or credentials).
        raise SystemExit("Local publication smoke failed: "+exc.category) from None
