"""Private disposable same-repository HTTPS/OpenSSH staging qualification.

Provisioning requires openssl and ssh-keygen. Server and publisher run in
distinct containers on an internal Docker network. No host port, external
credential, persistent volume or real project repository is used.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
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
import tempfile
import time
from urllib.parse import urlsplit

HOST = "git-staging"
REPO = "/staging.git"


def command(*args, **kwargs):
    return subprocess.run(args, check=True, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=40, **kwargs)


def put(path, data):
    path.write_text(data, encoding="utf-8")
    path.chmod(0o600)


def key_fields(path):
    return " ".join(path.read_text(encoding="utf-8").split()[:2])


def keypair(path):
    command("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path))


def auth_digest(token):
    value = "Basic " + base64.b64encode(("x-access-token:" + token).encode()).decode()
    return hashlib.sha256(value.encode()).hexdigest()


def provision(root):
    """Generate client private material separately from server credentials."""
    root.mkdir(mode=0o700, exist_ok=True)
    client, server = root/"client", root/"server"
    client.mkdir(mode=0o700)
    server.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="staging-ca-") as tmp:
        temporary = Path(tmp)
        ca_key = temporary/"ca.key"
        ca, cert, key = client/"ca.pem", server/"tls.pem", server/"tls.key"
        command("openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
                "-subj","/CN=Disposable Git staging CA","-keyout",str(ca_key),"-out",str(ca))
        csr, ext = temporary/"server.csr", temporary/"server.ext"
        command("openssl","req","-newkey","rsa:2048","-nodes","-subj","/CN="+HOST,
                "-keyout",str(key),"-out",str(csr))
        ext.write_text("basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n"
                       "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:"+HOST+"\n")
        command("openssl","x509","-req","-in",str(csr),"-CA",str(ca),"-CAkey",str(ca_key),
                "-CAcreateserial","-days","1","-extfile",str(ext),"-out",str(cert))
    for role in ("write","read","invalid"):
        token=secrets.token_urlsafe(32)
        put(client/(role+"-token"),token+"\n")
        if role!="invalid":
            put(server/(role+"-hash"),auth_digest(token))
        keypair(client/(role+"-key"))
        if role!="invalid":
            shutil.copyfile(client/(role+"-key.pub"),server/(role+".pub"))
    keypair(server/"host-key")
    keypair(server/"wrong-key")
    put(client/"known_hosts", HOST+" "+key_fields(server/"host-key.pub")+"\n")
    put(client/"wrong_hosts", HOST+" "+key_fields(server/"wrong-key.pub")+"\n")
    put(client/"empty_hosts","")
    (server/"wrong-key").unlink()
    (server/"wrong-key.pub").unlink()
    # Only the public CA and verified known_hosts reach the client.
    # Neither server-side token hashes nor the host private key leave the server.


def serve(seed):
    from nginx_qa.managed_git_safety import git_env
    import pwd
    account=pwd.getpwnam("gitqa")
    authority={"user":account.pw_uid,"group":account.pw_gid,"extra_groups":[]}
    root=Path("/run/git-staging")
    root.mkdir(mode=0o700)
    for name in ("tls.pem","tls.key","host-key","write-hash","read-hash"):
        shutil.copyfile(seed/name,root/name)
        (root/name).chmod(0o600)
    env=git_env()
    env.update(GIT_AUTHOR_NAME="Staging fixture",GIT_AUTHOR_EMAIL="fixture@example.invalid",
               GIT_COMMITTER_NAME="Staging fixture",GIT_COMMITTER_EMAIL="fixture@example.invalid")
    repo=Path(REPO)
    repo.mkdir(mode=0o700)
    os.chown(repo,account.pw_uid,account.pw_gid)
    def git(*args):
        return command("git","-C",REPO,*args,env=env,**authority).stdout.decode().strip()
    git("init","--bare","--initial-branch=main")
    git("config","http.receivepack","true")
    # Freeze a default branch, then prove that neither client transport changes it.
    tree=subprocess.run(["git","-C",REPO,"mktree"],input=b"",check=True,
                        stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env,timeout=20,**authority).stdout.decode().strip()
    head=git("commit-tree",tree,"-m","Immutable staging main")
    git("update-ref","refs/heads/main",head)
    print("Staging Git main seeded",flush=True)
    # Force a single repository and restrict read-only keys to upload-pack.
    gate=root/"gate.py"
    gate.write_text("""import os, shlex, sys
try:
    service, path = shlex.split(os.environ.get("SSH_ORIGINAL_COMMAND", ""))
except ValueError:
    raise SystemExit("Permission denied")
if path != "/staging.git" or service not in ("git-upload-pack", "git-receive-pack"):
    raise SystemExit("Permission denied")
if service == "git-receive-pack" and sys.argv[1] != "write":
    raise SystemExit("Permission denied: read-only key")
os.execv("/usr/bin/git", ["/usr/bin/git",service.removeprefix("git-"),path])
""")
    # Only the forced command code is made accessible to the unprivileged user.
    public_gate=Path("/usr/local/bin/staging-git-gate.py")
    shutil.copyfile(gate,public_gate)
    public_gate.chmod(0o755)
    ssh=Path(account.pw_dir)/".ssh"
    ssh.mkdir(mode=0o700)
    os.chown(ssh,account.pw_uid,account.pw_gid)
    authorized=ssh/"authorized_keys"
    put(authorized,"".join(f'restrict,command="{sys.executable} {public_gate} {role}" {key_fields(seed/(role+".pub"))}\n'
                           for role in ("write","read")))
    os.chown(authorized,account.pw_uid,account.pw_gid)
    config=root/"sshd_config"
    config.write_text("\n".join(("Port 22","ListenAddress 0.0.0.0",f"HostKey {root/'host-key'}",
                      "AuthorizedKeysFile .ssh/authorized_keys","PubkeyAuthentication yes",
                      "AuthenticationMethods publickey","PasswordAuthentication no",
                      "KbdInteractiveAuthentication no","UsePAM no","PermitEmptyPasswords no",
                      "StrictModes yes","AllowUsers gitqa","PermitRootLogin no",
                      "DisableForwarding yes","PermitTTY no","MaxAuthTries 2","LogLevel ERROR"))+"\n")
    Path("/run/sshd").mkdir(exist_ok=True)
    command("/usr/sbin/sshd","-t","-f",str(config))
    print("Staging SSH configuration validated",flush=True)
    sshd=subprocess.Popen(["/usr/sbin/sshd","-D","-e","-f",str(config)],
                          stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    hashes={role:(root/(role+"-hash")).read_text().strip() for role in ("write","read")}
    backend=Path(command("git","--exec-path").stdout.decode().strip())/"git-http-backend"

    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*_):
            pass
        def do_GET(self):
            self.handle_git()
        def do_POST(self):
            self.handle_git()
        def handle_git(self):
            parsed=urlsplit(self.path)
            if parsed.path not in (REPO+"/info/refs",REPO+"/git-upload-pack",REPO+"/git-receive-pack"):
                self.send_error(404)
                return
            supplied=hashlib.sha256(self.headers.get("Authorization","").encode()).hexdigest()
            writable=parsed.path.endswith("/git-receive-pack") or parsed.query=="service=git-receive-pack"
            good=hmac.compare_digest(supplied,hashes["write"])
            readable=hmac.compare_digest(supplied,hashes["read"])
            if not good and not readable:
                self.send_response(401)
                self.send_header("WWW-Authenticate",'Basic realm="isolated staging"')
                self.send_header("Content-Length","0")
                self.end_headers()
                return
            if writable and not good:
                self.send_error(403)
                return
            try:
                length=int(self.headers.get("Content-Length","0"))
            except ValueError:
                self.send_error(400)
                return
            if not 0<=length<=4*1024*1024 or self.headers.get("Transfer-Encoding"):
                self.send_error(413)
                return
            child_env=git_env()
            child_env.update(GIT_PROJECT_ROOT="/",GIT_HTTP_EXPORT_ALL="1",REQUEST_METHOD=self.command,
                       PATH_INFO=parsed.path,QUERY_STRING=parsed.query,REMOTE_USER="gitqa",
                       CONTENT_TYPE=self.headers.get("Content-Type",""),CONTENT_LENGTH=str(length),
                       SERVER_PROTOCOL="HTTP/1.1")
            proc=subprocess.run([str(backend)],input=self.rfile.read(length),env=child_env,
                                stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=30,**authority)
            header,sep,payload=proc.stdout.partition(b"\r\n\r\n")
            if not sep:
                self.send_error(500)
                return
            headers=[line.decode("ascii").split(":",1) for line in header.split(b"\r\n")]
            status=next((int(v.strip().split()[0]) for k,v in headers if k.lower()=="status"),200)
            self.send_response(status)
            for name,value in headers:
                if name.lower() not in ("status","content-length"):
                    self.send_header(name,value.strip())
            self.send_header("Content-Length",str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
    class Server(ThreadingHTTPServer):
        def handle_error(self,request,address):
            # No request details appear in logs. Aborted negative TLS checks are expected.
            if not isinstance(sys.exc_info()[1],(BrokenPipeError,ConnectionResetError,ssl.SSLEOFError)):
                print("Staging HTTP handler failed",file=sys.stderr)
    try:
        with Server(("0.0.0.0",443),Handler) as server:
            context=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.minimum_version=ssl.TLSVersion.TLSv1_2
            context.load_cert_chain(root/"tls.pem",root/"tls.key")
            server.socket=context.wrap_socket(server.socket,server_side=True)
            if sshd.poll() is not None:
                raise RuntimeError("SSH service failed")
            print("Staging HTTPS and OpenSSH listening",flush=True)
            server.serve_forever()
    finally:
        sshd.terminate()
        sshd.wait(timeout=5)


def client(root):
    from nginx_qa.git_provider import canonical_remote_from_address
    from nginx_qa.managed_git_safety import git, git_tempdir
    from nginx_qa.managed_v3_publication import remote_env, remote_git
    from tools.smoke_managed_publication_external import run
    from tools.smoke_managed_publication_local import reject
    https="https://"+HOST+REPO
    ssh="ssh://gitqa@"+HOST+REPO
    identity=canonical_remote_from_address(https)
    assert identity==canonical_remote_from_address(ssh)
    cfg={"token_file":str(root/"write-token"),"ca_file":str(root/"ca.pem")}
    denied={**cfg,"token_file":str(root/"read-token")}
    sshcfg={"ssh_key":str(root/"write-key"),"known_hosts":str(root/"known_hosts")}
    sshdenied={**sshcfg,"ssh_key":str(root/"read-key")}
    for _ in range(100):
        try:
            with socket.create_connection((HOST,443),timeout=0.5), socket.create_connection((HOST,22),timeout=0.5):
                break
        except OSError:
            time.sleep(.2)
    else:
        raise RuntimeError("staging services did not become ready")
    with git_tempdir(prefix="cross-container-") as scratch:
        git(scratch,"init","--bare")
        def refs(url,config):
            with remote_env(identity,{"url":url,**config}) as (address,env):
                return remote_git(scratch,"ls-remote","--heads","--",address,env=env).stdout.decode().strip()
        print("Verify shared starting ref through both transports",flush=True)
        before=refs(https,cfg)
        if not before.endswith("\trefs/heads/main") or "\n" in before or refs(ssh,sshcfg)!=before:
            raise RuntimeError("staging default branch mismatch")
        print("Qualify HTTPS publication and observe changes via SSH",flush=True)
        a=run(https,cfg,denied,peer={"url":ssh,**sshcfg})
        print("Qualify SSH publication and observe changes via HTTPS",flush=True)
        b=run(ssh,sshcfg,sshdenied,peer={"url":https,**cfg})
        print("Qualify invalid credentials, TLS trust and host-key validation",flush=True)
        reject(https,{**cfg,"token_file":str(root/"invalid-token")},"GIT_AUTH_OR_ACCESS_DENIED",scratch)
        reject(https,{"token_file":cfg["token_file"]},"GIT_TRANSPORT_TRUST_FAILED",scratch)
        reject(ssh,{**sshcfg,"ssh_key":str(root/"invalid-key")},"GIT_AUTH_OR_ACCESS_DENIED",scratch)
        for hosts in ("wrong_hosts","empty_hosts"):
            reject(ssh,{**sshcfg,"known_hosts":str(root/hosts)},"GIT_TRANSPORT_TRUST_FAILED",scratch)
        if refs(https,cfg)!=before or refs(ssh,sshcfg)!=before:
            raise RuntimeError("staging refs were not safely cleaned up")
        print(json.dumps({"https":a,"ssh":b,"same_repository_cross_protocol":True,
                          "main_unchanged":True,"cleanup":True,"invalid_credentials":True,
                          "tls_and_ssh_trust":True}),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("provision","serve","client"))
    parser.add_argument("directory",type=Path)
    args=parser.parse_args()
    try:
        {"provision":provision,"serve":serve,"client":client}[args.mode](args.directory)
    except (OSError,ValueError,RuntimeError,subprocess.SubprocessError):
        raise SystemExit("Isolated Docker Git staging failed; no credential details logged") from None


if __name__=="__main__":
    main()
