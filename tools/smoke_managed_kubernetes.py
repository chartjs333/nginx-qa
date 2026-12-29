"""Disposable real kind/K3s + Compose qualification; never run on production.

CI explicitly supplies a disposable kubeconfig, PostgreSQL and shared test
directory. The hostPath PV below is ONLY the lab's simulated RWX filesystem.
"""
from contextlib import contextmanager
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time
import urllib.error
import urllib.request

from nginx_qa.managed_runtime_v3 import RuntimeStore, canonical
from nginx_qa.managed_v3_cluster_db import Authority
from nginx_qa.managed_v3_cluster import ClusterAdapter
from nginx_qa.managed_v3_publication import install_bundle
from nginx_qa.managed_v3_workflow import status
from nginx_qa.native_managed_pool import ManagedAttempt
from tests.test_managed_v3_native_protocol import NativeProtocolTests
from tools.render_managed_kubernetes import render
from tools.smoke_managed_cluster import compose, wait

NS = "nginx-qa-qualification"
PREFIX = "qa-v3-"
LABEL = "app.kubernetes.io/component"


def kube(*args, input_data=None, capture=False, timeout=180):
    # Errors may be printed by the API server. Do not print secret input.
    result = subprocess.run(["kubectl", "-n", NS, *args], input=input_data,
                            text=True, stdout=subprocess.PIPE if capture else None,
                            check=True, timeout=timeout)
    return result.stdout


def apply(document, *, dry=False):
    args = ["apply", "-f", "-"]
    if dry:
        args += ["--dry-run=server"]
    kube(*args, input_data=json.dumps(document))


def pods(role):
    result = json.loads(kube("get", "pods", "-l", f"{LABEL}={role}", "-o", "json", capture=True))
    return [p for p in result["items"] if p["metadata"].get("deletionTimestamp") is None]


def ready_pods(role):
    return [p for p in pods(role) if any(c["type"] == "Ready" and c["status"] == "True"
                                        for c in p["status"].get("conditions", []))]


def deployment_ready(role):
    kube("rollout", "status", f"deployment/{PREFIX}{role}", "--timeout=240s", timeout=250)
    ready = wait(lambda: ready_pods(role) if len(ready_pods(role)) == 2 else None, 40)
    assert len({p["spec"]["nodeName"] for p in ready}) == 2, role
    return ready


def name(pod):
    return pod["metadata"]["name"]


@contextmanager
def forward(resource, target):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    process = subprocess.Popen(["kubectl", "-n", NS, "port-forward", "--address", "127.0.0.1",
                                resource, f"{port}:{target}"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    def healthy():
        if process.poll() is not None:
            raise RuntimeError("port-forward terminated")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as r:
                return r.status == 200
        except (OSError, urllib.error.URLError):
            return False
    try:
        wait(healthy, 45)
        yield port
    finally:
        process.terminate()
        try:
            process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()


def call(port, path, *, token=None, payload=None, extra=None):
    headers = {"Content-Type": "application/json", **(extra or {})}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(f"http://127.0.0.1:{port}" + path,
                                 data=json.dumps(payload).encode() if payload is not None else None,
                                 headers=headers, method="POST" if payload is not None else "GET")
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as exc:
        return exc.code, None


def configure(root, db_ip, token):
    config = {"namespace": NS, "server_image": "nginxqa-server:local",
              "image_pull_policy": "Never", "database_cidrs": [db_ip + "/32"],
              "intake_secret": "qa-v3-intake", "publisher_secret": "qa-v3-publisher",
              "require_distinct_hosts": True}
    nginx = Path("deploy/cluster/nginx.conf").read_text()
    apply(render(config, nginx, phase="namespace"))
    pv = {"apiVersion": "v1", "kind": "PersistentVolume",
          "metadata": {"name": "qa-v3-ci-artifacts"},
          "spec": {"capacity": {"storage": "10Gi"}, "accessModes": ["ReadWriteMany"],
                   "volumeMode": "Filesystem", "storageClassName": "",
                   "persistentVolumeReclaimPolicy": "Retain",
                   "hostPath": {"path": "/qa-artifacts", "type": "Directory"}}}
    pvc = {"apiVersion": "v1", "kind": "PersistentVolumeClaim",
           "metadata": {"name": "qa-v3-artifacts", "namespace": NS},
           "spec": {"accessModes": ["ReadWriteMany"], "volumeMode": "Filesystem", "storageClassName": "",
                    "volumeName": pv["metadata"]["name"], "resources": {"requests": {"storage": "10Gi"}}}}
    apply({"apiVersion": "v1", "kind": "List", "items": [pv, pvc]})
    kube("wait", "--for=jsonpath={.status.phase}=Bound", "pvc/qa-v3-artifacts", "--timeout=60s")
    authority = json.loads((root / "host-authority.json").read_text())
    authority["dsn_file"] = "/cluster-config/dsn"
    password = (root / "password").read_text().strip()
    intake = {"projects": {"9002": {"operator_sha256": hashlib.sha256(token.encode()).hexdigest(),
                                    "repositories": {"main": {"canonical_remote": "example.invalid/team/project",
                                                               "transport_url": "https://example.invalid/team/project.git"}}}}}
    for kind, ident, data in (
        ("Secret", "qa-v3-authority", {"authority.json": json.dumps(authority),
                                        "dsn": f"postgresql://postgres:{password}@{db_ip}:5432/postgres"}),
        ("Secret", "qa-v3-agent-auth", {"roles.json": (root / "auth/roles.json").read_text()}),
        ("Secret", "qa-v3-intake", {"intake.json": json.dumps(intake)}),
        ("Secret", "qa-v3-publisher", {"targets.json": "{}"}),
        ("ConfigMap", "qa-v3-workflow", {"workflow.json": (root / "workflow/workflow.json").read_text()}),
        ("ConfigMap", "qa-v3-secret-policy", {"policy.json": "{}"}),
    ):
        document = {"apiVersion": "v1", "kind": kind, "metadata": {"name": ident, "namespace": NS},
                    "immutable": True, "stringData" if kind == "Secret" else "data": data}
        # Create immutable Secrets without a last-applied configuration annotation.
        if kind == "Secret":
            subprocess.run(["kubectl", "-n", NS, "create", "-f", "-"], input=json.dumps(document), text=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, timeout=30)
        else:
            apply(document)
    apply(render(config, nginx, phase="bootstrap"))
    kube("wait", "--for=condition=complete", "job/qa-v3-bootstrap", "--timeout=180s", timeout=190)
    manifest = render(config, nginx)
    apply(manifest, dry=True)
    apply(manifest)
    for role in ("controller", "agent", "intake", "publisher"):
        deployment_ready(role)
    return config


def seed(store, fixture):
    sha, head = install_bundle(store, fixture.bundle)
    attempt = ManagedAttempt(generation="cluster-smoke-logical", project=fixture.project, sprint=fixture.sprint,
                             assignment=fixture.aid, process="cluster-smoke-process", job="cluster-probe",
                             cpu_percent=50, memory_bytes=256*1024**2, process_count=32,
                             wall_time_seconds=120, max_attempts=1, port=19090, health_path="/health",
                             startup_seconds=60, backoff_seconds=0, artifact=sha, git_head=head, git_branch="fixture", git_cwd=".")
    state = fixture.state
    state["assignments"][0]["migration_state"] = "native"
    state["native_attempts"] = [asdict(attempt)]
    with store.connect() as c:
        c.execute("INSERT INTO packages VALUES(?)", ("cluster-smoke",))
        c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)", (fixture.project, fixture.sprint, canonical(state),
                                                            canonical(fixture.archive), "cluster-smoke"))
        c.execute("INSERT INTO v3_workflow_due(project,sprint) VALUES(?,?)", (fixture.project, fixture.sprint))
        c.execute("""INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase)
                     VALUES(?,?,?,?,?,'ready')""", (attempt.generation, fixture.project, fixture.sprint,
                                                    fixture.aid, canonical(asdict(attempt))))
    return attempt, head


def verify_network(controller, db_ip, deny_ip):
    # Check both positive and negative connectivity to real listening ports.
    # The workflow first checks the denied endpoint independently, outside the
    # namespace; otherwise a missing listener would produce a false pass.
    kube("exec", name(controller), "--", "python", "-c",
         "import socket,sys; socket.create_connection((sys.argv[1],5432),5).close()", db_ip)
    code = """import socket,sys
try:
    sock=socket.create_connection((sys.argv[1],8099),3)
except OSError:
    sys.exit(0)
sock.close()
sys.exit(1)
"""
    kube("exec", name(controller), "--", "python", "-c", code, deny_ip)


def main():
    if os.environ.get("QA_KUBERNETES_DISPOSABLE") != "1" or not os.environ.get("KUBECONFIG"):
        raise SystemExit("explicit disposable cluster and kubeconfig required")
    contexts = kube("config", "current-context", capture=True).strip()
    assert contexts in {"kind-qa-kube", "k3d-qa-kube"}, "not the CI disposable context"
    root = Path(os.environ["CLUSTER_TEST_ROOT"])
    db_ip, deny_ip = os.environ["QA_KUBE_DB_IP"], os.environ["QA_KUBE_DENY_IP"]
    token = secrets.token_urlsafe(32)
    configure(root, db_ip, token)
    controllers = ready_pods("controller")
    verify_network(controllers[0], db_ip, deny_ip)
    kube("exec", name(controllers[0]), "--", "python", "-c",
         "from pathlib import Path; import stat; p=Path('/cluster-config/dsn'); "
         "assert not p.is_symlink() and stat.S_IMODE(p.stat().st_mode)==0o400; "
         "assert not Path('/var/run/secrets/kubernetes.io/serviceaccount/token').exists()")
    agents = ready_pods("agent")
    kube("exec", name(agents[0]), "-c", "gateway", "--", "sh", "-c",
         "test ! -e /cluster-config/authority.json && test ! -e /agent-auth/roles.json")
    endpoint = "/api/v1/projects/9002/pending-sprints"
    request = {"repository_id": "main", "ref": "refs/heads/main", "manifest_path": "sprint.json",
               "idempotency_key": "kubernetes-intake"}
    a, b = ready_pods("intake")
    with forward("pod/" + name(a), 8081) as port:
        assert call(port, endpoint)[0] == 401
        created, record = call(port, endpoint, token=token, payload=request)
        assert created == 201 and record["status"] == "pending"
    kube("delete", "pod", name(a), "--grace-period=0", "--force", "--wait=false")
    with forward("pod/" + name(b), 8081) as port:
        replay, duplicate = call(port, endpoint, token=token, payload=request)
        assert replay == 200 and record["id"] == duplicate["id"]
        assert call(port, endpoint, token=token)[1]["sprints"][0]["id"] == record["id"]
    deployment_ready("intake")
    with forward("service/qa-v3-agent", 8080) as port:
        assert call(port, endpoint, token=token)[0] == 404
        assert call(port, "/internal/v3/scope/project", extra={"X-Nginx-QA-Private-Operator": "forged"})[0] == 404
    print(json.dumps({"intake": "cross-pod replay after loss", "network_policy": "enforced", "secrets": "isolated"}), flush=True)

    authority = Authority(json.loads((root / "host-authority.json").read_text()))
    store = RuntimeStore(root / "host-state", Path(os.environ["NGINX_QA_CLUSTER_ARTIFACT_DIR"]), cluster=authority)
    fixture = NativeProtocolTests("test_discovery_delivery_ack_nack_renew_and_restart")
    fixture.setUp()
    try:
        attempt, head = seed(store, fixture)
        compose("node", "a", "up", "-d")
        adapter = ClusterAdapter(authority)
        last = None
        def observe(want):
            nonlocal last
            row = store.state(fixture.project, fixture.sprint)["execution"][0]
            receipt = row["snapshot"] or {}
            info = {"phase": row["phase"], "cluster": receipt.get("cluster"), "reason": receipt.get("reason"),
                    "nodes": adapter.pool_status()["nodes"]}
            log = json.dumps(info, sort_keys=True)
            if log != last:
                print(log, flush=True)
                last = log
            if row["phase"] == want:
                return receipt
            if row["phase"] in ("failed", "stopped", "completed"):
                raise AssertionError("unexpected native terminal state: " + log)
            return None
        first = wait(lambda: observe("healthy"), 100)
        assert first["cluster"]["node"] == "host-a"
        # Abrupt loss, not graceful handoff; no lease or result is rewritten.
        old = name(ready_pods("controller")[0])
        kube("delete", "pod", old, "--force", "--grace-period=0", "--wait=false", timeout=15)
        compose("node", "a", "kill", "-s", "SIGKILL", "node")
        compose("node", "b", "up", "-d")
        final = wait(lambda: observe("completed"), 220)
        assert final["cluster"]["node"] == "host-b" and final["cluster"]["epoch"] == 2
        assert final["cluster"]["physical"] != first["cluster"]["physical"]
        def archived():
            with store.connect() as c:
                return c.execute("SELECT artifact,head FROM v3_results WHERE generation=?", (attempt.generation,)).fetchone()
        result = wait(archived)
        assert result["head"] == head
        with authority.connect(placement=True) as c:
            placements = c.execute("SELECT node,disposition FROM v3_cluster_placements ORDER BY epoch").fetchall()
            assert [(r[0], r[1]) for r in placements] == [("host-a", "lost"), ("host-b", "completed")]
        assert len(status(store, fixture.project, fixture.sprint)["active_reviews"]) == 2
        assert old not in {name(p) for p in deployment_ready("controller")}
        print(json.dumps({"qualification": contexts, "old_host": "host-a", "new_host": "host-b",
                          "epochs": 2, "archived_head": head, "review_quorum": 2,
                          "controller_replaced": True, "intake_replaced": True}), flush=True)
    finally:
        fixture.doCleanups()


if __name__ == "__main__":
    main()
