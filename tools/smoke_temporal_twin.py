"""Real Kubernetes/K3s qualification against disposable PostgreSQL only."""
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time
import uuid

from nginx_qa.temporal_twin import TwinError
from nginx_qa import temporal_twin_development as life
from nginx_qa.temporal_twin_organs import MODELS
from nginx_qa.temporal_twin_client import Client
from nginx_qa.temporal_twin_http import Policy
from nginx_qa.temporal_twin_operator import credential_name, OWNER, tag
from tools.render_temporal_twin import render
from tools.sync_temporal_twin import sync_once
from tools.advance_temporal_twin import advance_once

NS = "temporal-twin-qualification"
TWIN = "demo-001"
LIFE_TWIN = "demo-life"


def kube(*args, capture=False, data=None, timeout=180, private=False):
    options = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL} if private else (
        {"stdout": subprocess.PIPE} if capture else {})
    result = subprocess.run(["kubectl", "-n", NS, *args], input=json.dumps(data) if data is not None else None,
                            text=True, check=True, timeout=timeout, **options)
    return result.stdout


def get(*args):
    return json.loads(kube("get", *args, "-o", "json", capture=True))


def apply(document, dry=False):
    kube("apply", "-f", "-", *(["--dry-run=server"] if dry else []), data=document)


def secret(name, values):
    kube("create", "-f", "-", data={"apiVersion": "v1", "kind": "Secret",
        "metadata": {"name": name, "namespace": NS}, "immutable": True, "stringData": values}, private=True)


def wait(fn, seconds=180):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = fn()
        if result:
            return result
        time.sleep(1)
    raise RuntimeError("temporal twin qualification timed out")


def pods(role):
    items = get("pods", "-l", "app.kubernetes.io/component=" + role)["items"]
    return [p for p in items if not p["metadata"].get("deletionTimestamp") and
            any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))]


@contextmanager
def forward(resource, token_path):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    process = subprocess.Popen(["kubectl", "-n", NS, "port-forward", "--address", "127.0.0.1",
                                resource, f"{port}:8085"], stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True)
    client = Client(f"http://127.0.0.1:{port}", token_path, allow_plaintext=True)
    def healthy():
        if process.poll() is not None:
            raise RuntimeError("port-forward stopped")
        try:
            return client.call("GET", "/healthz").get("ready")
        except TwinError:
            return False
    try:
        wait(healthy, 45)
        yield port
    finally:
        process.terminate()
        try:
            process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill(); process.communicate()


def cli(port, token):
    return Client(f"http://127.0.0.1:{port}", token, allow_plaintext=True)


def timestamp(i):
    return (datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=i)).isoformat()


def state(*nodes):
    return {"nodes": [{"id": n, "kind": "model", "module": "reference", "params": {"version": 1}}
                      for n in nodes],
            "edges": [{"from": a, "to": b, "relation": "feeds"} for a, b in zip(nodes, nodes[1:])]}


def observe(event_id, i, value):
    return {"event_id": event_id, "observed_at": timestamp(i), "node": "a",
            "measurements": {"signal": {"value": value, "unit": "units"}}}


def cr(name, branch="actual", snapshot=None, *, twin=TWIN):
    return {"apiVersion": "twins.nginxqa.io/v1alpha1", "kind": "TemporalTwin",
            "metadata": {"name": name, "namespace": NS},
            "spec": {"twinId": twin, "branch": branch, **({"snapshot": snapshot} if snapshot else {})}}


def wait_state(name, snapshot=None, phase="Ready"):
    def check():
        obj = get("temporaltwin", name)
        s = obj.get("status", {})
        if s.get("phase") == "Blocked" and phase == "Ready" and s.get("reason") not in {"REMOTE_UNAVAILABLE", "REMOTE_REQUEST_REJECTED"}:
            raise RuntimeError("operator blocked: " + s.get("reason", "unknown"))
        return s if s.get("phase") == phase and (snapshot is None or s.get("activeSnapshot") == snapshot) else None
    return wait(check, 180)


def setup(root):
    # Explicitly include both service and endpoint CIDRs: CNI policy may see
    # the translated destination before/after kube-proxy DNAT.
    svc = get("service", "kubernetes", "-n", "default")
    endpoints = get("endpoints", "kubernetes", "-n", "default")
    ips = [svc["spec"]["clusterIP"]]
    ports = [443, 6443]
    for subset in endpoints.get("subsets", []):
        ips.extend(a["ip"] for a in subset.get("addresses", []))
        ports.extend(p["port"] for p in subset.get("ports", []))
    cfg = {"namespace": NS, "server_image": "nginxqa-server:local", "pull_policy": "Never",
           "authority_id": str(uuid.uuid4()), "database_cidrs": [os.environ["TWIN_TEST_DB_IP"] + "/32"],
           "kube_api_cidrs": sorted({ip + ("/128" if ":" in ip else "/32") for ip in ips}),
           "kube_api_ports": sorted(set(ports)), "game_enabled": True}
    apply(render(cfg, "namespace"))
    actors = {}
    tokens = {}
    for role, ident, extra in (
        ("admin", "admin", {}), ("operator", "operator", {}), ("player", "player", {}),
        ("player", "life-player", {}),
        ("source", "source", {"scope": {"a": ["signal"], "b": ["signal"]}}),
        ("module", "node-a", {"scope": ["a"], "branches": ["actual", "forecast", "sim"], "game_scenarios": True}),
        ("module", "node-b", {"scope": ["b"], "branches": ["actual", "forecast", "sim"], "game_scenarios": True}),
        ("module", "node-heart", {"scope": ["heart"], "branches": [], "game_scenarios": True}),
        ("module", "node-lung", {"scope": ["lung"], "branches": [], "game_scenarios": True}),
    ) + tuple(("module", "life-"+node, {"scope":[node], "branches":["actual"] if node=="genome" else [], "game_scenarios":True})
              for node in sorted(MODELS)):
        token = secrets.token_urlsafe(32)
        path = root / (ident + ".token")
        path.write_text(token); path.chmod(0o600)
        tokens[ident] = path
        actors[ident] = {"role": role, "enabled": True,
                         "twins": [LIFE_TWIN] if ident.startswith("life-") else ([TWIN,LIFE_TWIN] if role in ("admin","operator") else [TWIN]),
                         "sha256": hashlib.sha256(token.encode()).hexdigest(), **extra}
    # Fail fast before publishing the credential policy or starting pods.
    Policy({"actors": actors})
    password = (root / "password").read_text().strip()
    secret("temporal-twin-db", {"dsn": f"postgresql://postgres:{password}@{os.environ['TWIN_TEST_DB_IP']}:5432/postgres"})
    secret("temporal-twin-policy", {"policy.json": json.dumps({"actors": actors})})
    secret("temporal-twin-operator", {"token": tokens["operator"].read_text()})
    for node in ("a", "b", "heart", "lung"):
        secret(credential_name(TWIN, node), {"token": tokens["node-" + node].read_text()})
    for node in sorted(MODELS):
        secret(credential_name(LIFE_TWIN,node), {"token":tokens["life-"+node].read_text()})
    apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "temporal-twin-catalog", "namespace": NS},
           "immutable": True, "data": {"modules.json": json.dumps({module: {
                "image": "nginxqa-server:local", "pull_policy": "Never",
                "command": ["python", "-m", "nginx_qa.temporal_twin_worker"], "health_port": 8080}
                for module in ("reference", *sorted(MODELS))})}})
    apply(render(cfg, "bootstrap"))
    kube("wait", "--for=condition=complete", "job/temporal-twin-bootstrap", "--timeout=180s", timeout=190)
    apply(render(cfg, "game"))
    kube("wait", "--for=condition=complete", "job/temporal-twin-game-migration", "--timeout=180s", timeout=190)
    apply(render(cfg), dry=True)
    apply(render(cfg))
    kube("wait", "--for=condition=Established", "crd/temporaltwins.twins.nginxqa.io", "--timeout=60s")
    kube("rollout", "status", "deployment/temporal-twin-api", "--timeout=180s", timeout=190)
    kube("rollout", "status", "deployment/temporal-twin-operator", "--timeout=180s", timeout=190)
    return tokens


def approve_fixture(api, twin, scenario):
    """Only for this disposable cluster test; no production approval endpoint."""
    kube("exec", api, "--", "python", "-c",
         "import sys; from nginx_qa.temporal_twin_http import configured_store; "
         "from nginx_qa.temporal_twin_game import Game; from nginx_qa.temporal_twin_native import marker; "
         "g=Game(configured_store()); t,i=sys.argv[1:]; "
         "b={'project':'fixture','sprint':'fixture','intake':'fixture','source_commit':'a'*40}; "
         "g.bind(t,i,b); g.apply_verified(t,i,{'binding':b,'result_key':'fixture','commit':'b'*40,"
         "'bundle':'c'*64,'reviewers':['fixture-a','fixture-b'],'marker':marker(g.get(t,i))})",
         twin, scenario)


def deploy_life(admin, player, api):
    """Run actual scoped workers at every approved stage (review fixture)."""
    path="/v1/twins/"+LIFE_TWIN
    initial=admin.call("POST",path,{"request_id":"life-root","time":timestamp(0),
        "graph":{"nodes":[{"id":"genome","kind":"organ-model","module":"genome",
                            "params":{"level":0.5,"gain":0.6}}],"edges":[]}})["snapshot"]
    base=initial
    report=[{"stage":"cell","snapshot":base,"models":1,"links":0}]
    # The observed cell can be deployed directly by the trusted operator.
    apply(cr("life-cell","actual",initial,twin=LIFE_TWIN))
    wait_state("life-cell",initial)
    kube("delete","temporaltwin","life-cell","--wait=true")
    for index,s in enumerate(life.STAGES[1:],1):
        stage=s[0]
        request={"request_id":"life-"+stage,"base":base}
        scenario=player.call("POST",path+"/game/development",request)
        assert scenario["status"]=="pending"
        if index>1:
            assert admin.call("GET",path+"/game/plan")["snapshot"]==base
        approve_fixture(api,LIFE_TWIN,scenario["id"])
        next_stage=player.call("GET",path+"/game/development/"+base)["next"]
        assert next_stage["status"]=="applied"
        base=next_stage["result"]["snapshot"]
        if index==1:
            obj=cr("life-game","game",twin=LIFE_TWIN)
            obj["spec"]["followGame"]=True
            apply(obj)
        wait_state("life-game",base)
        uid=get("temporaltwin","life-game")["metadata"]["uid"]
        deployments=get("deployments","-l",OWNER+"="+tag(uid))["items"]
        expected,links=life.topology(index)
        actual={next(v["value"] for v in d["spec"]["template"]["spec"]["containers"][0]["env"]
                     if v["name"]=="TWIN_NODE") for d in deployments}
        assert actual==expected
        snap=admin.call("GET",path+"/snapshots/"+base)
        assert {(e["from"],e["to"]) for e in snap["graph"]["edges"]}==links
        assert admin.call("GET",path+"/branches/actual/head")["id"]==initial
        report.append({"stage":stage,"snapshot":base,"models":len(expected),"links":len(links)})
        print(json.dumps({"life_reconciliation":report[-1]}),flush=True)
    assert player.call("GET",path+"/game/development/"+base)["next"] is None
    return report

def main():
    if os.environ.get("QA_TWIN_DISPOSABLE") != "1" or not os.environ.get("KUBECONFIG"):
        raise SystemExit("explicit disposable context required")
    context = kube("config", "current-context", capture=True).strip()
    assert context in {"kind-qa-twin", "k3d-qa-twin"}
    root = Path(os.environ["TWIN_TEST_ROOT"]).resolve()
    tokens = setup(root)
    path = "/v1/twins/" + TWIN
    assert len(wait(lambda: pods("api") if len(pods("api")) == 2 else None)) == 2
    api_a, api_b = pods("api")
    with forward("pod/" + api_a["metadata"]["name"], tokens["admin"]) as port:
        admin, source = cli(port, tokens["admin"]), cli(port, tokens["source"])
        first = admin.call("POST", path, {"request_id": "create", "time": timestamp(0),
                                         "graph": state("a")})["snapshot"]
        apply(cr("actual"))
        wait_state("actual", first)
        spool, cursor = root / "observations.jsonl", root / "cursor.json"
        spool.write_text(json.dumps(observe("first", 10, 3)) + "\n" +
                         json.dumps(observe("second", 20, 5)) + "\n")
        assert sync_once(source, TWIN, spool, cursor) == 2
        actual = admin.call("GET", path + "/branches/actual/head")["id"]
        assert admin.call("GET", path + "/snapshots/" + actual)["graph"]["nodes"]["a"]["metrics"]["signal"]["value"] == 5
        try:
            source.call("POST", path + "/fork", {"request_id": "unauthorized"})
        except TwinError as exc:
            assert exc.status == 403
        else:
            raise AssertionError("source escalated into write-plan role")
        wait_state("actual", actual)
    kube("delete", "pod", api_a["metadata"]["name"], "--grace-period=0", "--force", "--wait=false")
    with forward("pod/" + api_b["metadata"]["name"], tokens["admin"]) as port:
        admin, source = cli(port, tokens["admin"]), cli(port, tokens["source"])
        replay = source.call("POST", path + "/observations", observe("second", 20, 5))
        assert replay == {"snapshot": actual, "replayed": True}
        forecast = admin.call("POST", path + "/forecast", {"request_id": "forecast", "branch": "forecast",
            "base": actual, "time": timestamp(30), "targets": [{"node": "a", "metric": "signal"}]})["snapshot"]
        f = admin.call("GET", path + "/snapshots/" + forecast)
        assert f["predictions"]["a"]["signal"]["value"] == 7. and f["mode"] == "forecast"
        assert admin.call("GET", path + "/branches/actual/head")["id"] == actual
        apply(cr("forecast", "forecast", forecast))
        wait_state("forecast", forecast)
        # Force recovery of the operator during graph evolution.
        operator = wait(lambda: pods("operator"))[0]
        kube("delete", "pod", operator["metadata"]["name"], "--force", "--grace-period=0", "--wait=false")
        approved = {"twin": TWIN, "steps": [{"id": "growth", "not_before": timestamp(25),
            "from_graph": state("a"), "to_graph": state("a", "b"),
            "conditions": [{"node": "a", "metric": "signal", "source": "source", "unit": "units",
                            "operation": "gte", "value": 6, "max_age_seconds": 10}]}]}
        assert advance_once(admin, approved) is None
        source.call("POST", path + "/observations", observe("growth-ready", 25, 6))
        evolved = advance_once(admin, approved)["snapshot"]
        assert advance_once(admin, approved) is None
        wait_state("actual", evolved)
        # Simulation with an unapproved module must never launch a workload.
        sim = admin.call("POST", path + "/fork", {"request_id": "fork", "base": actual, "branch": "sim"})["snapshot"]
        bad = state("a"); bad["nodes"][0]["module"] = "unapproved"
        bad = admin.call("POST", path + "/branches/sim/evolve", {"request_id": "bad", "expected_head": sim,
                          "time": timestamp(25), "graph": bad})["snapshot"]
        apply(cr("blocked", "sim", bad))
        assert wait_state("blocked", phase="Blocked")["reason"] == "MODULE_NOT_APPROVED"
        retired = admin.call("POST", path + "/branches/actual/evolve", {"request_id": "retire", "expected_head": evolved,
                            "time": timestamp(26), "graph": state("b")})["snapshot"]
        wait_state("actual", retired)
        assert admin.call("GET", path + "/snapshots/" + first)["graph"]["nodes"].keys() == {"a"}
        assert admin.call("GET", path + "/branches/forecast/head")["id"] == forecast
        # The native review path is separately exercised with real Runtime v3
        # in the PostgreSQL job. Here a disposable trusted fixture isolates
        # actual Kubernetes reconciliation and model-worker readiness.
        player = cli(port, tokens["player"])
        organ_graph = {"nodes": [{"id": "heart", "kind": "organ-model", "module": "heart",
                                 "params": {"level": 0.4, "gain": 0.5}},
                                {"id": "lung", "kind": "organ-model", "module": "lung",
                                 "params": {"level": 0.6, "gain": 0.5}}],
                       "edges": [{"from": "heart", "to": "lung", "relation": "signal"}]}
        scenario = player.call("POST", path + "/game/scenarios", {"request_id": "game-organ",
                               "base": retired, "time": timestamp(27), "graph": organ_graph})
        api = wait(lambda: pods("api"))[0]["metadata"]["name"]
        approve_fixture(api, TWIN, scenario["id"])
        selected = player.call("GET", path + "/game/scenarios")[0]["result"]
        game_cr = cr("game", "game")
        game_cr["spec"]["followGame"] = True
        apply(game_cr)
        wait_state("game", selected["snapshot"])
        model_a = admin.call("GET", path + "/snapshots/" + selected["snapshot"] + "/nodes/heart")["organ_model"]
        model_b = admin.call("GET", path + "/snapshots/" + selected["snapshot"] + "/nodes/lung")["organ_model"]
        assert model_a["outputs"] != model_b["outputs"] and not model_a["validated"]
        assert admin.call("GET", path + "/branches/actual/head")["id"] == retired
        life_player=cli(port,tokens["life-player"])
        for restricted, other in ((player,LIFE_TWIN),(life_player,TWIN)):
            try:
                restricted.call("GET", "/v1/twins/"+other+"/game/scenarios")
            except TwinError as exc:
                assert exc.status==403
            else:
                raise AssertionError("player crossed twin scope")
        life_report=deploy_life(admin,life_player,api)
    assert wait(lambda: len(pods("api")) == 2)
    actual_cr = get("temporaltwin", "actual")
    deployments = get("deployments", "-l", OWNER + "=" + tag(actual_cr["metadata"]["uid"]))["items"]
    assert len(deployments) == 1
    spec = deployments[0]["spec"]["template"]["spec"]
    assert spec["automountServiceAccountToken"] is False
    assert {v["name"] for v in spec["containers"][0]["env"]} == {
        "TWIN_ENDPOINT", "TWIN_ID", "TWIN_NODE", "TWIN_SNAPSHOT", "TWIN_NODE_TOKEN_FILE"}
    # RBAC does not grant the operator arbitrary Secret reads or Pod creations.
    for verb, resource in (("get", "secrets"), ("create", "pods")):
        result = subprocess.run(["kubectl", "-n", NS, "auth", "can-i", verb, resource,
                          "--as=system:serviceaccount:" + NS + ":temporal-twin-operator"], check=False,
                          text=True, capture_output=True, timeout=20)
        assert result.stdout.strip() == "no" and result.returncode != 0
    print(json.dumps({"qualification": context, "postgres_replay_after_api_loss": True,
                      "operator_replacement": True, "dynamic_module_lifecycle": True, "automatic_time_state_rules": True,
                      "forecast_isolation": True, "unapproved_image_blocked": True,
                      "pinned_projection": True, "source_scope_and_rbac": True,
                      "game_follow_synthetic_review_fixture": True, "real_organ_model_workers": True,
                      "actual": retired, "forecast": forecast, "life_stages":life_report,
                      "life_worker_reconciliation":True}), flush=True)


if __name__ == "__main__":
    main()
