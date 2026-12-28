"""CI-only real native multi-stack failover qualification.

Two independent Compose node stacks have separate native state/work volumes.
Two control stacks share only PostgreSQL and the mounted artifact store. The
test kills one controller and one node while an execution is active.
"""
from dataclasses import asdict
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request

from nginx_qa.managed_runtime_v3 import RuntimeStore, canonical
from nginx_qa.managed_v3_cluster_db import Authority
from nginx_qa.managed_v3_cluster import ClusterAdapter
from nginx_qa.native_managed_pool import ManagedAttempt
from nginx_qa.managed_v3_publication import install_bundle
from nginx_qa.managed_v3_workflow import status
from tests import test_managed_v3_native_protocol as fixture_module


def compose(kind,tag,*args):
    env=dict(os.environ)
    if kind=="node":
        env["NGINX_QA_CLUSTER_NODE"]="host-"+tag
    else:
        env["NGINX_QA_CLUSTER_HTTP_PORT"]="18095" if tag=="a" else "18096"
    subprocess.run(["docker","compose","-f",f"compose.cluster.{kind}.yaml","-p",f"qa-cluster-{kind}-{tag}",*args],
                   env=env,check=True,timeout=180)


def wait(fn,timeout=150):
    start=time.monotonic()
    while time.monotonic()-start<timeout:
        value=fn()
        if value:
            return value
        time.sleep(1)
    raise RuntimeError("cluster qualification timed out")


def main():
    root=Path(os.environ["CLUSTER_TEST_ROOT"])
    # CI runner's DSN resolves the same database through loopback; the node
    # stacks use its Docker-network hostname.
    config=json.loads((root/"host-authority.json").read_text())
    authority=Authority(config)
    store=RuntimeStore(root/"host-state",Path(os.environ["NGINX_QA_CLUSTER_ARTIFACT_DIR"]),
                       cluster=authority,initialize_cluster=True)
    fixture=fixture_module.NativeProtocolTests("test_discovery_delivery_ack_nack_renew_and_restart")
    fixture.setUp()
    try:
        sha,head=install_bundle(store,fixture.bundle)
        spec=ManagedAttempt(generation="cluster-smoke-logical",project=fixture.project,sprint=fixture.sprint,
                            assignment=fixture.aid,process="cluster-smoke-process",job="cluster-probe",
                            cpu_percent=50,memory_bytes=256*1024**2,process_count=32,
                            wall_time_seconds=120,max_attempts=1,port=19090,health_path="/health",
                            startup_seconds=60,backoff_seconds=0,artifact=sha,git_head=head,git_branch="fixture",git_cwd=".")
        state=fixture.state
        state["assignments"][0]["migration_state"]="native"
        state["native_attempts"]=[asdict(spec)]
        with store.connect() as c:
            c.execute("INSERT INTO packages VALUES(?)",("cluster-smoke",))
            c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)",(fixture.project,fixture.sprint,canonical(state),canonical(fixture.archive),"cluster-smoke"))
            c.execute("INSERT INTO v3_workflow_due(project,sprint) VALUES(?,?)",(fixture.project,fixture.sprint))
            c.execute("""INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase)
                         VALUES(?,?,?,?,?,'ready')""",(spec.generation,fixture.project,fixture.sprint,fixture.aid,canonical(asdict(spec))))
        compose("control","a","up","-d")
        compose("control","b","up","-d")
        compose("node","a","up","-d")
        def gateway_ready(port):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz",timeout=5) as response:
                    return response.status==200
            except (OSError,urllib.error.URLError):
                return False
        wait(lambda: gateway_ready(18095) and gateway_ready(18096),30)
        adapter=ClusterAdapter(authority)
        last=None
        def running():
            nonlocal last
            row=store.state(fixture.project,fixture.sprint)["execution"][0]
            receipt=row["snapshot"] or {}
            info={"attempt_phase":row["phase"],"cluster":receipt.get("cluster"),"reason":receipt.get("reason"),
                  "last_exit":receipt.get("last_exit"),"nodes":adapter.pool_status()["nodes"]}
            key=json.dumps(info,sort_keys=True)
            if key!=last:
                print(key,flush=True)
                last=key
            if row["phase"]=="healthy":
                return receipt
            if row["phase"] in ("completed","failed","stopped"):
                raise AssertionError("first native placement terminated before failure injection: "+key)
            return None
        try:
            first=wait(running,90)
        except BaseException:
            compose("node","a","exec","-T","gc","cat","/gc-state/quota.json")
            compose("node","a","exec","-T","pool","/usr/local/bin/managed-pool","--ctl","pool")
            raise
        assert first["cluster"]["node"]=="host-a",first
        # Simulate abrupt loss, not a cooperative handoff. The native worker
        # may continue or finish locally; it lacks authority to report.
        compose("control","a","kill","-s","SIGKILL","controller","agent-api")
        compose("node","a","kill","-s","SIGKILL","node")
        compose("node","b","up","-d")
        def completed():
            nonlocal last
            row=store.state(fixture.project,fixture.sprint)["execution"][0]
            receipt=row["snapshot"] or {}
            info={"attempt_phase":row["phase"],"cluster":receipt.get("cluster"),"reason":receipt.get("reason"),
                  "last_exit":receipt.get("last_exit"),"nodes":adapter.pool_status()["nodes"]}
            key=json.dumps(info,sort_keys=True)
            if key!=last:
                print(key,flush=True)
                last=key
            if row["phase"] in ("failed","stopped"):
                raise AssertionError("replacement failed: "+key)
            if row["phase"]=="completed":
                return receipt
            return None
        final=wait(completed,200)
        assert final["cluster"]["node"]=="host-b",final
        assert final["cluster"]["epoch"]==2,final
        assert final["cluster"]["physical"]!=first["cluster"]["physical"]
        def archived():
            with store.connect() as c:
                return c.execute("SELECT artifact,head FROM v3_results WHERE generation=?",(spec.generation,)).fetchone()
        result=wait(archived)
        assert result["head"]==head,"read-only job altered the Git revision"
        with authority.connect(placement=True) as c:
            placements=c.execute("SELECT node,physical,disposition FROM v3_cluster_placements ORDER BY epoch").fetchall()
            assert [(r[0],r[2]) for r in placements]==[("host-a","lost"),("host-b","completed")],placements
        assert len(status(store,fixture.project,fixture.sprint)["active_reviews"])==2
        # Agent gateway B remains live; private operator/internal paths are
        # deliberately inaccessible even with a forged private header.
        req=urllib.request.Request("http://127.0.0.1:18096/internal/v3/scope/project",
                                   headers={"X-Nginx-QA-Private-Operator":"forged"})
        try:
            urllib.request.urlopen(req,timeout=5)
        except urllib.error.HTTPError as exc:
            assert exc.code==404
        else:
            raise AssertionError("private operator path escaped the gateway")
        print(json.dumps({"qualification":"real C++ pools, PostgreSQL authority, independent Compose stacks",
                          "old_host":first["cluster"]["node"],"new_host":final["cluster"]["node"],
                          "epochs":2,"archived_head":head,"review_quorum":2,
                          "old_controller_killed":True,"old_node_killed":True},sort_keys=True))
    finally:
        fixture.doCleanups()


if __name__=="__main__":
    main()
