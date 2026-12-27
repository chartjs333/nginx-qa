"""Real Docker CI cutover from legacy v2, including a stopped host attempt."""
from __future__ import annotations

import json
import os
import hashlib
import urllib.request
import urllib.error
from pathlib import Path
import sys
import tempfile
import time
from unittest.mock import patch

from nginx_qa.managed_runtime_v3 import export_legacy
from nginx_qa.process_supervisor import ManagedProcessSupervisor
from tests.test_managed_import import ManagedImportFixture
from tests.test_managed_runtime_v3 import APPROVAL, checkpoint
from tools.smoke_native_managed_pool import compose, force_restart, http, idle, wait


def create_package(output, *, small, complete=False):
    fixture = ManagedImportFixture()
    # Independent repository identities; both retain the same branch name.
    fixture.project_id = "9103" if complete else ("9101" if small else "9102")
    fixture.canonical_remote = "example.invalid/acme/" + fixture.project_id
    fixture.setUp()
    supervisor = None
    try:
        manifest = fixture.manifest
        manifest["git_address"] = "https://" + fixture.canonical_remote + ".git"
        manifest["nodes"][0]["workspace"]["process"] = {
            "command": [sys.executable, "service.py"], "cwd": ".", "environment": {},
            "health_path": "/health", "restart_policy": "on_failure", "max_restart_attempts": 2,
            "restart_backoff_seconds": 0,
            "resource_limits": {"wall_time_seconds": 180, "memory_bytes": 268435456 if small else 536870912,
                                "cpu_percent": 50 if small else 100, "process_count": 32 if small else 64},
        }
        (fixture.source / fixture.manifest_path).write_text(json.dumps(manifest), encoding="utf-8")
        fixture.git("add", ".", cwd=fixture.source)
        fixture.git("commit", "-m", "legacy managed process", cwd=fixture.source)
        fixture.git("push", str(fixture.remote), "main", cwd=fixture.source)
        # The legacy Linux supervisor cannot launch Windows Job Objects.
        # Only prepare storage and cancel the PREPARED attempt; never fake
        # a successful host launch or weaken native container qualification.
        with patch("nginx_qa.managed_import._aggregate_process_limits_supported", return_value=True):
            importer = fixture.importer()
            started = importer.start(fixture.project_id, fixture.request)
        sprint = started.response["sprint_id"]
        before = importer.store.runtime_state(fixture.project_id, sprint)
        process = before["processes"][0]
        supervisor = ManagedProcessSupervisor(fixture.runtime_config, importer.store, fixture.port_reservations)
        outcome = supervisor.stop(fixture.project_id, sprint, process["process_id"])
        assert outcome.state == "FAILED", outcome
        supervisor.close()
        supervisor = None
        fixture.port_reservations.close_all()
        after = importer.store.runtime_state(fixture.project_id, sprint)
        assert after["port_leases"][0]["status"] == "released"
        checkpoint(importer.store, fixture.project_id, sprint)
        mapping = {process["process_id"]: {"legacy_command": process["command_redacted"], "job": "pool-v3-complete" if complete else "pool-v3",
                                           "port": 18080, "health_path": "/health", "startup_seconds": 60}}
        export_legacy(importer.store.database_path, output, mapping, **APPROVAL)
        state = json.loads(next(output.glob("*.v3.json")).read_text())
        assert state["checkpoint_count"] >= 1
        attempt = state["native_attempts"][0]
        assert attempt["process"] != process["process_id"] and attempt["port"] != after["port_leases"][0]["port"]
        # CI-only fixture data. Real migration packages must be privately
        # readable by UID 10001, not made world-readable.
        for f in [output, *output.rglob("*")]:
            f.chmod(0o755 if f.is_dir() else 0o644)
        return state, attempt
    finally:
        if supervisor:
            supervisor.close()
        fixture.tearDown()


def main():
    idle("slot-a")
    idle("slot-b")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        root.chmod(0o755)
        entries = []
        for small in (True, False):
            package = root / ("small" if small else "large")
            state, spec = create_package(package, small=small)
            report = json.loads(compose("run", "--rm", "-T", "--no-deps",
                                        "-v", str(package)+":/import:ro", "managed-v3", "import", "--source", "/import"))
            assert report["imported"] == 1, report
            replay = json.loads(compose("run", "--rm", "-T", "--no-deps",
                                        "-v", str(package)+":/import:ro", "managed-v3", "import", "--source", "/import"))
            assert replay["replay"] is True, replay
            entries.append((state, spec))
            # Reserve the small class first, deterministically. The large
            # ceiling may also fit A when it is idle by design.
            if small:
                first = wait(spec["generation"], lambda d: d["phase"] == "healthy", timeout=120)
                assert first["slot"] == "slot-a", first
        for state, spec in entries:
            snap = wait(spec["generation"], lambda d: d["phase"] == "healthy", timeout=120)
            assert snap["artifact"] == spec["artifact"] and snap["git_head"] == spec["git_head"], snap
            project, sprint = state["project_id"], state["sprint_id"]
            live = json.loads(compose("exec", "-T", "managed-v3", "python", "-m",
                                      "nginx_qa.managed_runtime_v3", "status", project, sprint))
            assert live["state"]["checkpoint_count"] == state["checkpoint_count"]
            assert live["state"]["branch_leases"][0]["lease_id"] == state["branch_leases"][0]["lease_id"]
        a, b = [http("runs/" + spec["generation"]) for _, spec in entries]
        assert a["slot"] == "slot-a" and b["slot"] == "slot-b", (a, b)
        assert a["port"] == b["port"] == 18080
        gen = entries[0][1]["generation"]
        force_restart("executor-a")
        recovered = wait(gen, lambda d: d["phase"] == "healthy" and d["attempts"] == 2, timeout=120)
        assert recovered["artifact"] == entries[0][1]["artifact"]
        compose("restart", "managed-v3")
        for state, spec in entries:
            http("stop", {"generation": spec["generation"]}, expected=202)
            wait(spec["generation"], lambda d: d["phase"] == "stopped")
        idle("slot-a")
        idle("slot-b")
        # Wait for the SQLite controller, not just the C++ pool. Backups
        # must refuse while any native attempt remains nonterminal there.
        def cli(*args):
            return json.loads(compose("exec","-T","managed-v3","python","-m","nginx_qa.managed_runtime_v3",*args))
        def controller_terminal(state, spec, phase):
            deadline=time.monotonic()+60
            while time.monotonic()<deadline:
                current=cli("status",state["project_id"],state["sprint_id"])
                if any(x["generation"]==spec["generation"] and x["phase"]==phase for x in current["execution"]):
                    return
                time.sleep(1)
            raise AssertionError("v3 controller did not persist terminal state")
        for state,spec in entries:
            controller_terminal(state,spec,"stopped")
        # A real finite job commits output; the restarted root PID1 exports
        # only committed Git objects before the slot can be reassigned.
        package=root/"complete"
        state,spec=create_package(package,small=True,complete=True)
        report=json.loads(compose("run","--rm","-T","--no-deps","-v",str(package)+":/import:ro",
                                  "managed-v3","import","--source","/import"))
        assert report["imported"]==1,report
        wait(spec["generation"],lambda d:d["phase"]=="completed",timeout=120)
        controller_terminal(state,spec,"completed")
        p,s=state["project_id"],state["sprint_id"]
        seed=os.environ["QA_V3_AGENT_SEED"]
        def agent(phone,payload,expected=200,authorized=True):
            token=hashlib.sha256((seed+phone).encode()).hexdigest()
            headers={"Content-Type":"application/json"}
            if authorized:
                headers["X-Nginx-QA-Scope-Token"]=token
            url="http://127.0.0.1:8025/api/v1/projects/"+p+"/agents/"+phone+"/whoami"
            try:
                with urllib.request.urlopen(urllib.request.Request(url,data=json.dumps(payload).encode(),headers=headers),timeout=90) as response:
                    code,body=response.status,json.load(response)
            except urllib.error.HTTPError as exc:
                code,body=exc.code,json.load(exc)
            assert code==expected,(code,expected,body)
            return body
        identity=agent("2864",{"message":"Who am I?"})
        assert identity["assignment"]["assignment_id"]==spec["assignment"]
        agent("2864",{},expected=403,authorized=False)
        terminal=cli("status",p,s)["execution"][0]["snapshot"]
        bundle="/managed-results/"+terminal["slot"]+"/"+spec["generation"]+".bundle"
        heads=compose("exec","-T","managed-v3","git","bundle","list-heads",bundle).splitlines()
        head=next(line.split()[0] for line in heads if line.split()[1:]==["HEAD"])
        payload={"assignment_id":spec["assignment"],"status":"DONE","result":"native result verified",
                 "from_commit":identity["assignment"]["initial_head_commit"],"git_commit":head,
                 "git_branch":identity["workspace"]["assigned_branch"]}
        assert agent("2864",payload)["status"]=="REVIEWS_PENDING"
        assert agent("2864",payload)["status"]=="ALREADY_ACCEPTED"
        status=cli("workflow-status",p,s)
        assert len(status["active_reviews"])==2,status
        for review in status["active_reviews"]:
            payload={"assignment_id":review["assignment_id"],"status":"APPROVE"}
            assert agent(review["reviewer_phone"],payload)["status"]=="REVIEW_ACCEPTED"
            assert agent(review["reviewer_phone"],payload)["deduplicated"]
        deadline=time.monotonic()+60
        while time.monotonic()<deadline:
            if cli("status",p,s)["state"]["legacy_status"]=="completed":
                break
            time.sleep(1)
        else:
            raise AssertionError("native result did not reach terminal graph node")
        print("Managed v3 Docker completed result and review quorum verified")
        print("Managed v3 Docker: two migrated legacy sprints, fresh port and generation, exact Git/checkpoint/branch lineage, "
              "isolated slots, replay and worker crash recovery verified")


if __name__ == "__main__":
    main()
