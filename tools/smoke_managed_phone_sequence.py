"""Real Server Edition qualification: one launcher, distinct phones, no model API.

The external worker answers a synthetic coding conflict over the same HTTP
protocol as a human or independently connected AI. No provider call or
OPENAI_API_KEY is required. The real native verifier still runs the code.
Only run against a disposable CI Compose project.
"""
import hashlib
import json
from pathlib import Path
import secrets
import shutil
import tempfile

from tests.test_managed_v3_delivery import ManagedWorkflowTests
from tools.managed_sequence_client import ProtocolError, SequentialClient
from tools.smoke_managed_merge_p0 import cli, poll
from tools.smoke_native_managed_pool import compose, idle


def main():
    idle("slot-a"); idle("slot-b")
    fixture=ManagedWorkflowTests()
    fixture.project_id="9106"
    fixture.canonical_remote="example.invalid/acme/9106"
    fixture.setUp()
    workflow=Path("deploy/server/managed-workflow/workflow.json")
    sessions=Path("deploy/server/managed-agent-auth/sessions.json")
    original=workflow.read_bytes()
    previous=sessions.read_bytes() if sessions.exists() else None
    modified=False
    try:
        fixture.manifest["git_address"]="https://"+fixture.canonical_remote+".git"
        (fixture.source/"calculation.py").write_text("def calculate(x):\n    return x\n")
        fixture.git("add","calculation.py",cwd=fixture.source)
        fixture.git("commit","-m","base calculation",cwd=fixture.source)
        fixture.git("push",str(fixture.remote),"main",cwd=fixture.source)
        fixture.parallel_graph()
        local,sprint,initial=fixture.migrate()
        project=fixture.project_id
        key="seq."+secrets.token_urlsafe(32)
        config=json.loads(original)
        config["integration"]["ai"]={"repositories":[fixture.canonical_remote],"phone":"2990",
                                    "max_repair_cycles":2,"timeout_seconds":180}
        modified=True
        workflow.write_text(json.dumps(config))
        sessions.write_text(json.dumps({"ci-one-worker":{"project":project,"sprint":sprint,
            "phones":["2864","2865","2866","2891","2892","2990"],
            "token_sha256":hashlib.sha256(key.encode()).hexdigest()}}))
        compose("restart","managed-v3","managed-v3-agent-api")
        client=SequentialClient("http://127.0.0.1:8025",key,"https://"+fixture.canonical_remote+".git",project)
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);root.chmod(0o755)
            package=root/"package";shutil.copytree(fixture.base/"package",package)
            for f in [package,*package.rglob("*")]:
                f.chmod(0o755 if f.is_dir() else 0o644)
            compose("run","--rm","-T","--no-deps","-v",str(package)+":/import:ro","managed-v3","import","--source","/import")
            results={}
            for a in initial["assignments"]:
                change="def calculate(x):\n    return x + 1\n" if a["node_id"]=="build" else "def calculate(x):\n    return x * 2\n"
                bundle,head=fixture.result_bundle(local,sprint,a["assignment_id"],change=change,filename="calculation.py")
                target=root/"result.bundle";shutil.copyfile(bundle,target);target.chmod(0o644)
                compose("run","--rm","-T","--no-deps","-v",str(target)+":/result.bundle:ro","managed-v3",
                        "stage-agent-result",project,sprint,a["assignment_id"],"--bundle","/result.bundle")
                w=next(w for w in initial["workspaces"] if w["workspace_id"]==a["workspace_id"])
                results[a["assignment_id"]]={"assignment_id":a["assignment_id"],"status":"DONE",
                    "result":"Synthetic implementation completed","from_commit":a["initial_head_commit"],
                    "git_commit":head,"git_branch":w["assigned_branch"]}
            def status():
                return cli("workflow-status",project,sprint)
            def available():
                state=status()
                if state["merge_gates"] and state["merge_gates"][0]["phase"]=="blocked":
                    raise AssertionError(state["merge_gates"][0])
                try:
                    return client.whoami()
                except ProtocolError as exc:
                    if exc.status in (404,503):
                        return None
                    raise
            rounds=0
            phones=[]
            reviewed_merge=0
            for _ in range(18):
                if status()["merge_gates"] and status()["merge_gates"][0]["phase"]=="dispatched":
                    break
                role=poll(available,timeout=300)
                phone=role["agent"]["phone"]
                aid=role["active_task"]["id"]
                phones.append(phone)
                if phone=="2866":
                    assert status()["merge_gates"][0]["phase"]=="dispatched"
                    break
                # The same launcher calls whoami, acknowledges the assignment,
                # and hands the public card to one external worker. No credential
                # is contained in that card or in the worker's proposal.
                assert "capability" not in role["sequence"]
                if "delivery" in role:
                    assert "receipt" not in role["delivery"]
                role=client.acknowledge(aid)
                assert role["execution_authorized"]
                if role["identity_kind"]=="assignment":
                    answer=client.submit(results[aid])
                    assert answer["status"]=="REVIEWS_PENDING"
                elif role["identity_kind"]=="resolver":
                    assert phone=="2990"
                    data=role["resolver_context"]
                    assert data["round"]==rounds and len(data["files"])==1
                    assert data["files"][0]["path"]=="calculation.py"
                    if rounds==0:
                        assert data["conflict"]
                        code="def calculate(x):\n    return x + 1\n"
                    elif rounds==1:
                        assert data["reason"]=="INTEGRATION_VERIFIER_FAILED"
                        code="def calculate(x):\n    return (x + 1) * 2\n"
                    elif rounds==2:
                        assert data["reason"]=="INTEGRATION_REVIEW_REJECTED"
                        assert "named intermediate" in data["feedback"]
                        code="def calculate(x):\n    intermediate = x + 1\n    return intermediate * 2\n"
                    else:
                        raise AssertionError("unbounded repair loop")
                    answer=client.submit({"assignment_id":aid,"proposal":{"edits":[{"path":"calculation.py","content":code}]}})
                    assert answer["status"]=="PROPOSAL_RECEIVED"
                    rounds+=1
                    # Wait for the controller to consume the proposal; a
                    # repeated 'whoami' before that must return the same role.
                    poll(lambda: (status()["merge_gates"][0].get("ai_request") or {}).get("id")!=aid)
                else:
                    assert role["identity_kind"]=="review"
                    gate=status()["merge_gates"]
                    decision={"assignment_id":aid,"status":"APPROVE"}
                    if gate and gate[0]["phase"]=="reviews_pending":
                        reviewed_merge+=1
                        if rounds==2 and phone=="2892":
                            decision.update(status="REJECT",feedback="use named intermediate")
                    answer=client.submit(decision)
                    assert answer["status"] in ("REVIEW_ACCEPTED","REWORK_ENQUEUED")
            poll(lambda:status()["merge_gates"][0]["phase"]=="dispatched")
            final=status()["merge_gates"][0]
            assert rounds==3 and reviewed_merge==4 and len(final["repair_history"])==2
            assert [row["reason"] for row in final["repair_history"]]==["INTEGRATION_VERIFIER_FAILED","INTEGRATION_REVIEW_REJECTED"]
            assert all(t["status"]=="consumed" for t in status()["tokens"])
            compose("exec","-T","managed-v3","python","-c",
                "import sys; from pathlib import Path; from nginx_qa.managed_v3_publication import bundle_repo; "
                "from nginx_qa.managed_git_safety import git; "
                "artifact,head,*parents=sys.argv[1:]; "
                "ctx=bundle_repo(Path('/managed-artifacts')/(artifact+'.bundle'),head=head); "
                "repo,_=ctx.__enter__(); "
                "assert git(repo,'rev-list','--parents','-n','1',head).stdout.decode().split()==[head,*parents]; "
                "assert b'intermediate = x + 1' in git(repo,'show',head+':calculation.py').stdout; "
                "ctx.__exit__(None,None,None)",final["artifact"],final["head"],*final["parents"])
            print(json.dumps({"qualification":"one sequential launcher and phone resolver through NGINX",
                "phones":phones,"external_proposals":rounds,"native_verifier":True,
                "review_repair":True,"final_head":final["head"],"provider_api_calls":0}))
    finally:
        if modified:
            workflow.write_bytes(original)
            if previous is None:
                sessions.unlink(missing_ok=True)
            else:
                sessions.write_bytes(previous)
            compose("restart","managed-v3","managed-v3-agent-api")
        fixture.doCleanups()


if __name__=="__main__":
    main()
