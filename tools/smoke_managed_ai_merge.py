"""Full real server qualification of complex-code proposal and repair loop."""
import json
from pathlib import Path
import shutil
import tempfile

from tests.test_managed_v3_delivery import ManagedWorkflowTests
from tools.smoke_managed_merge_p0 import cli, poll
from tools.smoke_native_managed_pool import compose, idle


def main():
    idle("slot-a"); idle("slot-b")
    fixture=ManagedWorkflowTests()
    fixture.project_id="9105"
    fixture.canonical_remote="example.invalid/acme/9105"
    fixture.setUp()
    try:
        fixture.manifest["git_address"]="https://"+fixture.canonical_remote+".git"
        (fixture.source/"calculation.py").write_text("def calculate(x):\n    return x\n")
        fixture.git("add","calculation.py",cwd=fixture.source)
        fixture.git("commit","-m","base calculation",cwd=fixture.source)
        fixture.git("push",str(fixture.remote),"main",cwd=fixture.source)
        fixture.parallel_graph()
        store,sprint,initial=fixture.migrate()
        project=fixture.project_id
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);root.chmod(0o755)
            package=root/"package";shutil.copytree(fixture.base/"package",package)
            for f in [package,*package.rglob("*")]:
                f.chmod(0o755 if f.is_dir() else 0o644)
            compose("run","--rm","-T","--no-deps","-v",str(package)+":/import:ro","managed-v3","import","--source","/import")
            def status():
                return cli("workflow-status",project,sprint)
            for a in initial["assignments"]:
                change="def calculate(x):\n    return x + 1\n" if a["node_id"]=="build" else "def calculate(x):\n    return x * 2\n"
                bundle,_=fixture.result_bundle(store,sprint,a["assignment_id"],change=change,filename="calculation.py")
                target=root/"result.bundle";shutil.copyfile(bundle,target);target.chmod(0o644)
                compose("run","--rm","-T","--no-deps","-v",str(target)+":/result.bundle:ro",
                    "managed-v3","submit-result",project,sprint,a["assignment_id"],"DONE","--bundle","/result.bundle")
                for r in status()["active_reviews"]:
                    cli("submit-review",project,sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
            def reviews(round_):
                state=status()
                if state["merge_gates"]:
                    gate=state["merge_gates"][0]
                    if gate["phase"]=="blocked":
                        raise AssertionError(gate)
                    if gate["phase"]=="reviews_pending" and gate.get("repair_cycle")==round_:
                        assert len(state["active_reviews"])==2
                        assert all(t["status"]=="available" for t in state["tokens"])
                        return state
            first=poll(lambda:reviews(1),timeout=300)
            gate=first["merge_gates"][0]
            assert len(gate["repair_history"])==1 and gate["repair_history"][0]["reason"]=="INTEGRATION_VERIFIER_FAILED",gate
            a,b=first["active_reviews"]
            cli("submit-review",project,sprint,a["assignment_id"],a["reviewer_id"],"APPROVE")
            compose("exec","-T","managed-v3","python","-c","from pathlib import Path; Path('/tmp/ai-feedback').write_text('use named intermediate')")
            cli("submit-review",project,sprint,b["assignment_id"],b["reviewer_id"],"REJECT","--feedback-file","/tmp/ai-feedback")
            second=poll(lambda:reviews(2),timeout=300)
            final=second["merge_gates"][0]
            assert final["head"]!=gate["head"] and final["verification_generation"]!=gate["verification_generation"]
            assert len(final["ai_proposals"])==3 and len(final["repair_history"])==2
            for r in second["active_reviews"]:
                cli("submit-review",project,sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
            poll(lambda:status()["merge_gates"][0]["phase"]=="dispatched")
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
            failed_gen=final["repair_history"][0]["failed_generation"]
            receipt=next(a for a in cli("status",project,sprint)["execution"] if a["generation"]==failed_gen)
            assert receipt["phase"]=="failed"
            slot=receipt["snapshot"]["slot"]
            poll(lambda:compose("exec","-T","managed-v3-gc","python","-c",
                "from pathlib import Path; import sys; s,g=sys.argv[1:]; "
                "print('yes' if (Path('/gc-results')/s/(g+'.collected')).is_file() "
                "and not (Path('/gc-work')/s/g).exists() else 'no')",slot,failed_gen)=="yes")
            poll(lambda:compose("exec","-T","managed-v3-ai","python","-c",
                "from pathlib import Path; print('yes' if not list(Path('/ai-outbox').glob('*.json')) and not list(Path('/ai-outbox').glob('*.claim')) else 'no')")=="yes")
            print(json.dumps({"qualification":"AI HTTP fixture and real native verifier","model_calls":3,
                "native_failure_repaired":True,"review_rejection_repaired":True,"final_head":final["head"],
                "two_new_reviews":True,"spool_collected":True}))
    finally:
        fixture.doCleanups()


if __name__=="__main__":
    main()
