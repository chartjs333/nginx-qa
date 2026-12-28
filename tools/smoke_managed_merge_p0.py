"""Real native resolver/verifier and archive-before-cleanup qualification."""
import json
from pathlib import Path
import shutil
import tempfile
import time

from tests.test_managed_v3_delivery import ManagedWorkflowTests
from tools.smoke_native_managed_pool import compose, force_restart, idle


def poll(fn, timeout=180):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        value=fn()
        if value:
            return value
        time.sleep(2)
    raise AssertionError("P0 qualification timed out")


def cli(*args):
    return json.loads(compose("exec","-T","managed-v3","python","-m","nginx_qa.managed_runtime_v3",*args))


def main():
    idle("slot-a");idle("slot-b")
    fixture=ManagedWorkflowTests()
    fixture.project_id="9104"
    fixture.canonical_remote="example.invalid/acme/9104"
    fixture.setUp()
    try:
        fixture.manifest["git_address"]="https://"+fixture.canonical_remote+".git"
        (fixture.source/"settings.json").write_text('{"left":0,"right":0}\n')
        fixture.git("add","settings.json",cwd=fixture.source)
        fixture.git("commit","-m","base JSON",cwd=fixture.source)
        fixture.git("push",str(fixture.remote),"main",cwd=fixture.source)
        fixture.parallel_graph()
        store,sprint,initial=fixture.migrate()
        project=fixture.project_id
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);root.chmod(0o755)
            package=root/"package"
            shutil.copytree(fixture.base/"package",package)
            for f in [package,*package.rglob("*")]:
                f.chmod(0o755 if f.is_dir() else 0o644)
            compose("run","--rm","-T","--no-deps","-v",str(package)+":/import:ro",
                    "managed-v3","import","--source","/import")
            def status():
                return cli("workflow-status",project,sprint)
            for a in initial["assignments"]:
                bundle,_=fixture.result_bundle(store,sprint,a["assignment_id"],change=('{"left":1,"right":0}\n' if a["node_id"]=="build" else '{"left":0,"right":2}\n'),filename="settings.json")
                target=root/"result.bundle";shutil.copyfile(bundle,target);target.chmod(0o644)
                compose("run","--rm","-T","--no-deps","-v",str(target)+":/result.bundle:ro",
                        "managed-v3","submit-result",project,sprint,a["assignment_id"],"DONE","--bundle","/result.bundle")
                for r in status()["active_reviews"]:
                    cli("submit-review",project,sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
            def pending():
                s=status()
                if s["merge_gates"] and s["merge_gates"][0]["phase"]=="reviews_pending":
                    return s
                if s["merge_gates"] and s["merge_gates"][0]["phase"]=="blocked":
                    raise AssertionError(s["merge_gates"])
            pending_state=poll(pending)
            gate=pending_state["merge_gates"][0]
            assert gate["resolution_generation"]!=gate["verification_generation"]
            assert len(pending_state["active_reviews"])==2
            assert all(t["status"]=="available" for t in pending_state["tokens"])
            for index,r in enumerate(pending_state["active_reviews"]):
                cli("submit-review",project,sprint,r["assignment_id"],r["reviewer_id"],"APPROVE")
                if index==0:
                    assert status()["merge_gates"][0]["phase"]=="reviews_pending"
            poll(lambda:status()["merge_gates"][0]["phase"]=="dispatched")
            s=status();assert all(t["status"]=="consumed" for t in s["tokens"])
            execution=cli("status",project,sprint)["execution"]
            for generation in (gate["resolution_generation"],gate["verification_generation"]):
                receipt=next(a for a in execution if a["generation"]==generation)
                assert receipt["phase"]=="completed",receipt
                slot=receipt["snapshot"]["slot"]
                def collected():
                    return compose("exec","-T","managed-v3-gc","python","-c",
                        "from pathlib import Path; import sys; s,g=sys.argv[1:]; "
                        "print('yes' if (Path('/gc-results')/s/(g+'.collected')).is_file() "
                        "and not (Path('/gc-work')/s/g).exists() "
                        "and not (Path('/gc-results')/s/(g+'.bundle')).exists() else 'no')",slot,generation)=="yes"
                poll(collected)
                force_restart("executor-"+slot[-1])
                poll(collected)
            assert compose("exec","-T","managed-v3","git","bundle","list-heads",
                "/managed-artifacts/"+gate["artifact"]+".bundle").split()[0]==gate["head"]
            print("Real merge resolver/verifier, independent quorum, archived result and restart-safe GC verified")
    finally:
        fixture.tearDown()


if __name__=="__main__":
    main()
