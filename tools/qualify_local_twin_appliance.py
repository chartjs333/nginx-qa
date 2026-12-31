"""Real disposable Docker + PostgreSQL + Chromium qualification, not a mock."""
import argparse
from collections import Counter
import re
import hashlib
import json
from pathlib import Path
import tempfile
import subprocess
import tarfile
import time
import urllib.request

from nginx_qa.temporal_twin import digest, TwinError
from nginx_qa.temporal_twin_client import Client
from nginx_qa.temporal_twin_llm_limits import REVIEW_CALL_SECONDS, REVIEW_STAGE_SECONDS, safe_transport_failure
from nginx_qa.temporal_twin_game import Game
from tools.local_temporal_twin import init_game, game_store, TWIN, MODELS, MODEL_REASONS, MODEL_REVIEW_CONTRACT, COUPLED_REVIEW_CONTRACT
from tools.local_twin_launcher import Launcher, DEFAULT, ROOT, ROLES

def file_hashes(root):
    return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in root.iterdir() if p.is_file()}

def runtime_details(base):
    with urllib.request.urlopen(base+"/local-runtime/status",timeout=5) as response:
        status=json.load(response)
    code=status.get("last_error")
    role=status.get("active_model_role")
    elapsed=status.get("model_call_seconds")
    return {"last_error":code if isinstance(code,str) and re.fullmatch(r"[A-Z0-9_]{3,100}",code) else None,
            "active_model_role":role if role in ("build","review-a","review-b") else None,
            "model_call_seconds":elapsed if type(elapsed) is int and 0<=elapsed<=86400 else None,
            "last_transport_failure":safe_transport_failure(status.get("last_transport_failure"))}


def runtime_status(base):
    return runtime_details(base)["last_error"]


def review_timeout_extension(mode, status, extended):
    """At most one bounded grace interval for an actual in-flight model call."""
    return REVIEW_CALL_SECONDS if mode=="llm" and not extended and status.get("active_model_role") in ("build","review-a","review-b") else 0


def safe_receipt_summary(rows):
    """Only fixed enums and SHA-256 values may leave the disposable appliance."""
    def checked_hash(value):
        assert isinstance(value,str) and re.fullmatch(r"[0-9a-f]{64}",value)
        return value
    result=[]
    for row in rows:
        role=row["binding"]["role"]
        receipt=row["receipt"]
        mode,decision=receipt["mode"],receipt["decision"]
        assert role in ("build","review-a","review-b")
        assert mode in ("reference","llm") and decision in ("APPROVE","REJECT")
        item={"role":role,"mode":mode,"decision":decision}
        if mode=="llm":
            assert receipt["model"] in MODELS
            item.update(model=receipt["model"],response_sha256=checked_hash(receipt["response_sha256"]))
            assert receipt["reason"] in MODEL_REASONS and receipt["contract"] in (MODEL_REVIEW_CONTRACT,COUPLED_REVIEW_CONTRACT)
            assert (decision=="APPROVE")== (receipt["reason"]=="CONSISTENT")
            item.update(reason=receipt["reason"],contract=receipt["contract"],
                        request_sha256=checked_hash(receipt["request_sha256"]))
        result.append(item)
    return sorted(result,key=lambda item:(item["role"],item.get("request_sha256","")))


def collect_receipts(launcher):
    raw=launcher.run("exec","-T","runtime","python","-c",
        "import json,pathlib; print(json.dumps([json.loads(p.read_text()) for p in pathlib.Path('/local-twin/decisions').glob('*.json') if not p.name.endswith(('-mode.json','-author.json'))]))",
        capture_output=True,text=True).stdout
    return safe_receipt_summary(json.loads(raw))


def crash_runtime_and_wait(launcher,base):
    """Kill the real process rather than intentionally stopping its container."""
    cid=launcher.run("ps","-q","runtime",capture_output=True,text=True).stdout.strip()
    assert re.fullmatch(r"[0-9a-f]{12,64}",cid)
    def restarts():
        return int(launcher.runner(["docker","inspect","--format","{{.RestartCount}}",cid],
                                   check=True,capture_output=True,text=True).stdout)
    count=restarts()
    # init:true makes the Runtime's main Python process a child of PID 1.
    # The disposable test kills only that exact argv, not the Docker daemon.
    code=r"""import os,pathlib,signal
matches=[]
for p in pathlib.Path('/proc').iterdir():
    if not p.name.isdigit():continue
    try:args=(p/'cmdline').read_bytes().split(b'\0')
    except (OSError,PermissionError):continue
    if args[1:4]==[b'-m',b'tools.local_temporal_twin',b'serve']:matches.append(int(p.name))
assert len(matches)==1
os.kill(matches[0],signal.SIGKILL)
"""
    try:launcher.run("exec","-T","runtime","python","-c",code)
    except subprocess.CalledProcessError:pass
    deadline=time.monotonic()+120
    while time.monotonic()<deadline:
        try:
            if restarts()>count:
                with urllib.request.urlopen(base+"/healthz",timeout=5) as result:
                    assert result.status==200
                    return True
        except (OSError,ValueError,subprocess.CalledProcessError):pass
        time.sleep(1)
    raise RuntimeError("Runtime process did not automatically recover")


def qualify(root, report, mode, stages, models=None):
    from playwright.sync_api import sync_playwright, expect
    source=root/"source";init_game(source)
    game=Game(game_store(source))
    origin=game.store.head(TWIN,"actual")["id"]
    pending=game.propose_development(TWIN,"player",{"request_id":"existing-pending","base":origin})
    before=file_hashes(source)
    home=root/"settings";home.mkdir(mode=0o700)
    models=models or {r:DEFAULT for r in ROLES}
    if set(models)!=set(ROLES) or not all(m in MODELS for m in models.values()):
        raise ValueError("Qualification model configuration must use approved role models")
    launcher=Launcher(ROOT,home,{"mode":mode,"port":18085,"models":models})
    if launcher.installed():
        raise RuntimeError("Qualification requires an unused disposable Compose project.")
    results=[]
    prefix="/v1/twins/"+TWIN
    base="http://127.0.0.1:18085"
    player=Client(base,home/"player.token",allow_plaintext=True)
    admin=Client(base,source/"admin.token",allow_plaintext=True)
    last_error=None
    last_status={}
    crash_checked=False
    restore_checked=False
    author_result=None
    restored=None
    try:
        launcher.start(source,build=True)
        assert file_hashes(source)==before
        assert (home/"player.token").read_bytes().strip()==(source/"player.token").read_bytes().strip()
        assert player.call("GET",prefix+"/game/development/"+origin)["next"]["scenario"]==pending["id"]
        with sync_playwright() as browser:
            chromium=browser.chromium.launch()
            page=chromium.new_page(viewport={"width":1366,"height":900})
            page.goto(base+"/game")
            page.locator("#token").fill((home/"player.token").read_text())
            page.locator("#login form button").click()
            expect(page.locator("#workspace")).to_be_visible(timeout=30000)
            expect(page.locator("#local-runtime-status")).to_contain_text("Локальная LLM" if mode=="llm" else "без LLM")
            page.locator("#open-development").click()
            current=origin
            for step in range(stages):
                if step:
                    page.locator("#development-next").click()
                if step==1:
                    # At the second proposal, exercise actual process loss and
                    # Docker restart without touching PostgreSQL or its volume.
                    # The proposal must remain in the same immutable lineage.
                    submitted_deadline=time.monotonic()+30
                    while player.call("GET",prefix+"/game/development/"+current)["next"]["status"]=="ready":
                        if time.monotonic()>submitted_deadline:raise RuntimeError("Proposal not persisted before crash")
                        time.sleep(.2)
                    crash_checked=crash_runtime_and_wait(launcher,base)
                deadline=time.monotonic()+(REVIEW_STAGE_SECONDS if mode=="llm" else 150)
                extended=False
                while True:
                    info=player.call("GET",prefix+"/game/development/"+current)
                    nxt=info["next"]
                    if nxt["status"]=="applied":break
                    if nxt["status"]=="blocked":raise RuntimeError("Native scenario blocked: "+str(nxt["error"]))
                    last_status=runtime_details(base)
                    last_error=last_status["last_error"]
                    # Builder refusal is a durable decision; waiting cannot
                    # turn it into an approval. Preserve the failure evidence.
                    if last_error=="LOCAL_BUILDER_DECLINED":
                        raise RuntimeError("Model declined the builder task")
                    if time.monotonic()>=deadline:
                        grace=review_timeout_extension(mode,last_status,extended)
                        if not grace:
                            raise RuntimeError("Stage timed out: "+str(nxt["status"])+" "+str(last_status))
                        deadline+=grace
                        extended=True
                    time.sleep(1)
                result=nxt["result"]
                proof=admin.call("GET",prefix+"/game/artifacts/"+result["proof"])
                assert digest(proof)==result["proof"]
                assert proof["reviewers"]==["reviewer-a","reviewer-b"]
                assert len(proof["commit"])==40 and len(proof["bundle"])==64
                current=result["snapshot"]
                physiology=player.call("GET",prefix+"/game/snapshots/"+current)["physiology"]
                assert physiology["model"]=="physiology-coupled-v3" and physiology["validated"] is False
                assert all(node["quantities"] for node in physiology["nodes"].values())
                report_hash=digest({k:v for k,v in physiology.items() if k!="provenance"})
                assert proof["marker"]["physiology_challenge"]["report_sha256"]==report_hash
                ledger=physiology["coupled_contract"]
                assert ledger["calibrated"] is False
                assert all(a+b+c==d+e+f and c==d for a,b,c,d,e,f in ledger["totals"].values())
                assert ledger["routes"] or physiology["stage"]=="division"
                if "heart" in physiology["nodes"]:
                    controls=physiology["nodes"]["heart"]["coupled_proof"]["controls"]
                    assert controls["pump"]==controls["fetal_bypass"]+controls["pulmonary_flow"]
                page.locator("#refresh").click()
                expect(page.locator("#status")).to_have_text("Состояние обновлено.",timeout=30000)
                expect(page.locator("#development-status")).to_contain_text("Этап проверен и сохранён",timeout=30000)
                page.locator("#development-next").click()
                next_label=nxt["title"]
                expect(page.locator("#development-current")).to_have_text(next_label,timeout=30000)
                expect(page.locator("#status")).to_have_text("Открыт проверенный этап.",timeout=30000)
                results.append({"stage":nxt["id"],"snapshot":current,"proof":result["proof"],"reviewers":proof["reviewers"],
                                "physiology_model":physiology["model"],"physiology_sha256":report_hash,
                                "coupled_balances_checked":True})
                if step==0:
                    page.screenshot(path=str(report/"first-stage.png"))
            page.screenshot(path=str(report/"last-stage.png"))
            if mode=="llm" and stages==9:
                original=player.call("GET",prefix+"/game/snapshots/"+current)
                node=next(ident for ident,n in original["graph"]["nodes"].items() if n["module"]=="heart")
                page.locator('[data-view="organism"]').click()
                page.locator("#organ-grid").get_by_text(node,exact=True).click()
                expect(page.locator("#ai-author")).to_be_visible(timeout=30000)
                with page.expect_response(lambda response:response.url.endswith("/local-runtime/author"),timeout=240000) as pending_response:
                    page.locator("#ai-author").click()
                response=pending_response.value
                assert response.ok
                answer=response.json();receipt=answer["receipt"]
                assert receipt["model"]==models["BUILD"] and receipt["contract"]=="synthetic-author-v1"
                assert all(re.fullmatch(r"[0-9a-f]{64}",receipt[k]) for k in ("request_sha256","response_sha256"))
                assert answer["node"]==node and len(answer["patch"])==1
                prop,value=next(iter(answer["patch"].items()))
                assert prop in ("level","gain") and 0<abs(value-original["graph"]["nodes"][node]["params"][prop])<=.10000001
                deadline=time.monotonic()+REVIEW_STAGE_SECONDS
                extended=False
                while True:
                    rows=player.call("GET",prefix+"/game/scenarios")
                    row=next(r for r in rows if r["id"]==answer["scenario"])
                    if row["status"]=="applied":break
                    if row["status"]=="blocked":raise RuntimeError("Authored scenario blocked")
                    last_status=runtime_details(base)
                    last_error=last_status["last_error"]
                    if last_error=="LOCAL_BUILDER_DECLINED":
                        raise RuntimeError("Authored scenario builder declined")
                    if time.monotonic()>=deadline:
                        grace=review_timeout_extension(mode,last_status,extended)
                        if not grace:
                            raise RuntimeError("Authored scenario not applied: "+str(last_status))
                        deadline+=grace
                        extended=True
                    time.sleep(1)
                result=row["result"];proof=admin.call("GET",prefix+"/game/artifacts/"+result["proof"])
                assert digest(proof)==result["proof"] and proof["reviewers"]==["reviewer-a","reviewer-b"]
                revised=player.call("GET",prefix+"/game/snapshots/"+result["snapshot"])
                expected=json.loads(json.dumps(original["graph"]))
                expected["nodes"][node]["params"][prop]=value
                assert revised["graph"]==expected
                assert revised["physiology"]!=original["physiology"]
                assert player.call("GET",prefix+"/game/snapshots/"+current)==original
                current=result["snapshot"]
                author_result={"scenario":answer["scenario"],"snapshot":current,"proof":result["proof"],
                               "reviewers":proof["reviewers"],"receipt":receipt,"node":node,"patch":answer["patch"]}
            chromium.close()
        assert admin.call("GET",prefix+"/branches/actual/head")["id"]==origin
        assert len(player.call("GET",prefix+"/game/development/"+current)["lineage"])==stages+1
        try:player.call("GET",prefix+"/game/artifacts/"+results[-1]["proof"])
        except TwinError as exc:assert exc.status==403
        else:raise RuntimeError("Player accessed the operator proof")
        # Recover with the same token and verified artifacts after stop/restart.
        launcher.stop()
        launcher.start(build=False)
        assert len(player.call("GET",prefix+"/game/development/"+current)["lineage"])==stages+1
        backup=root/"backup.tar.gz";launcher.backup(backup)
        with tarfile.open(backup,"r:gz") as t:
            names=set(t.getnames())
            assert {"managed-postgres.dump","game/authority.sqlite","config/dsn","tasks.git"}<=names
            assert any(n.endswith(".bundle") for n in names)
        assert file_hashes(source)==before
        assert len(player.call("GET",prefix+"/game/development/"+current)["lineage"])==stages+1
        # Verify actual model call receipts, not merely the selector.
        receipts=collect_receipts(launcher)
        total=stages+int(author_result is not None)
        assert Counter(r["role"] for r in receipts)=={r:total for r in ("build","review-a","review-b")}
        assert all(r["mode"]==mode and r["decision"]=="APPROVE" for r in receipts)
        if mode=="llm":
            assert all(r["contract"]==COUPLED_REVIEW_CONTRACT for r in receipts)
            assert all(r["model"]==models[r["role"].upper().replace("-","_")] for r in receipts)
            assert len({r["request_sha256"] for r in receipts})==3*total
        # Reopen the full archive in an empty isolated PostgreSQL/data instance.
        launcher.stop()
        restore_home=root/"restored-settings";restore_home.mkdir(mode=0o700)
        restored=Launcher(ROOT,restore_home,{"mode":mode,"port":18086,"models":models},
                          project="nginxqa-twin-local-ci-restore")
        restored.restore(backup,confirm_empty=True,build=False)
        assert (restore_home/"player.token").read_bytes().strip()==(home/"player.token").read_bytes().strip()
        restored_admin=Client("http://127.0.0.1:18086",source/"admin.token",allow_plaintext=True)
        restored_player=Client("http://127.0.0.1:18086",restore_home/"player.token",allow_plaintext=True)
        assert restored_admin.call("GET",prefix+"/branches/actual/head")["id"]==origin
        assert len(restored_player.call("GET",prefix+"/game/development/"+current)["lineage"])==stages+1
        for result in results+([author_result] if author_result else []):
            proof=restored_admin.call("GET",prefix+"/game/artifacts/"+result["proof"])
            assert digest(proof)==result["proof"]
        assert collect_receipts(restored)==receipts
        restore_checked=True
        (report/"qualification.json").write_text(json.dumps({"mode":mode,"configured_models":models if mode=="llm" else {},"stages":results,"backup_checked":True,
          "restart_checked":True,"crash_checked":crash_checked,"restore_checked":restore_checked,
          "source_unchanged":True,"roles":sorted({r["role"] for r in receipts}),
          "decision_receipts":len(receipts),"decisions":receipts,"authored_correction":author_result},indent=2))
    except Exception:
        # A red CI gate still needs proof (only enums, hashes, and completed
        # transition count, never raw model output, tokens, source DB or backup).
        failure={"mode":mode,"configured_models":models if mode=="llm" else {},
                 "completed_stages":len(results),"last_error":last_error,"runtime_status":last_status,
                 "crash_checked":crash_checked,"restore_checked":restore_checked}
        try:
            failure["decisions"]=receipts if "receipts" in locals() else collect_receipts(launcher)
        except Exception:
            failure["decision_evidence_unavailable"]=True
        (report/"failure.json").write_text(json.dumps(failure,indent=2))
        raise
    finally:
        if restored is not None:restored.stop()
        launcher.stop()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--confirm-disposable",action="store_true",required=True)
    p.add_argument("--mode",choices=("reference","llm"),default="reference")
    p.add_argument("--stages",type=int,choices=range(1,10),default=9)
    p.add_argument("--report",type=Path,required=True)
    p.add_argument("--model",choices=sorted(MODELS),default=DEFAULT,
                   help="Use an approved model for all three separate role calls")
    for role in ROLES:
        p.add_argument("--"+role.lower().replace("_","-")+"-model",choices=sorted(MODELS),
                       help="Override the model for this individual role")
    a=p.parse_args()
    models={role:getattr(a,role.lower()+"_model") or a.model for role in ROLES}
    a.report.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="qa-appliance-") as t:
        qualify(Path(t).resolve(),a.report.resolve(),a.mode,a.stages,models)

if __name__=="__main__":main()
