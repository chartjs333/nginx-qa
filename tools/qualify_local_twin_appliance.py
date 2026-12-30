"""Real disposable Docker + PostgreSQL + Chromium qualification, not a mock."""
import argparse
from collections import Counter
import re
import hashlib
import json
from pathlib import Path
import tempfile
import tarfile
import time
import urllib.request

from nginx_qa.temporal_twin import digest, TwinError
from nginx_qa.temporal_twin_client import Client
from nginx_qa.temporal_twin_game import Game
from tools.local_temporal_twin import init_game, game_store, TWIN, MODELS, MODEL_REASONS, MODEL_REVIEW_CONTRACT
from tools.local_twin_launcher import Launcher, DEFAULT, ROOT, ROLES

def file_hashes(root):
    return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in root.iterdir() if p.is_file()}

def runtime_status(base):
    with urllib.request.urlopen(base+"/local-runtime/status",timeout=5) as response:
        status=json.load(response)
    code=status.get("last_error")
    return code if isinstance(code,str) and re.fullmatch(r"[A-Z0-9_]{3,100}",code) else None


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
            assert receipt["reason"] in MODEL_REASONS and receipt["contract"]==MODEL_REVIEW_CONTRACT
            assert (decision=="APPROVE")== (receipt["reason"]=="CONSISTENT")
            item.update(reason=receipt["reason"],contract=receipt["contract"],
                        request_sha256=checked_hash(receipt["request_sha256"]))
        result.append(item)
    return sorted(result,key=lambda item:(item["role"],item.get("request_sha256","")))


def collect_receipts(launcher):
    raw=launcher.run("exec","-T","runtime","python","-c",
        "import json,pathlib; print(json.dumps([json.loads(p.read_text()) for p in pathlib.Path('/local-twin/decisions').glob('*.json') if not p.name.endswith('-mode.json')]))",
        capture_output=True,text=True).stdout
    return safe_receipt_summary(json.loads(raw))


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
                deadline=time.monotonic()+(600 if mode=="llm" else 150)
                while True:
                    info=player.call("GET",prefix+"/game/development/"+current)
                    nxt=info["next"]
                    if nxt["status"]=="applied":break
                    if nxt["status"]=="blocked":raise RuntimeError("Native scenario blocked: "+str(nxt["error"]))
                    last_error=runtime_status(base)
                    # Builder refusal is a durable decision; waiting cannot
                    # turn it into an approval. Preserve the failure evidence.
                    if last_error=="LOCAL_BUILDER_DECLINED":
                        raise RuntimeError("Model declined the builder task")
                    if time.monotonic()>=deadline:
                        raise RuntimeError("Stage timed out: "+str(nxt["status"])+" "+str(last_error))
                    time.sleep(1)
                result=nxt["result"]
                proof=admin.call("GET",prefix+"/game/artifacts/"+result["proof"])
                assert digest(proof)==result["proof"]
                assert proof["reviewers"]==["reviewer-a","reviewer-b"]
                assert len(proof["commit"])==40 and len(proof["bundle"])==64
                current=result["snapshot"]
                page.locator("#refresh").click()
                expect(page.locator("#development-status")).to_contain_text("Этап проверен и сохранён",timeout=30000)
                page.locator("#development-next").click()
                next_label=nxt["title"]
                expect(page.locator("#development-current")).to_have_text(next_label,timeout=30000)
                results.append({"stage":nxt["id"],"snapshot":current,"proof":result["proof"],"reviewers":proof["reviewers"]})
                if step==0:
                    page.screenshot(path=str(report/"first-stage.png"))
            page.screenshot(path=str(report/"last-stage.png"))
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
        assert Counter(r["role"] for r in receipts)=={r:stages for r in ("build","review-a","review-b")}
        assert all(r["mode"]==mode and r["decision"]=="APPROVE" for r in receipts)
        if mode=="llm":
            assert all(r["model"]==models[r["role"].upper().replace("-","_")] for r in receipts)
            assert len({r["request_sha256"] for r in receipts})==3*stages
        (report/"qualification.json").write_text(json.dumps({"mode":mode,"configured_models":models if mode=="llm" else {},"stages":results,"backup_checked":True,
          "restart_checked":True,"source_unchanged":True,"roles":sorted({r["role"] for r in receipts}),
          "decision_receipts":len(receipts),"decisions":receipts},indent=2))
    except Exception:
        # A red CI gate still needs proof (only enums, hashes, and completed
        # transition count, never raw model output, tokens, source DB or backup).
        failure={"mode":mode,"configured_models":models if mode=="llm" else {},
                 "completed_stages":len(results),"last_error":last_error}
        try:
            failure["decisions"]=collect_receipts(launcher)
        except Exception:
            failure["decision_evidence_unavailable"]=True
        (report/"failure.json").write_text(json.dumps(failure,indent=2))
        raise
    finally:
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
