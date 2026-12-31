"""Private single-computer Temporal Twin appliance, not a general Git/LLM runner.

The game keeps its SQLite authority; the existing Managed Runtime uses a
dedicated PostgreSQL authority and a dedicated private bare Git repository.
No production HTTP/SSH transport policy is weakened, and no model output is
executed. All tasks use the native result/review protocol.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid

from nginx_qa.temporal_twin import Store, TwinError, canonical, decode, digest, instant, now, require, sha, exact, key, name
from nginx_qa.temporal_twin_game import Game
from nginx_qa.temporal_twin_http import Policy, create_app, policy_loader
from nginx_qa.temporal_twin_native import TASK, RESULT, PHYSIOLOGY_RESULT, MANIFEST
from nginx_qa.temporal_twin_llm_limits import REVIEW_CALL_SECONDS, review_context, transport_failure
from tools.evaluate_temporal_twin_task import calculate

TWIN = "synthetic-person"
PROJECT = "9002"
REPOSITORY = "evolution"
REMOTE = "twin-local.invalid/synthetic/evolution"
TEMPLATE = "refs/heads/evolution-template"
PHONES = {"build": "2864", "review-a": "2891", "review-b": "2892", "coordinator": "2860"}
DEFAULT_MODEL = "llama3.2:3b"
MODELS = frozenset(("qwen2.5:3b", "qwen2.5-coder:3b", "llama3.2:3b"))
STATE = Path("/local-twin")
PG_SECRET = Path("/postgres-secret/password")
WORKFLOW = {"nodes": {}, "outcomes": {}}
# A conservative UTF-8 byte ceiling below the configured 32K context,
# leaving ample room for the model template and structured output.
MAX_MODEL_REQUEST = 24576
MAX_MODEL_RESPONSE = 1048576
MODEL_REVIEW_CONTRACT = "synthetic-review-v4"
COUPLED_REVIEW_CONTRACT = "synthetic-review-coupled-v1"
MODEL_REASONS = ("CONSISTENT", "STAGE_MISMATCH", "GRAPH_MISMATCH",
                 "CALCULATION_MISMATCH", "SCOPE_MISMATCH", "INSUFFICIENT_EVIDENCE")
PG_SCHEMA = "managed_local_twin"

class LocalError(RuntimeError):
    """Stable non-secret diagnostics."""


def need(condition, code):
    if not condition:
        raise LocalError(code)


def fingerprint(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def read_private(path, limit=1048576):
    need(path.is_file() and not path.is_symlink(), "LOCAL_FILE_MISSING")
    with path.open("rb") as f:
        data = f.read(limit+1)
    need(len(data) <= limit, "LOCAL_FILE_LIMIT")
    return data


def read_json(path):
    return decode(read_private(path))


def make_private_dir(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    need(path.is_dir() and not path.is_symlink() and path.resolve() == path.absolute(),
         "LOCAL_UNSAFE_DIRECTORY")


def private_write(path, data):
    """Exclusive durable writes. Never replace a preexisting secret."""
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(data.encode("utf-8") if isinstance(data, str) else data)
        f.flush()
        os.fsync(f.fileno())


def write_json(path, obj):
    private_write(path, canonical(obj))


def game_store(root):
    identity = read_private(root/"authority-id", 128).decode("ascii").strip()
    return Store(identity=identity, sqlite_path=(root/"authority.sqlite").absolute())


def token_in(root, role):
    need(role in ("player", "source", "admin"), "LOCAL_BAD_TOKEN_ROLE")
    token = read_private(root/(role+".token"), 512).decode("ascii").strip()
    need(re.fullmatch(r"[!-~]{32,512}", token), "LOCAL_BAD_TOKEN")
    return token


def add_role(root, policy, role):
    token = secrets.token_hex(32)
    private_write(root/(role+".token"), token)
    policy["actors"][role] = {"role": role, "twins": [TWIN], "enabled": True,
                              "sha256": fingerprint(token),
                              **({"scope": {"genome": ["progress"]}} if role=="source" else {})}


def init_game(root, source=None):
    """Prepare a new synthetic game or copy an existing local demo read-only.

    Adopt only the known local-demo schema/roles; never replace an existing
    destination or resume an orphaned submitted sprint from another Runtime.
    """
    need(not root.exists() and not root.is_symlink(), "LOCAL_GAME_ALREADY_EXISTS")
    make_private_dir(root)
    if source is None:
        private_write(root/"authority-id", str(uuid.uuid4()))
        store = game_store(root)
        store.initialize()
        (root/"authority.sqlite").chmod(0o600)
        game = Game(store)
        game.initialize()
        store.create(TWIN, "admin", {"request_id":"initial","time":"2000-01-01T00:00:00Z",
             "graph":{"nodes":[{"id":"genome","kind":"organ-model","module":"genome",
                       "params":{"level":0.5,"gain":0.6}}],"edges":[]}})
        policy = {"actors": {}}
        for role in ("player","source","admin"):
            add_role(root, policy, role)
        write_json(root/"policy.json", policy)
        return
    need(source.is_dir() and source.resolve()==source.absolute() and not source.is_symlink(),
         "LOCAL_IMPORT_DIRECTORY_REQUIRED")
    policy = read_json(source/"policy.json")
    Policy(policy)
    need(set(policy["actors"]) in ({"player","source"}, {"player","source","admin"}), "LOCAL_IMPORT_POLICY_UNSUPPORTED")
    for role, info in policy["actors"].items():
        need(info["role"]==role and info["twins"]==[TWIN], "LOCAL_IMPORT_POLICY_UNSUPPORTED")
        token = token_in(source, role)
        need(fingerprint(token)==info["sha256"], "LOCAL_IMPORT_TOKEN_MISMATCH")
        private_write(root/(role+".token"), token)
    private_write(root/"authority-id", read_private(source/"authority-id",128))
    db = source/"authority.sqlite"
    need(db.is_file() and not db.is_symlink(), "LOCAL_IMPORT_DATABASE_MISSING")
    with closing(sqlite3.connect(db.resolve().as_uri()+"?mode=ro", uri=True)) as src, closing(sqlite3.connect(root/"authority.sqlite")) as dest:
        src.backup(dest)
    (root/"authority.sqlite").chmod(0o600)
    store = game_store(root); store.ready()
    game = Game(store); game.ready()
    # Do not adopt an in-flight sprint from an unrelated native authority.
    need(all(r["status"]!="submitted" for r in game.list(TWIN)), "LOCAL_IMPORT_ACTIVE_NATIVE_SPRINT")
    actual = store.head(TWIN, "actual")
    need(actual["mode"]=="observed", "LOCAL_IMPORT_INVALID_TWIN")
    if "admin" not in policy["actors"]:
        add_role(root, policy, "admin")
    write_json(root/"policy.json", policy)


def owner_tree(root, uid, gid):
    if uid is None:
        return
    for directory, dirs, files in os.walk(root, followlinks=False):
        for name in dirs+files:
            p=Path(directory)/name
            need(not p.is_symlink(), "LOCAL_UNSAFE_DIRECTORY")
            os.chown(p, uid, gid)
    os.chown(root, uid, gid)


def prepare(state, pg_secret, source=None, *, uid=None, gid=None):
    """One-time bootstrap; stable tokens and UUID survive every restart.

    Private state is staged and atomically renamed. DB password is written
    once to a separate secret volume; mismatches fail closed.
    """
    make_private_dir(state); make_private_dir(pg_secret.parent)
    need(not (state/RESTORE_MARKER).exists(), "LOCAL_RESTORE_INCOMPLETE")
    # Only postgres and bootstrap mount this separate secret volume.
    pg_secret.parent.chmod(0o755)
    state.chmod(0o700)
    if uid is not None:
        os.chown(state,uid,gid)
    config, game = state/"config", state/"game"
    if config.exists() or game.exists():
        need(config.is_dir() and game.is_dir() and source is None, "LOCAL_ALREADY_INSTALLED_OR_PARTIAL")
        need(not config.is_symlink() and not game.is_symlink(), "LOCAL_UNSAFE_DIRECTORY")
        password = read_private(pg_secret, 128).decode("ascii")
        need(read_private(config/"dsn",512).decode("ascii")==dsn(password), "LOCAL_DB_SECRET_MISMATCH")
        game_store(game).ready()
        Game(game_store(game)).ready()
        Policy(read_json(game/"policy.json"))
        return
    # A failed bootstrap before publishing the state may retain a DB password;
    # reuse it, never rotate a running database credential.
    if pg_secret.exists():
        password=read_private(pg_secret,128).decode("ascii")
    else:
        password=secrets.token_hex(32)
        private_write(pg_secret,password)
        # Separate volume is mounted only by bootstrap and postgres.
        pg_secret.chmod(0o444)
    need(re.fullmatch(r"[0-9a-f]{64}",password), "LOCAL_DB_SECRET_INVALID")
    with tempfile.TemporaryDirectory(prefix="install-",dir=state) as tmp:
        stage=Path(tmp)
        init_game(stage/"game",source)
        conf=stage/"config"; make_private_dir(conf)
        private_write(conf/"dsn",dsn(password))
        private_write(conf/"authority-id",str(uuid.uuid4()))
        private_write(conf/"operator-token",secrets.token_hex(32))
        write_json(conf/"role-tokens.json",{phone:secrets.token_hex(32) for phone in PHONES.values()})
        owner_tree(stage,uid,gid)
        # Atomic individual directory moves; if interrupted between them,
        # subsequent prepare stops for inspection rather than resetting.
        (stage/"game").rename(game)
        conf.rename(config)


def dsn(password):
    need(re.fullmatch(r"[0-9a-f]{64}", password), "LOCAL_DB_SECRET_INVALID")
    return "postgresql://twin:"+password+"@database:5432/twin?sslmode=disable"


def manifest(contract_digest):
    return {"schema_version":1,"sprint_type":"managed_workspace_v1",
            "git_address":"https://"+REMOTE+".git",
            "git":{"source_ref":TEMPLATE,"expected_source_commit":None,
                   "assigned_branch":"agent/local-build","existing_branch_policy":"create"},
            "execution":{"mode":"sequential","start_node":"build","required_approvals":2,
                         "max_rework_cycles":3,
                         "reviewers":[{"id":"reviewer-a","name":"Calculation review","phone":PHONES["review-a"],"git_branch":"review/a"},
                                      {"id":"reviewer-b","name":"Integrity review","phone":PHONES["review-b"],"git_branch":"review/b"}]},
            "nodes":[{"id":"build","agent":{"id":"builder","name":"Physiology builder","phone":PHONES["build"]},
                      "tasks":[{"task_id":"BUILD-1","queue":"worker-all","message":"Calculate the bounded synthetic physiology report from the committed task. Commit the exact task marker and independent report."}],
                      "workspace":{"access":"write"},"transitions":{"DONE":"completed"}},
                     {"id":"continuity","agent":{"id":"coordinator","name":"Coordinator","phone":PHONES["coordinator"]},
                      "tasks":[{"task_id":"COORD-1","queue":"consultant-all","message":"Escalate unsupported recovery to the local operator."}],
                      "workspace":{"access":"read"},"activation_policy":"any_parent",
                      "transitions":{"RESUME":"build","BLOCKED_EXTERNAL":"completed"}},
                     {"id":"completed","type":"terminal","status":"DONE","message":"Completed"}],
            "coordinator":{"node_id":"continuity","routes":{"STOP":"continuity","NEED_DECISION":"continuity"}},
            "files":[{"path":"model-contract.txt","sha256":contract_digest}]}


def commit_env():
    from nginx_qa.managed_git_safety import git_env
    return {**git_env(),"GIT_AUTHOR_NAME":"Local Twin","GIT_AUTHOR_EMAIL":"local@example.invalid",
            "GIT_COMMITTER_NAME":"Local Twin","GIT_COMMITTER_EMAIL":"local@example.invalid",
            "GIT_AUTHOR_DATE":"2000-01-01T00:00:00Z","GIT_COMMITTER_DATE":"2000-01-01T00:00:00Z"}


def add_blob(repo, path, content):
    from nginx_qa.managed_git_safety import git
    temp=repo/"local-blob-input"
    private_write(temp,content)
    try:
        oid=git(repo,"hash-object","-w",str(temp)).stdout.decode("ascii").strip()
        git(repo,"update-index","--add","--cacheinfo","100644,"+oid+","+path)
    finally:
        temp.unlink()


def task_repository(root):
    """Only this generated repo is ever used with explicit local transport."""
    from nginx_qa.managed_git_safety import git, scan_history
    target=root/"tasks.git"
    pin=root/"template-commit"
    if target.exists() or pin.exists():
        need(target.is_dir() and not target.is_symlink() and target.resolve()==target.absolute()
             and pin.is_file() and not pin.is_symlink(), "LOCAL_TEMPLATE_PARTIAL")
        commit=read_private(pin,128).decode("ascii")
        need(git(target,"rev-parse",TEMPLATE).stdout.decode("ascii").strip()==commit,
             "LOCAL_TEMPLATE_MOVED")
        return target,commit
    with tempfile.TemporaryDirectory(prefix="template-",dir=root) as tmp:
        repo=Path(tmp)/"repo.git"; repo.mkdir(mode=0o700)
        git(repo,"init","--bare","--template=","--object-format=sha1")
        git(repo,"read-tree","--empty")
        text=b"Local synthetic model contract. The approved curriculum and reference equations are built into the trusted application.\n"
        add_blob(repo,"model-contract.txt",text)
        add_blob(repo,MANIFEST,canonical(manifest(hashlib.sha256(text).hexdigest())))
        tree=git(repo,"write-tree").stdout.decode("ascii").strip()
        commit=git(repo,"commit-tree",tree,"-m","Local synthetic evolution template",env=commit_env()).stdout.decode("ascii").strip()
        git(repo,"update-ref",TEMPLATE,commit)
        git(repo,"symbolic-ref","HEAD",TEMPLATE)
        need(scan_history(repo,TEMPLATE)["clean"],"LOCAL_TEMPLATE_SECRET_SCAN")
        repo.rename(target)
        private_write(pin,commit)
    return target,commit


def model_config():
    result={role:os.environ.get("TWIN_"+role.upper().replace("-","_")+"_MODEL",DEFAULT_MODEL)
            for role in ("build","review-a","review-b")}
    need(all(v in MODELS for v in result.values()), "LOCAL_UNAPPROVED_MODEL")
    return result


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def model_review_view(task, report):
    """Compare like with like; do not alter the verified task or report.

    The reference report stores nodes by ID and labels each edge by its
    mechanism, unlike the task graph. Project both sides independently into
    common rows. Only these projections are used for graph comparison; exact
    source, digest, calculation and bundle checks remain in the runtime.
    """
    public_task={k:v for k,v in task.items() if k not in ("scenario","request_sha256")}
    if "physiology_challenge" not in task or report is None:
        return {"task":public_task,"reference_report":report}
    graph=task["graph"]
    expected_nodes=sorted([n["id"],n["module"]] for n in graph["nodes"])
    actual_nodes=sorted([ident,n["module"]] for ident,n in report["nodes"].items())
    expected_links=sorted([e["from"],e["to"]] for e in graph["edges"])
    actual_links=sorted([e["from"],e["to"]] for e in report["links"])
    # The versioned large generic-graph report explicitly omits duplicate
    # edge annotations. Its original graph is still verified in Git.
    link_scope=report.get("link_scope","complete")
    if link_scope=="omitted-large-generic-graph":
        expected_report_links=[]
    else:
        expected_report_links=expected_links
    challenge=task["physiology_challenge"]
    def compare(expected,actual):
        return {"expected":expected,"reported":actual,"equal":expected==actual}
    comparison={
        "stage":compare(challenge["stage"],report["stage"]),
        "profile":compare(challenge["profile"],report["profile"]),
        "model":compare(challenge["model"],report["model"]),
        "nodes_id_and_module":compare(expected_nodes,actual_nodes),
        "directed_link_endpoints":compare(expected_report_links,actual_links),
        "link_scope":link_scope,
        "task_link_count":len(expected_links),
    }
    details={k:v for k,v in report.items() if k not in ("nodes","links")}
    details["node_details"]=[{"id":ident,**n} for ident,n in sorted(report["nodes"].items())]
    details["link_mechanisms"]=[[e["from"],e["to"],e["mechanism"]] for e in report["links"]]
    if report["model"]=="physiology-coupled-v3":
        # Preserve quantities, units, formulas, ledger and evidence IDs;
        # encode quantity rows compactly, without repeating JSON field names.
        # Endpoint rows already carry the complete graph independently twice.
        # Keep the actual typed resource routes, not a third copy of generic
        # edge labels that are not used by the coupled solver.
        details.pop("link_mechanisms")
        details["link_annotation_scope"]="endpoint comparison above; typed routes in coupled_contract"
        if len(details["node_details"])>8:
            # The source IDs and typed routes are retained. Long descriptive
            # labels are UI metadata, not an independent numeric check.
            details["mechanism_label_scope"]="source IDs retained; descriptive labels not repeated"
            details["node_details"]=[{k:v for k,v in n.items() if k!="mechanism"} for n in details["node_details"]]
        details["quantity_row_fields"]=["name","value","unit","formula"]
        details["node_details"]=[{**{k:v for k,v in n.items() if k != "quantities"},
                                  "quantities":[[k,v["value"],v["unit"],v["formula"]] for k,v in sorted(n["quantities"].items())]}
                                 for n in details["node_details"]]
    context={k:v for k,v in public_task.items() if k not in ("graph","physiology_challenge")}
    return {"task":context,"comparison":comparison,"reference_report":details}


class DecisionEngine:
    """Bounded local LLM decision; no arbitrary commands, tools or authority.

    A model may refuse a verified reference result, but it cannot make an
    invalid calculation acceptable. Distinct roles get separate requests.
    The default same local model is not evidence of independent LLMs.
    """
    def __init__(self, mode, models=None, *, opener=None):
        need(mode in ("reference","llm"),"LOCAL_INVALID_MODE")
        self.mode=mode
        self.models=models or model_config()
        need(set(self.models)=={"build","review-a","review-b"} and all(v in MODELS for v in self.models.values()),
             "LOCAL_UNAPPROVED_MODEL")
        self.opener=opener or urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
        self.active_review=None
        self.last_transport_failure=None

    def decide(self, role, task, report):
        need(role in self.models,"LOCAL_INVALID_ROLE")
        if self.mode=="reference":
            return {"decision":"APPROVE","mode":"reference","model":None,"response_sha256":None}
        # Only the already verified synthetic task/report go to the isolated
        # model. Never send scenario identifiers, policy, credentials, paths,
        # Git history, patient observations or provider-supplied instructions.
        checks={
            "build":"Check that the reference report fulfils the task's requested stage and scope.",
            "review-a":"Check numerical equations, units and conservation when the task requests the adult reference lab. For development-reference-lab, check bounded dimensionless teaching indices; mechanism-only is the legacy scope.",
            "review-b":"Check stage, module IDs, link endpoints and educational scope against the task graph."}
        schema={"type":"object","properties":{
                    "decision":{"type":"string","enum":["APPROVE","REJECT"]},
                    "reason":{"type":"string","enum":list(MODEL_REASONS)}},
                "required":["decision","reason"],"additionalProperties":False}
        # The runtime has already compared the exact committed task and
        # recomputed the reference challenge. The model reviews consistency,
        # not clinical validity, and retains the right to reject.
        system=(
            "Review a fictional educational simulation, not a real person. "
            "Use the comparison table: each expected and reported value is derived independently, "
            "and equal states their exact equality. Node rows are [id,module]; link rows are [from,to]. "
            "Link mechanism names annotate edges, not extra edges. A large generic graph may omit "
            "duplicated edge annotations in the report; link_scope explains that case. "
            "GRAPH_MISMATCH means unequal node rows or unequal required link endpoint rows, "
            "not differences in annotation labels. "
            "validated=false and patient_specific=false are correct safety labels. "
            "Mechanism-only scope: profile=null and empty quantities are expected; "
            "development-reference-lab scope: profile=null and dimensionless indices are expected. Before birth air ventilation index is zero. "
            "adult-reference-lab scope: check fictional input arithmetic, not clinical ranges. "
            "An older task without physiology_challenge intentionally has no report. "
            +checks[role]+" Review the supplied facts and mechanism details. "
            "APPROVE with CONSISTENT when your assigned checks pass; REJECT with a matching reason "
            "if they fail or you lack evidence. Do not approve automatically. "
            "Approval is only synthetic contract consistency, never medical validity. "
            "Return JSON decision and reason only."

        )
        # Preserve actual UTF-8 labels for the local model, instead of nested
        # JSON escape sequences for each Cyrillic character. Keep byte bounds
        # on the full wire payload, including the prompt and schema.
        coupled = report is not None and report.get("model") == "physiology-coupled-v3"
        if coupled:
            system += (" For coupled-development-lab and coupled-adult-lab, amounts are fictional model units. "
                       "Ledger order is initial, external source, received, sent, external sink, final. "
                       "Initial+source+received=sent+sink+final; full-model received equals sent. "
                       "The adult reference quantities are separate unchanged V1 calculations. "
                       "A fetal shunt does not imply clinical calibration; postnatal fetal_bypass is zero. "
                       "Assess these balances and scope rather than medical values.")
        prompt=json.dumps(model_review_view(task,report),
                          ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)
        payload={"model":self.models[role],"stream":False,"format":schema,
                 "options":{"temperature":0,"num_predict":96,"num_ctx":32768},
                 "messages":[{"role":"system","content":system},{"role":"user","content":prompt}]}
        body=json.dumps(payload,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode("utf-8")
        require(len(body)<=MAX_MODEL_REQUEST,"PAYLOAD_LIMIT",413)
        payload["options"]["num_ctx"]=review_context(len(body))
        body=json.dumps(payload,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode("utf-8")
        require(len(body)<=MAX_MODEL_REQUEST,"PAYLOAD_LIMIT",413)
        request=urllib.request.Request("http://llm:11434/api/chat",data=body,method="POST",headers={"Content-Type":"application/json"})
        started=time.monotonic()
        self.active_review=(role,started)
        try:
            with self.opener.open(request,timeout=REVIEW_CALL_SECONDS) as f:
                raw=f.read(MAX_MODEL_RESPONSE+1)
            self.last_transport_failure=None
            need(len(raw)<=MAX_MODEL_RESPONSE,"LOCAL_LLM_RESPONSE_LIMIT")
            reply=decode(raw,MAX_MODEL_RESPONSE)
            need(isinstance(reply,dict) and reply.get("done") is True and reply.get("model")==self.models[role],
                 "LOCAL_LLM_MODEL_MISMATCH")
            decision=decode(reply["message"]["content"],4096)
            need(isinstance(decision,dict) and set(decision)=={"decision","reason"}
                 and decision["decision"] in ("APPROVE","REJECT") and decision["reason"] in MODEL_REASONS
                 and (decision["decision"]=="APPROVE")==(decision["reason"]=="CONSISTENT"),
                 "LOCAL_LLM_INVALID_DECISION")
        except (urllib.error.URLError,OSError,TimeoutError) as exc:
            self.last_transport_failure=transport_failure(
                exc,time.monotonic()-started,len(body),payload["options"]["num_ctx"])
            raise LocalError("LOCAL_LLM_UNAVAILABLE") from None
        except (TwinError,KeyError,TypeError,ValueError):
            raise LocalError("LOCAL_LLM_INVALID_RESPONSE") from None
        finally:
            self.active_review=None
        return {"decision":decision["decision"],"mode":"llm","model":self.models[role],
                "response_sha256":hashlib.sha256(raw).hexdigest(),"reason":decision["reason"],
                "request_sha256":hashlib.sha256(body).hexdigest(),"contract":COUPLED_REVIEW_CONTRACT if coupled else MODEL_REVIEW_CONTRACT}


def author_candidates(params):
    """A finite, safe design space; the model selects a new synthetic setting."""
    from nginx_qa.temporal_twin_organs import fraction
    choices=[]
    for prop in ("level","gain"):
        old=fraction(params[prop])
        for delta in (-.10,.10):
            new=round(min(1,max(0,old+delta)),9)
            if new!=old:choices.append({prop:new})
    return choices


def model_author(engine, stage, module, params, options):
    need(engine.mode=="llm","LOCAL_AUTHOR_REQUIRES_LLM")
    schema={"type":"object","properties":{"choice":{"type":"integer","enum":list(range(len(options)))}},
            "required":["choice"],"additionalProperties":False}
    body=json.dumps({"model":engine.models["build"],"stream":False,"format":schema,
        "options":{"temperature":0,"num_predict":32,"num_ctx":4096},
        "messages":[{"role":"system","content":"You are a synthetic game model author. Select one safe parameter change to explore the model response. Level and gain are fictional indices, not medical quantities. Do not claim an improvement or issue instructions. Return only the chosen candidate number from the supplied options."},
                    {"role":"user","content":canonical({"stage":stage,"module":module,"current":params,
                        "options":[{"choice":i,"patch":p} for i,p in enumerate(options)]})}]},
        sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    request=urllib.request.Request("http://llm:11434/api/chat",data=body,method="POST",headers={"Content-Type":"application/json"})
    try:
        with engine.opener.open(request,timeout=180) as f:raw=f.read(MAX_MODEL_RESPONSE+1)
        need(len(raw)<=MAX_MODEL_RESPONSE,"LOCAL_LLM_RESPONSE_LIMIT")
        reply=decode(raw,MAX_MODEL_RESPONSE)
        need(reply.get("done") is True and reply.get("model")==engine.models["build"],"LOCAL_LLM_MODEL_MISMATCH")
        decision=decode(reply["message"]["content"],4096)
        need(isinstance(decision,dict) and set(decision)=={"choice"} and type(decision["choice"]) is int
             and 0<=decision["choice"]<len(options),"LOCAL_AUTHOR_INVALID_CHOICE")
    except (urllib.error.URLError,OSError,TimeoutError):
        raise LocalError("LOCAL_LLM_UNAVAILABLE") from None
    except (TwinError,KeyError,TypeError,ValueError,AttributeError):
        raise LocalError("LOCAL_LLM_INVALID_RESPONSE") from None
    return {"choice":decision["choice"],"model":engine.models["build"],"contract":"synthetic-author-v1",
            "request_sha256":hashlib.sha256(body).hexdigest(),"response_sha256":hashlib.sha256(raw).hexdigest()}


def author_correction(runtime, actor, body):
    """Author a player-authorized scenario, never an approval or observation."""
    from nginx_qa.temporal_twin_development import document
    from nginx_qa.temporal_twin_game import MAX_SCENARIOS
    exact(body,("request_id","base","node"))
    request,base,node=key(body["request_id"]),sha(body["base"]),name(body["node"])
    need(runtime.engine.mode=="llm","LOCAL_AUTHOR_REQUIRES_LLM")
    need(runtime.consent(TWIN,actor),"LOCAL_AUTHOR_CONSENT_REQUIRED")
    snap=runtime.game.store.snapshot(TWIN,base)
    stage=runtime.game.development_info(TWIN,base)["current"]
    need(stage is not None and snap["mode"] in ("observed","simulation") and node in snap["graph"]["nodes"],
         "LOCAL_AUTHOR_STAGE_REQUIRED")
    graph=document(snap["graph"])
    target=next(n for n in graph["nodes"] if n["id"]==node)
    options=author_candidates(target["params"])
    binding={"actor_sha256":fingerprint(actor),"base":base,"node":node,"request_sha256":fingerprint(request),
             "model":runtime.engine.models["build"],"options":options}
    path=runtime.audit/(fingerprint(actor+"|author|"+request)+"-author.json")
    if path.exists():
        record=read_json(path)
        need(record["binding"]==binding,"LOCAL_AUTHOR_REQUEST_CONFLICT")
        receipt=record["receipt"]
    else:
        need(len(runtime.game.list(TWIN))<MAX_SCENARIOS and len(list(runtime.audit.glob("*-author.json")))<MAX_SCENARIOS,
             "LOCAL_AUTHOR_QUOTA")
        receipt=model_author(runtime.engine,stage["id"],target["module"],target["params"],options)
        write_json(path,{"binding":binding,"receipt":receipt})
    need(type(receipt["choice"]) is int and 0<=receipt["choice"]<len(options)
         and receipt["model"]==runtime.engine.models["build"],"LOCAL_AUTHOR_INVALID_CHOICE")
    need(runtime.consent(TWIN,actor),"LOCAL_AUTHOR_CONSENT_REQUIRED")
    patch=options[receipt["choice"]]
    target["params"]={**target["params"],**patch}
    # The exact authored proposal is submitted through the existing scenario
    # registry; the native scheduler and both reviews still have to certify it.
    row=runtime.game.propose(TWIN,actor,{"request_id":"ai-"+fingerprint(actor+"|"+request),"base":base,
                 "time":snap["time"],"graph":graph,"parent":snap["change"].get("scenario")})
    return {"scenario":row["id"],"status":row["status"],"node":node,"patch":patch,
            "receipt":receipt}


def check_calculation(task, expected):
    need(canonical(task)==canonical(expected),"LOCAL_TASK_MISMATCH")
    return calculate(task) if "physiology_challenge" in task else None


def verify_candidate(repo, commit, source, expected):
    from nginx_qa.managed_git_safety import git
    from nginx_qa.temporal_twin_native import git_blob
    git(repo,"merge-base","--is-ancestor",source,commit)
    task=decode(git_blob(git,repo,commit,TASK))
    report=check_calculation(task,expected)
    need(canonical(decode(git_blob(git,repo,source,TASK)))==canonical(expected)
         and canonical(decode(git_blob(git,repo,commit,RESULT)))==canonical(expected),
         "LOCAL_RESULT_MISMATCH")
    if report is not None:
        need(canonical(decode(git_blob(git,repo,commit,PHYSIOLOGY_RESULT)))==canonical(report),
             "LOCAL_PHYSIOLOGY_MISMATCH")
    # Only result files may differ: never silently accept arbitrary code.
    changed=git(repo,"diff","--name-only","-z",source,commit).stdout.split(b"\x00")
    allowed={RESULT.encode(),PHYSIOLOGY_RESULT.encode()} if report is not None else {RESULT.encode()}
    need({p for p in changed if p}<=allowed,"LOCAL_UNEXPECTED_RESULT_FILES")
    return task,report


class LocalRuntime:
    def __init__(self, state, engine):
        from nginx_qa.managed_runtime_v3 import RuntimeStore
        from nginx_qa.managed_v3_cluster_db import Authority
        from nginx_qa.managed_v3_agent import AgentProtocol
        from nginx_qa.managed_v3_intake import Intake
        from nginx_qa.temporal_twin_native import NativeBridge, GitTaskPublisher
        self.state,self.engine=state,engine
        self.game=Game(game_store(state/"game")); self.game.ready()
        self.policy=policy_loader(state/"game"/"policy.json")
        self.audit=state/"decisions"; make_private_dir(self.audit)
        config=state/"config"
        authority=Authority({"schema":PG_SCHEMA,"authority":read_private(config/"authority-id",128).decode("ascii"),
                             "dsn_file":str(config/"dsn")})
        self.store=RuntimeStore(state/"runtime",state/"artifacts",cluster=authority,
                                initialize_cluster=not (state/"artifacts"/".cluster-authority").exists())
        self.tokens=read_json(config/"role-tokens.json")
        need(set(self.tokens)==set(PHONES.values()) and all(re.fullmatch(r"[0-9a-f]{64}",v) for v in self.tokens.values()),
             "LOCAL_ROLE_FILE_INVALID")
        self.protocol=AgentProtocol(self.store,{p:fingerprint(v) for p,v in self.tokens.items()}, state/"results")
        repo,commit=task_repository(state)
        policy={"projects":{PROJECT:{"operator_sha256":fingerprint(read_private(config/"operator-token",128).decode("ascii")),
                 "repositories":{REPOSITORY:{"canonical_remote":REMOTE,"transport_url":str(repo)}}}}}
        # Local paths only within the dedicated generated repository; normal
        # Intake/Publisher instances retain their existing secure defaults.
        self.intake=Intake(self.store,policy,state/"intake",WORKFLOW,self.protocol,allow_local_transport=True)
        self.bridge=NativeBridge(self.game,self.intake,GitTaskPublisher(REMOTE,{"url":str(repo),"allow_create":True},
                                 TEMPLATE,commit,scratch=self.store.scratch,allow_local=True),PROJECT,REPOSITORY,self.consent)

    def consent(self,twin,actor):
        info=self.policy().actors.get(actor)
        return bool(info and info["role"]=="player" and info["enabled"] and twin in info["twins"]
                    and ("expires_at" not in info or instant(info["expires_at"])>now()))

    def bind_mode(self, scenario):
        # Immutable per-scenario execution mode. Never fall back from an
        # unavailable LLM into automatic reference approval mid-sprint.
        p=self.audit/(sha(scenario)+"-mode.json")
        obj={"mode":self.engine.mode,"models":self.engine.models if self.engine.mode=="llm" else {}}
        if p.exists():
            need(read_json(p)==obj,"LOCAL_SCENARIO_MODE_CHANGED")
        else:
            write_json(p,obj)

    def choose(self, role, aid, task, report, candidate):
        # Persist only bounded non-secret evidence; safe replay after a crash.
        p=self.audit/(fingerprint(role+"|"+aid)+".json")
        binding={"role":role,"assignment_sha256":fingerprint(aid),"candidate":candidate,
                 "mode":self.engine.mode,"model":self.engine.models[role] if self.engine.mode=="llm" else None}
        if p.exists():
            saved=read_json(p)
            need(saved["binding"]==binding,"LOCAL_DECISION_CONFLICT")
            return saved["receipt"]["decision"]
        receipt=self.engine.decide(role,task,report)
        write_json(p,{"binding":binding,"receipt":receipt})
        return receipt["decision"]

    def claim(self,role,sprint):
        from nginx_qa.managed_continuity import ManagedContinuityError
        token=self.tokens[PHONES[role]]
        query=canonical({"git_address":"https://"+REMOTE+".git","project_id":PROJECT,"lease_seconds":30}).encode()
        try:
            identity=self.protocol.discover(query,token)
            if identity is None:
                return None
            need(identity["project_id"]==PROJECT and identity["sprint_id"]==sprint
                 and identity["agent"]["phone"]==PHONES[role],"LOCAL_ASSIGNMENT_SCOPE_MISMATCH")
            aid=identity["active_task"]["id"]
            if not identity.get("delivery_acknowledged"):
                self.protocol.settle_delivery("ack",canonical({"id":aid,"receipt":identity["delivery"]["receipt"]}).encode(),token)
                identity=self.protocol.discover(query,token)
            need(identity and identity["active_task"]["id"]==aid and identity.get("execution_authorized")
                 and not identity.get("effective_scope"),"LOCAL_ASSIGNMENT_NOT_AUTHORIZED")
            return identity
        except ManagedContinuityError as exc:
            if exc.http_status in (404,409) and getattr(exc,"code","") in ("MANAGED_ASSIGNMENT_NOT_FOUND","V3_DELIVERY_ALREADY_LEASED"):
                return None
            # Some legacy exception forms only expose the error in envelope.
            if exc.http_status==404:
                return None
            raise LocalError("LOCAL_AGENT_PROTOCOL_REJECTED") from None

    def submit(self,role,payload):
        result=self.protocol.submit(PROJECT,PHONES[role],canonical(payload).encode(),self.tokens[PHONES[role]])
        need(result is not None,"LOCAL_RESULT_REJECTED")
        return result

    def build(self,identity,scenario):
        from nginx_qa.managed_v3_agent import stage_agent_result
        from nginx_qa.managed_v3_publication import bundle_repo
        from nginx_qa.managed_git_safety import git
        from nginx_qa.temporal_twin_native import git_blob, marker
        from nginx_qa.managed_runtime_v3 import file_digest
        sprint=identity["sprint_id"]; assignment=identity["assignment"]; aid=assignment["assignment_id"]
        need(identity["assignment_kind"]=="assignment","LOCAL_UNEXPECTED_ASSIGNMENT")
        expected=marker(scenario); source=scenario["binding"]["source_commit"]
        state=self.store.state(PROJECT,sprint)["state"]
        w=next(x for x in state["workspaces"] if x["workspace_id"]==assignment["workspace_id"])
        need(w["artifact"]==identity["workspace"]["artifact"],"LOCAL_WORKSPACE_MISMATCH")
        with self.store.connect() as c:
            staged=c.execute("SELECT artifact,head FROM v3_agent_staged WHERE project=? AND sprint=? AND assignment=?",
                             (PROJECT,sprint,aid)).fetchone()
        if staged:
            bundle=self.store.artifacts/(sha(staged[0])+".bundle")
            need(file_digest(bundle)==staged[0],"LOCAL_STAGED_BUNDLE_MISMATCH")
            with bundle_repo(bundle,head=staged[1],scratch=self.store.scratch) as (repo,commit):
                task,report=verify_candidate(repo,commit,source,expected)
                need(self.choose("build",aid,task,report,digest([task,report]))=="APPROVE","LOCAL_BUILDER_DECLINED")
        else:
            old=self.store.artifacts/(sha(w["artifact"])+".bundle")
            need(file_digest(old)==w["artifact"],"LOCAL_WORKSPACE_MISMATCH")
            with bundle_repo(old,head=w["head"],scratch=self.store.scratch) as (repo,head):
                task=decode(git_blob(git,repo,head,TASK))
                report=check_calculation(task,expected)
                need(self.choose("build",aid,task,report,digest([task,report]))=="APPROVE","LOCAL_BUILDER_DECLINED")
                git(repo,"read-tree",head)
                add_blob(repo,RESULT,canonical(task))
                if report is not None:
                    add_blob(repo,PHYSIOLOGY_RESULT,canonical(report))
                tree=git(repo,"write-tree").stdout.decode("ascii").strip()
                commit=git(repo,"commit-tree",tree,"-p",head,"-m","Local reviewed physiology result",env=commit_env()).stdout.decode("ascii").strip()
                verify_candidate(repo,commit,source,expected)
                git(repo,"update-ref","refs/heads/local-result",commit)
                git(repo,"symbolic-ref","HEAD","refs/heads/local-result")
                bundle=repo/"result.bundle"
                git(repo,"bundle","create",str(bundle),"HEAD")
                stage_agent_result(self.store,PROJECT,sprint,aid,bundle)
        self.submit("build",{"assignment_id":aid,"status":"DONE","result":"Local synthetic physiology calculation",
                    "from_commit":assignment["initial_head_commit"],"git_commit":commit,"git_branch":w["legacy_branch"]})

    def review(self,role,identity,scenario):
        from nginx_qa.managed_v3_workflow import load
        from nginx_qa.managed_v3_publication import bundle_repo
        from nginx_qa.managed_git_safety import GitOperationFailed
        from nginx_qa.managed_runtime_v3 import file_digest
        from nginx_qa.temporal_twin_native import marker
        need(identity["assignment_kind"]=="review","LOCAL_UNEXPECTED_ASSIGNMENT")
        sprint=identity["sprint_id"]; item=identity["assignment"]; aid=item["assignment_id"]
        with self.store.connect() as c:
            _,_,domain=load(c,PROJECT,sprint)
            receipts=[r for r in domain["result_receipts"] if r["result_key"]==item["result_key"]]
            need(len(receipts)==1,"LOCAL_RESULT_RECEIPT_MISSING")
            receipt=receipts[0]
            need(receipt["assignment_id"]==item["source_assignment_id"] and receipt["result_commit"]==item["result_commit"],
                 "LOCAL_RESULT_RECEIPT_MISMATCH")
        bundle=self.store.artifacts/(sha(receipt["artifact"])+".bundle")
        need(file_digest(bundle)==receipt["artifact"],"LOCAL_RESULT_BUNDLE_MISMATCH")
        try:
            with bundle_repo(bundle,head=item["result_commit"],scratch=self.store.scratch) as (repo,commit):
                task,report=verify_candidate(repo,commit,scenario["binding"]["source_commit"],marker(scenario))
        except (TwinError,LocalError,GitOperationFailed,ValueError):
            decision="REJECT"
        else:
            decision=self.choose(role,aid,task,report,receipt["artifact"])
        body={"assignment_id":aid,"status":decision}
        if decision=="REJECT":
            body["feedback"]="Local reviewer rejected the reference calculation or result integrity. Recalculate and verify the exact task."
        self.submit(role,body)

    def step(self):
        from nginx_qa.managed_v3_workflow import reconcile_one
        with self.store.cluster.try_lock("local-twin-step") as acquired:
            need(acquired,"LOCAL_RUNTIME_ALREADY_ACTIVE")
            # Bind the mode before activating a new sprint. The bridge still
            # owns all publication, consent, Git and two-review gates.
            rows=sorted(self.game.list(TWIN),key=lambda r:r["status"]!="submitted")
            row=next((r for r in rows if r["status"] in ("pending","submitted") and self.consent(TWIN,r["actor"])),None)
            if not row:
                return False
            self.bind_mode(row["id"])
            if self.bridge.once(TWIN):
                return True
            scenario=self.game.get(TWIN,row["id"])
            binding=scenario["binding"]
            if not binding or not self.consent(TWIN,row["actor"]):
                return False
            need(binding["project"]==PROJECT,"LOCAL_FOREIGN_NATIVE_BINDING")
            for role in ("build","review-a","review-b"):
                identity=self.claim(role,binding["sprint"])
                if identity:
                    if role=="build":self.build(identity,scenario)
                    else:self.review(role,identity,scenario)
                    return True
            return bool(reconcile_one(self.store,PROJECT,binding["sprint"],{}))


def serve(state,mode):
    import uvicorn
    need(not (state/RESTORE_MARKER).exists(), "LOCAL_RESTORE_INCOMPLETE")
    engine=DecisionEngine(mode)
    runtime=LocalRuntime(state,engine)
    stop=threading.Event()
    status={"mode":mode,"models":engine.models if mode=="llm" else {},
            "independent_model_provenance":False,"last_error":None}
    def loop():
        while not stop.is_set():
            try:
                active=runtime.step()
                status["last_error"]=None
                delay=0.2 if active else 2
            except Exception as exc:
                # A transient DB/native protocol failure must not kill the
                # worker. Expose only a bounded stable code, never raw details.
                code=str(exc) if isinstance(exc,LocalError) else getattr(exc,"code",None)
                if not isinstance(code,str) or not re.fullmatch(r"[A-Z0-9_]{3,100}",code):
                    code="LOCAL_RUNTIME_"+type(exc).__name__.upper()[:60]
                if status["last_error"]!=code:
                    print("Local Runtime: "+code,file=sys.stderr,flush=True)
                status["last_error"]=code
                delay=5
            stop.wait(delay)
    app=create_app(runtime.game.store,runtime.policy,runtime.game)
    @app.get("/local-runtime/status")
    async def runtime_status():
        active=engine.active_review
        return {**status,"active_model_role":active[0] if active else None,
                "model_call_seconds":max(0,int(time.monotonic()-active[1])) if active else None,
                "last_transport_failure":engine.last_transport_failure}
    from fastapi import Request
    from nginx_qa.temporal_twin_http import request_body
    import asyncio
    author_lock=threading.Lock()
    # Annotation is evaluated by FastAPI with module globals; use the
    # imported Request in globals rather than an unresolved local alias.
    async def author_route(request):
        actor,_=runtime.policy().authenticate(request.headers.get("authorization"),TWIN,{"player"})
        body=await request_body(request)
        def perform():
            if not author_lock.acquire(blocking=False):raise TwinError("LOCAL_AUTHOR_BUSY",409)
            try:return author_correction(runtime,actor,body)
            except LocalError as exc:raise TwinError(str(exc),409) from None
            finally:author_lock.release()
        return await asyncio.to_thread(perform)
    author_route.__annotations__["request"]=Request
    app.post("/local-runtime/author")(author_route)
    thread=threading.Thread(target=loop,daemon=True)
    # A single appliance process may serve the SQLite game and its bridge.
    with runtime.store.cluster.try_lock("local-twin-appliance") as acquired:
        need(acquired,"LOCAL_RUNTIME_ALREADY_ACTIVE")
        thread.start()
        try:
            uvicorn.run(app,host="0.0.0.0",port=8085,access_log=False,log_level="warning")
        finally:
            stop.set(); thread.join(REVIEW_CALL_SECONDS+20)


# Local backup archive is a trusted, private, offline authority snapshot.
BACKUP_ROOTS = frozenset(("game", "config", "tasks.git", "template-commit", "artifacts", "decisions"))
RESTORE_MARKER = ".restore-pending"
RESTORE_DUMP = ".restore-postgres.dump"
MAX_RESTORE_BYTES = 4 * 1024**3
MAX_RESTORE_FILES = 25000


def restored_file_inventory(root):
    from nginx_qa.managed_runtime_v3 import file_digest
    result = {}
    for name in sorted(BACKUP_ROOTS | {"managed-postgres.dump"}):
        candidate = root/name
        if not candidate.exists():
            continue
        items = [candidate] if candidate.is_file() else candidate.rglob("*")
        for path in items:
            need(not path.is_symlink(), "LOCAL_BACKUP_UNSAFE_MEMBER")
            if path.is_dir():
                continue
            need(path.is_file(), "LOCAL_BACKUP_UNSAFE_MEMBER")
            result[path.relative_to(root).as_posix()] = {"bytes": path.stat().st_size,
                                                          "sha256": file_digest(path)}
    need(len(result)<=MAX_RESTORE_FILES and sum(x["bytes"] for x in result.values())<=MAX_RESTORE_BYTES,
         "LOCAL_BACKUP_LIMIT")
    return result


def unpack_backup(archive, target, *, allow_legacy=False):
    """No tar.extract, links, device nodes, aliases or path traversal.

    The user must select a trusted private backup. The v2 inventory detects
    accidental file/dump corruption, not a malicious publisher's signature.
    """
    import shutil
    from pathlib import PurePosixPath
    seen = set()
    size = 0
    with tarfile.open(archive, "r|gz") as tar:
        for member in tar:
            name = member.name
            path = PurePosixPath(name)
            need(not path.is_absolute() and path.as_posix()==name and
                 not any(x in ("", ".", "..") for x in path.parts) and
                 not any(c in name for c in ("\\", "\x00", ":")) and len(name)<=512 and
                 len(path.parts)<=16 and name not in seen and path.parts and
                 path.parts[0] in BACKUP_ROOTS | {"managed-postgres.dump", "backup-manifest.json"},
                 "LOCAL_BACKUP_UNSAFE_MEMBER")
            need(path.parts[0] not in ("managed-postgres.dump", "backup-manifest.json", "template-commit")
                 or (len(path.parts)==1 and member.isfile()), "LOCAL_BACKUP_UNSAFE_MEMBER")
            need(member.isfile() or member.isdir(), "LOCAL_BACKUP_UNSAFE_MEMBER")
            seen.add(name)
            size += member.size
            need(len(seen)<=MAX_RESTORE_FILES and 0<=member.size<=MAX_RESTORE_BYTES
                 and size<=MAX_RESTORE_BYTES, "LOCAL_BACKUP_LIMIT")
            dest = target.joinpath(*path.parts)
            if member.isdir():
                make_private_dir(dest)
            else:
                make_private_dir(dest.parent)
                with tar.extractfile(member) as source, dest.open("xb") as f:
                    shutil.copyfileobj(source,f,1024*1024)
                    f.flush();os.fsync(f.fileno())
                dest.chmod(0o600)
                need(dest.stat().st_size==member.size,"LOCAL_BACKUP_TRUNCATED")
    manifest_path=target/"backup-manifest.json"
    if manifest_path.exists():
        manifest=decode(read_private(manifest_path,8*1024*1024),8*1024*1024)
        need(set(manifest)=={"format","mode","models","files"} and manifest["format"]==2
             and manifest["mode"] in ("reference","llm")
             and set(manifest["models"])=={"build","review-a","review-b"}
             and all(m in MODELS for m in manifest["models"].values())
             and manifest["files"]==restored_file_inventory(target),"LOCAL_BACKUP_INTEGRITY")
    else:
        need(allow_legacy,"LOCAL_LEGACY_BACKUP_CONFIRM_REQUIRED")
        manifest=None
    need(all((target/name).exists() for name in BACKUP_ROOTS-{"decisions"}) and
         (target/"managed-postgres.dump").is_file() and
         (target/"managed-postgres.dump").stat().st_size>0,"LOCAL_BACKUP_INCOMPLETE")
    return manifest


def validate_restored_files(root):
    from nginx_qa.managed_runtime_v3 import file_digest
    from nginx_qa.managed_git_safety import git, valid_local_bare_config
    game=root/"game"
    with closing(sqlite3.connect((game/"authority.sqlite").absolute().as_uri()+"?mode=ro",uri=True)) as c:
        need(c.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
             and c.execute("PRAGMA foreign_key_check").fetchone() is None,"LOCAL_BACKUP_GAME_INTEGRITY")
    store=game_store(game); store.ready(); Game(store).ready()
    need(store.head(TWIN,"actual")["mode"]=="observed","LOCAL_BACKUP_GAME_INTEGRITY")
    policy=read_json(game/"policy.json"); Policy(policy)
    need(set(policy["actors"])=={"player","source","admin"},"LOCAL_BACKUP_POLICY_INVALID")
    for role, item in policy["actors"].items():
        need(item["role"]==role and item["twins"]==[TWIN]
             and item["sha256"]==fingerprint(token_in(game,role)),"LOCAL_BACKUP_POLICY_INVALID")
    config=root/"config"
    value=read_private(config/"dsn",512).decode("ascii")
    match=re.fullmatch(r"postgresql://twin:([0-9a-f]{64})@database:5432/twin\?sslmode=disable",value)
    need(match is not None,"LOCAL_BACKUP_DB_SECRET_INVALID")
    ident=str(uuid.UUID(read_private(config/"authority-id",128).decode("ascii")))
    need(read_private(root/"artifacts"/".cluster-authority",128).decode("ascii").strip()==ident,
         "LOCAL_BACKUP_AUTHORITY_MISMATCH")
    roles=read_json(config/"role-tokens.json")
    need(set(roles)==set(PHONES.values()) and all(re.fullmatch(r"[0-9a-f]{64}",v) for v in roles.values())
         and len(set(roles.values()))==len(PHONES)
         and re.fullmatch(r"[0-9a-f]{64}",read_private(config/"operator-token",128).decode("ascii")),
         "LOCAL_BACKUP_ROLE_INVALID")
    # The archive must be a trusted private copy. Do not allow restored Git
    # hooks, external alternates, or include directives to become executable.
    repo=root/"tasks.git"
    need(not (repo/"objects"/"info"/"alternates").exists()
         and not (repo/"objects"/"info"/"http-alternates").exists()
         and not any(p.is_file() for p in (repo/"hooks").glob("*"))
         and valid_local_bare_config(read_private(repo/"config",4096).decode("ascii")),
         "LOCAL_BACKUP_GIT_CONFIG_INVALID")
    task_repository(root)
    git(repo,"fsck","--full","--no-reflogs")
    for p in (root/"artifacts").glob("*.bundle"):
        need(re.fullmatch(r"[0-9a-f]{64}",p.stem) and file_digest(p)==p.stem,
             "LOCAL_BACKUP_ARTIFACT_INTEGRITY")
    return match[1]


def restore_state(state, pg_secret, archive, mode, *, allow_legacy=False, uid=None, gid=None):
    make_private_dir(state);make_private_dir(pg_secret.parent)
    need(not any(state.iterdir()) and not any(pg_secret.parent.iterdir()),"LOCAL_RESTORE_DESTINATION_NOT_EMPTY")
    state.chmod(0o700);pg_secret.parent.chmod(0o755)
    with tempfile.TemporaryDirectory(prefix="restore-",dir=state) as tmp:
        stage=Path(tmp)
        manifest=unpack_backup(archive,stage,allow_legacy=allow_legacy)
        if manifest:
            need(manifest["mode"]==mode and manifest["models"]==model_config(),"LOCAL_BACKUP_MODE_MISMATCH")
        password=validate_restored_files(stage)
        # Mark before publishing any child: normal start/prepare must refuse a
        # partially restored authority even if the process is interrupted.
        write_json(state/RESTORE_MARKER,{"mode":mode,"models":model_config()})
        private_write(pg_secret,password);pg_secret.chmod(0o444)
        owner_tree(stage,uid,gid)
        for name in sorted(BACKUP_ROOTS):
            p=stage/name
            if p.exists():p.rename(state/name)
        (stage/"managed-postgres.dump").rename(state/RESTORE_DUMP)
        if uid is not None:
            os.chown(state,uid,gid);os.chown(state/RESTORE_MARKER,uid,gid)


def restore_database(state,mode):
    import subprocess
    from nginx_qa.managed_v3_cluster_db import Authority
    from nginx_qa.managed_runtime_v3 import file_digest, validate_state
    from nginx_qa.managed_v3_cluster_transfer import revoke
    need(read_json(state/RESTORE_MARKER)=={"mode":mode,"models":model_config()},"LOCAL_BACKUP_MODE_MISMATCH")
    password=validate_restored_files(state)
    authority=Authority({"schema":PG_SCHEMA,"authority":read_private(state/"config"/"authority-id",128).decode("ascii"),
                         "dsn_file":str(state/"config"/"dsn")})
    with authority.raw() as c:
        need(c.execute("SELECT 1 FROM pg_namespace WHERE nspname=%s",(PG_SCHEMA,)).fetchone() is None,
             "LOCAL_RESTORE_DB_NOT_EMPTY")
        need(c.execute("SELECT 1 FROM pg_tables WHERE schemaname='public' LIMIT 1").fetchone() is None,
             "LOCAL_RESTORE_DB_NOT_EMPTY")
    subprocess.run(["/opt/pg-tools/bin/pg_restore","-h","database","-U","twin","-d","twin",
                    "--single-transaction","--exit-on-error","--no-owner","--no-privileges",str(state/RESTORE_DUMP)],
                   env={**os.environ,"PGPASSWORD":password,"LD_LIBRARY_PATH":"/opt/pg-tools/lib"},
                   check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=900)
    runtime=LocalRuntime(state,DecisionEngine(mode))
    # Reuse native validation and revoke transient sequential grants; do not
    # resurrect any external execution capability from the offline snapshot.
    with runtime.store.cluster.try_lock("local-twin-appliance") as acquired:
        need(acquired,"LOCAL_RUNTIME_ALREADY_ACTIVE")
        with runtime.store.connect() as c:
            revoke(c)
            needed=set()
            for row in c.execute("SELECT state_json FROM sprints"):
                s=validate_state(json.loads(row[0]))
                needed.update(w["artifact"] for w in s["workspaces"] if w["artifact"])
                needed.update(r["artifact"] for r in s.get("source_artifacts",[]))
            for query in ("SELECT artifact FROM v3_results","SELECT artifact FROM v3_agent_staged","SELECT artifact FROM v3_publications"):
                needed.update(row[0] for row in c.execute(query))
            for row in c.execute("SELECT body FROM v3_workflows"):
                domain=json.loads(row[0])
                needed.update(r["artifact"] for r in domain.get("source_artifacts",[]))
                for gate in domain.get("merge_gates",[]):
                    if gate.get("artifact"):needed.add(gate["artifact"])
                    needed.update(r["artifact"] for k in ("ai_proposals","repair_history") for r in gate.get(k,[]) if r.get("artifact"))
                needed.update(i["artifact"] for i in domain.get("integrations",[]) if i.get("artifact"))
            for ident in needed:
                path=state/"artifacts"/(sha(ident)+".bundle")
                need(path.is_file() and file_digest(path)==ident,"LOCAL_BACKUP_ARTIFACT_INTEGRITY")
        for row in runtime.game.list(TWIN):
            if row["binding"]:
                runtime.store.state(PROJECT,row["binding"]["sprint"])
        (state/RESTORE_DUMP).unlink()
        (state/RESTORE_MARKER).unlink()


def backup(state):
    """Stream an offline private backup; caller must stop the sole writer."""
    import subprocess
    from nginx_qa.managed_v3_cluster_db import Authority
    from nginx_qa.managed_runtime_v3 import RuntimeStore
    config=state/"config"
    authority=Authority({"schema":PG_SCHEMA,"authority":read_private(config/"authority-id",128).decode("ascii"),
                         "dsn_file":str(config/"dsn")})
    store=RuntimeStore(state/"runtime",state/"artifacts",cluster=authority)
    with store.cluster.try_lock("local-twin-appliance") as acquired:
        need(acquired,"LOCAL_STOP_BEFORE_BACKUP")
        with tempfile.TemporaryDirectory(prefix="backup-") as tmp:
            dump=Path(tmp)/"managed-postgres.dump"
            password=read_private(config/"dsn",512).decode("ascii").split("postgresql://twin:",1)[1].split("@",1)[0]
            need(re.fullmatch(r"[0-9a-f]{64}",password),"LOCAL_DB_SECRET_INVALID")
            # pg_dump has the password in process environment only, never argv.
            env={**os.environ,"PGPASSWORD":password,"LD_LIBRARY_PATH":"/opt/pg-tools/lib"}
            subprocess.run(["/opt/pg-tools/bin/pg_dump","-h","database","-U","twin","-d","twin","-Fc","-f",str(dump)],
                           env=env,check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=900)
            from nginx_qa.managed_runtime_v3 import file_digest
            inventory=restored_file_inventory(state)
            inventory["managed-postgres.dump"]={"bytes":dump.stat().st_size,"sha256":file_digest(dump)}
            need(sum(x["bytes"] for x in inventory.values())<=MAX_RESTORE_BYTES,"LOCAL_BACKUP_LIMIT")
            manifest_path=Path(tmp)/"backup-manifest.json"
            private_write(manifest_path,canonical({"format":2,"mode":os.environ.get("TWIN_AGENT_MODE","reference"),
                "models":model_config(),"files":inventory},8*1024*1024))
            with tarfile.open(fileobj=sys.stdout.buffer,mode="w|gz") as tar:
                tar.add(manifest_path,arcname="backup-manifest.json")
                tar.add(dump,arcname="managed-postgres.dump")
                for name in ("game","config","tasks.git","template-commit","artifacts","decisions"):
                    p=state/name
                    if p.exists():
                        tar.add(p,arcname=name,recursive=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command",choices=("prepare","serve","token","backup","restore-state","restore-db"))
    parser.add_argument("--import-game",type=Path)
    parser.add_argument("--archive",type=Path)
    parser.add_argument("--trusted-legacy-backup",action="store_true")
    parser.add_argument("--role",choices=("player","source","admin"),default="player")
    parser.add_argument("--mode",choices=("reference","llm"),default=os.environ.get("TWIN_AGENT_MODE","reference"))
    args=parser.parse_args()
    try:
        if args.command=="prepare":
            prepare(STATE,PG_SECRET,args.import_game,uid=10001,gid=10001)
        elif args.command=="serve":serve(STATE,args.mode)
        elif args.command=="token":print(token_in(STATE/"game",args.role))
        elif args.command=="restore-state":
            need(args.archive is not None,"LOCAL_BACKUP_REQUIRED")
            restore_state(STATE,PG_SECRET,args.archive,args.mode,allow_legacy=args.trusted_legacy_backup,uid=10001,gid=10001)
        elif args.command=="restore-db":restore_database(STATE,args.mode)
        else:backup(STATE)
    except (LocalError,TwinError,ValueError,OSError,RuntimeError,KeyError,tarfile.TarError,subprocess.SubprocessError) as exc:
        parser.exit(1,"Local Twin: "+(str(exc) if isinstance(exc,LocalError) else "LOCAL_CONFIGURATION_OR_AUTHORITY_ERROR")+"\n")


if __name__=="__main__":
    main()
