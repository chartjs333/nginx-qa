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
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid

from nginx_qa.temporal_twin import Store, TwinError, canonical, decode, digest, instant, now, require, sha
from nginx_qa.temporal_twin_game import Game
from nginx_qa.temporal_twin_http import Policy, create_app, policy_loader
from nginx_qa.temporal_twin_native import TASK, RESULT, PHYSIOLOGY_RESULT, MANIFEST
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
MODEL_REVIEW_CONTRACT = "synthetic-review-v3"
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

    def decide(self, role, task, report):
        need(role in self.models,"LOCAL_INVALID_ROLE")
        if self.mode=="reference":
            return {"decision":"APPROVE","mode":"reference","model":None,"response_sha256":None}
        # Only the already verified synthetic task/report go to the isolated
        # model. Never send scenario identifiers, policy, credentials, paths,
        # Git history, patient observations or provider-supplied instructions.
        checks={
            "build":"Check that the reference report fulfils the task's requested stage and scope.",
            "review-a":"Check numerical equations, units and conservation when the task requests the adult reference lab. Otherwise check the qualitative mechanism-only scope.",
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
        prompt=json.dumps(model_review_view(task,report),
                          ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)
        payload={"model":self.models[role],"stream":False,"format":schema,
                 "options":{"temperature":0,"num_predict":96,"num_ctx":32768},
                 "messages":[{"role":"system","content":system},{"role":"user","content":prompt}]}
        body=json.dumps(payload,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode("utf-8")
        require(len(body)<=MAX_MODEL_REQUEST,"PAYLOAD_LIMIT",413)
        request=urllib.request.Request("http://llm:11434/api/chat",data=body,method="POST",headers={"Content-Type":"application/json"})
        try:
            with self.opener.open(request,timeout=180) as f:
                raw=f.read(MAX_MODEL_RESPONSE+1)
            need(len(raw)<=MAX_MODEL_RESPONSE,"LOCAL_LLM_RESPONSE_LIMIT")
            reply=decode(raw,MAX_MODEL_RESPONSE)
            need(isinstance(reply,dict) and reply.get("done") is True and reply.get("model")==self.models[role],
                 "LOCAL_LLM_MODEL_MISMATCH")
            decision=decode(reply["message"]["content"],4096)
            need(isinstance(decision,dict) and set(decision)=={"decision","reason"}
                 and decision["decision"] in ("APPROVE","REJECT") and decision["reason"] in MODEL_REASONS
                 and (decision["decision"]=="APPROVE")==(decision["reason"]=="CONSISTENT"),
                 "LOCAL_LLM_INVALID_DECISION")
        except (urllib.error.URLError,OSError,TimeoutError):
            raise LocalError("LOCAL_LLM_UNAVAILABLE") from None
        except (TwinError,KeyError,TypeError,ValueError):
            raise LocalError("LOCAL_LLM_INVALID_RESPONSE") from None
        return {"decision":decision["decision"],"mode":"llm","model":self.models[role],
                "response_sha256":hashlib.sha256(raw).hexdigest(),"reason":decision["reason"],
                "request_sha256":hashlib.sha256(body).hexdigest(),"contract":MODEL_REVIEW_CONTRACT}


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
        return dict(status)
    thread=threading.Thread(target=loop,daemon=True)
    # A single appliance process may serve the SQLite game and its bridge.
    with runtime.store.cluster.try_lock("local-twin-appliance") as acquired:
        need(acquired,"LOCAL_RUNTIME_ALREADY_ACTIVE")
        thread.start()
        try:
            uvicorn.run(app,host="0.0.0.0",port=8085,access_log=False,log_level="warning")
        finally:
            stop.set(); thread.join(200)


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
            with tarfile.open(fileobj=sys.stdout.buffer,mode="w|gz") as tar:
                tar.add(dump,arcname="managed-postgres.dump")
                for name in ("game","config","tasks.git","template-commit","artifacts","decisions"):
                    p=state/name
                    if p.exists():
                        tar.add(p,arcname=name,recursive=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command",choices=("prepare","serve","token","backup"))
    parser.add_argument("--import-game",type=Path)
    parser.add_argument("--role",choices=("player","source","admin"),default="player")
    parser.add_argument("--mode",choices=("reference","llm"),default=os.environ.get("TWIN_AGENT_MODE","reference"))
    args=parser.parse_args()
    try:
        if args.command=="prepare":
            prepare(STATE,PG_SECRET,args.import_game,uid=10001,gid=10001)
        elif args.command=="serve":serve(STATE,args.mode)
        elif args.command=="token":print(token_in(STATE/"game",args.role))
        else:backup(STATE)
    except (LocalError,TwinError,ValueError,OSError,RuntimeError,KeyError) as exc:
        parser.exit(1,"Local Twin: "+(str(exc) if isinstance(exc,LocalError) else "LOCAL_CONFIGURATION_OR_AUTHORITY_ERROR")+"\n")


if __name__=="__main__":
    main()
