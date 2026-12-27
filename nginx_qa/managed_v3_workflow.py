"""Native v3 review/rework/graph scheduling; no old host process/port operations.

Graph routing and join-token selection use the same pure functions as managed
continuity. All new durable effects share the v3 SQLite write transaction.
"""
from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import time

from .managed_continuity import (
    ManagedContinuityRuntime, _allowed_outcomes, _graph_revision, _node,
    _outcome_target, _stable_id, _recovery_settles_context, _is_rework_limit_context,
)
from .managed_git_safety import git, git_env, PATTERNS
from .managed_runtime_v3 import _require, canonical, digest, validate_state, TERMINAL
from .branch_leases import deterministic_branch_lease_id
from .managed_v3_publication import capture_result, bundle_repo, install_bundle
from .native_managed_pool import ManagedAttempt
from .sprint_types import managed_occurrence_id, managed_result_key, managed_transition_token_id, managed_integration_id, managed_integration_workspace_id, review_request_fingerprint, recovery_request_fingerprint


def now():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00","Z")


def init_tables(c):
    c.execute("""CREATE TABLE IF NOT EXISTS v3_workflows(
        project TEXT NOT NULL,sprint TEXT NOT NULL,body TEXT NOT NULL,
        PRIMARY KEY(project,sprint), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")
    new_due = not c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v3_workflow_due'").fetchone()
    c.execute("""CREATE TABLE IF NOT EXISTS v3_workflow_due(
        project TEXT NOT NULL,sprint TEXT NOT NULL,next_at REAL NOT NULL DEFAULT 0,
        error TEXT, attempts INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(project,sprint), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")
    c.execute("CREATE INDEX IF NOT EXISTS v3_workflow_due_order ON v3_workflow_due(next_at,project,sprint)")
    if new_due:
        c.execute("""INSERT OR IGNORE INTO v3_workflow_due(project,sprint)
            SELECT project,sprint FROM sprints WHERE json_extract(state_json,'$.legacy_status')='active'""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_result_due(
        generation TEXT PRIMARY KEY REFERENCES attempts(generation), next_at REAL NOT NULL,
        attempts INTEGER NOT NULL,error TEXT)""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_workflow_events(
        project TEXT NOT NULL,sprint TEXT NOT NULL,seq INTEGER NOT NULL,body TEXT NOT NULL,
        PRIMARY KEY(project,sprint,seq), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")


def initial_domain(archive):
    """Retain graph/receipts, not old process, host workspace, token or secret records."""
    _require(isinstance(archive.get("workflow"),dict), "legacy workflow unavailable")
    fields = ("graph_revision","graph_revisions","workflow","result_receipts","review_assignments","reviews")
    domain = {k: archive[k] for k in fields}
    domain["assignment_meta"] = {a["assignment_id"]: {
        "graph_revision": a["graph_revision"], "rework_cycle": a.get("rework_cycle",0),
    } for a in archive["assignments"]}
    domain["blockers"] = []
    domain["integrations"] = []
    prepare_legacy_recovery(domain, archive)
    return domain


def prepare_legacy_recovery(domain, archive):
    """Upgrade pre-existing v3 domains from immutable, validated source records.

    Prepared integration intents have not consumed tokens. Retry them from
    pinned parent artifacts; conflict/failed intents preserve their exact
    reserved token identities. Never replay an old host workspace effect.
    """
    if domain.get("legacy_recovery_version")==1:
        return
    domain["legacy_recovery_version"]=1
    domain["blockers"]=[b for b in domain["blockers"] if b["reason"] not in
                        ("LEGACY_INTEGRATION_REQUIRES_RECOVERY","LEGACY_COORDINATOR_REQUIRES_RECOVERY")]
    domain["legacy_integrations"]=[]
    for item in archive.get("integrations",[]):
        if item.get("status") not in ("PREPARED","CONFLICT","FAILED"):
            continue
        intent={k:item.get(k) for k in ("integration_id","workspace_artifact_id","target_node_id",
                "target_graph_revision","trigger_token_ids","parents","status","strategy",
                "author_name","author_email","author_timestamp","committer_name","committer_email",
                "committer_timestamp","commit_message","integration_commit")}
        domain["legacy_integrations"].append(intent)
        if item["status"]!="PREPARED":
            reason="INTEGRATION_CONFLICT" if item["status"]=="CONFLICT" else "INTEGRATION_ARTIFACT_UNAVAILABLE"
            domain["blockers"].append({"reason":reason,"target":item["target_node_id"],
                                       "tokens":item["trigger_token_ids"]})
    # Contexts do not carry a status field in v2; completion is determined
    # by the durable recovery ledger. Block every unresolved one (including
    # pending decisions), not just imaginary open/pending status strings.
    domain["legacy_recoveries"]=[]
    for context in archive.get("coordinator_contexts",[]):
        if _is_rework_limit_context(context):
            continue
        matching=[r for r in archive.get("recovery_records",[]) if r.get("context_id")==context["context_id"]]
        if any(_recovery_settles_context(archive,r) for r in matching):
            continue
        pending=[r for r in matching if r.get("status")=="pending"]
        domain["legacy_recoveries"].append({"context":context["context_id"],
             "pending":[r["recovery_id"] for r in pending],"status":"pending"})
        domain["blockers"].append({"reason":"LEGACY_COORDINATOR_REQUIRES_RECOVERY","context":context["context_id"]})


def load(c, project, sprint):
    row = c.execute("SELECT state_json,archive_json FROM sprints WHERE project=? AND sprint=?",(project,sprint)).fetchone()
    _require(row is not None, "unknown sprint")
    state, archive = validate_state(json.loads(row[0])),json.loads(row[1])
    old = c.execute("SELECT body FROM v3_workflows WHERE project=? AND sprint=?",(project,sprint)).fetchone()
    domain = json.loads(old[0]) if old else initial_domain(archive)
    prepare_legacy_recovery(domain, archive)
    return state,archive,domain


def save(c,state,domain,event=None):
    validate_state(state)
    project,sprint=state["project_id"],state["sprint_id"]
    c.execute("UPDATE sprints SET state_json=? WHERE project=? AND sprint=?",(canonical(state),project,sprint))
    c.execute("""INSERT INTO v3_workflows VALUES(?,?,?) ON CONFLICT(project,sprint)
                DO UPDATE SET body=excluded.body""",(project,sprint,canonical(domain)))
    if state["legacy_status"] != "active":
        c.execute("DELETE FROM v3_workflow_due WHERE project=? AND sprint=?",(project,sprint))
    else:
        c.execute("UPDATE v3_workflow_due SET next_at=0 WHERE project=? AND sprint=?",(project,sprint))
    if event:
        seq=c.execute("SELECT COALESCE(MAX(seq),0)+1 FROM v3_workflow_events WHERE project=? AND sprint=?",
                      (project,sprint)).fetchone()[0]
        c.execute("INSERT INTO v3_workflow_events VALUES(?,?,?,?)",(project,sprint,seq,canonical({"at":now(),**event})))


def record(items,key,value):
    matches=[x for x in items if x[key]==value]
    _require(len(matches)==1,"workflow identity missing or duplicated")
    return matches[0]


def unresolved_for_assignment(archive,domain,assignment):
    contexts={x["context_id"] for x in archive.get("coordinator_contexts",[]) if
              x.get("failed_assignment_id")==assignment}
    return any(r["context"] in contexts and r["status"]=="pending" for r in domain.get("legacy_recoveries",[]))


def settle(c,state,domain,assignment,status):
    aid=assignment["assignment_id"]
    live=c.execute("SELECT phase FROM attempts WHERE project=? AND sprint=? AND assignment=?",
                   (state["project_id"],state["sprint_id"],aid)).fetchone()
    _require(not live or live[0] in TERMINAL,"native process tree not terminal")
    assignment.update(status=status,migration_state="historical")
    state["active_assignment_ids"].remove(aid)
    state["native_attempts"]=[a for a in state["native_attempts"] if a["assignment"]!=aid]
    if assignment["branch_lease_id"]:
        l=record(state["branch_leases"],"lease_id",assignment["branch_lease_id"])
        l.update(status="released",released_at=now())
        c.execute("UPDATE branch_leases SET status='released' WHERE lease_id=?",(l["lease_id"],))


def submit_result(store, project, sprint, assignment, outcome, *, bundle=None, result_root=None, expected_head=None, request_fingerprint=None):
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        a=record(state["assignments"],"assignment_id",assignment)
        previous=[x for x in domain["result_receipts"] if x["assignment_id"]==assignment]
        if previous:
            _require(len(previous)==1 and previous[0]["outcome"]==outcome,"result conflict")
            if request_fingerprint is not None:
                _require(previous[0].get("request_fingerprint")==request_fingerprint and
                         previous[0]["result_commit"]==expected_head,"result conflict")
            if bundle is not None:
                from .managed_runtime_v3 import file_digest
                existing=c.execute("SELECT artifact FROM v3_results WHERE project=? AND sprint=? AND assignment=?",
                                   (project,sprint,assignment)).fetchone()
                _require(existing and existing[0]==file_digest(Path(bundle)),"result bundle conflict")
            return {"result_key":previous[0]["result_key"],"replay":True}
        _require(a["status"]=="active" and state["legacy_status"]=="active","assignment not active")
        _require(not unresolved_for_assignment(archive,domain,assignment),"legacy recovery must settle before result")
        meta=domain["assignment_meta"][assignment]
        graph=_graph_revision(domain,meta["graph_revision"])["definition"]
        node=_node(domain,meta["graph_revision"],a["node_id"])
        _require(outcome in _allowed_outcomes(node),"invalid assignment outcome")
        artifact,head,generation=capture_result(store,c,state,archive,a,bundle=bundle,result_root=result_root)
        _require(expected_head is None or expected_head==head,"result HEAD mismatch")
        key=managed_result_key(assignment,outcome,head)
        domain["result_receipts"].append({"result_key":key,"assignment_id":assignment,"outcome":outcome,
            "result_commit":head,"from_commit":a["initial_head_commit"],"artifact":artifact,"accepted_at":now(),
            **({"request_fingerprint":request_fingerprint} if request_fingerprint is not None else {})})
        reviewers=graph["execution"]["reviewers"]
        _require(len(reviewers)==2,"review quorum must be two")
        for index,reviewer in enumerate(reviewers,1):
            domain["review_assignments"].append({"assignment_id":_stable_id("review",key,index,compact=True),
                "source_assignment_id":assignment,"result_key":key,"result_commit":head,
                "reviewer_id":reviewer["id"],"reviewer_phone":reviewer["phone"],"reviewer_index":index,
                "status":"active","decision":None})
        a["status"]="reviews_pending"
        record(domain["workflow"]["occurrences"],"occurrence_id",a["occurrence_id"])["state"]="reviews_pending"
        save(c,state,domain,{"kind":"RESULT_ACCEPTED","assignment":assignment,"result_key":key})
        return {"result_key":key,"replay":False}


def input_bundle(store,c,state,domain,key):
    receipt=record(domain["result_receipts"],"result_key",key)
    aid=receipt["assignment_id"]
    row=c.execute("SELECT artifact,head FROM v3_results WHERE project=? AND sprint=? AND assignment=?",
                  (state["project_id"],state["sprint_id"],aid)).fetchone()
    if row:
        _require(row[1]==receipt["result_commit"],"receipt result mismatch")
        return row[0],row[1]
    # Migrated legacy receipt: only an exact verified worktree HEAD is usable.
    a=record(state["assignments"],"assignment_id",aid)
    w=record(state["workspaces"],"workspace_id",a["workspace_id"])
    _require(w["artifact"] and w["head"]==receipt["result_commit"],"legacy accepted result artifact unavailable")
    return w["artifact"],w["head"]


def create_assignment(store,c,state,archive,domain,*,node_id,occurrence,revision,source_kind,
                      result_keys,artifact,head,cycle=0,policy=None,identity_salt=None):
    graph=_graph_revision(domain,revision)["definition"]
    node=_node(domain,revision,node_id)
    project,sprint=state["project_id"],state["sprint_id"]
    identity=[sprint,occurrence,node_id,revision,source_kind,cycle,",".join(result_keys)]
    if identity_salt is not None:
        identity.append(identity_salt)
    aid=_stable_id("assignment",*identity,compact=True)
    wid=_stable_id("workspace",project,sprint,node_id,aid)
    workspace=node["workspace"]
    access=workspace["access"]
    branch=(workspace.get("git") or graph["git"])["assigned_branch"] if access=="write" else None
    mirror=archive["repository"]["mirror_storage_key"]
    lease_id=None
    if branch:
        # Unique global write branch ownership enforced by the v3 index.
        lease_id=deterministic_branch_lease_id(mirror,branch,aid)
        c.execute("INSERT INTO branch_leases VALUES(?,?,?,?,?,?,?)",(lease_id,mirror,branch.casefold(),project,sprint,aid,"active"))
        state["branch_leases"].append({"lease_id":lease_id,"assignment_id":aid,"branch":branch,
            "source_commit":head,"initial_head_commit":head,"mode":"write","status":"active",
            "acquired_at":now(),"released_at":None,"mirror_storage_key":mirror})
    native_branch=branch or "native-read-"+digest(wid)[:24]
    a={"assignment_id":aid,"node_id":node_id,"occurrence_id":occurrence,"status":"active",
       "workspace_id":wid,"source_commit":head,"initial_head_commit":head,"branch_lease_id":lease_id,
       "migration_state":"awaiting_job"}
    state["assignments"].append(a)
    state["active_assignment_ids"].append(aid)
    state["workspaces"].append({"workspace_id":wid,"assignment_id":aid,"source_commit":head,
        "initial_head_commit":head,"legacy_branch":branch,"artifact":artifact,"head":head,
        "native_branch":native_branch,"cwd":"."})
    domain["assignment_meta"][aid]={"graph_revision":revision,"rework_cycle":cycle}
    if policy:
        # Only operator-supplied fixed native job allowlist semantics, no frozen
        # Python argv/environment or legacy host-port/PID used.
        _require(policy["port"] not in {p["port"] for p in archive["port_leases"]},"legacy host port cannot be reused")
        gen="v3-"+digest([project,sprint,aid,state["legacy_state_sha256"]])[:48]
        attempt=ManagedAttempt(generation=gen,project=project,sprint=sprint,assignment=aid,
            process="native-"+digest(gen)[:40],artifact=artifact,git_head=head,git_branch=native_branch,
            git_cwd=".",**policy)
        attempt.wire()
        spec=asdict(attempt)
        state["native_attempts"].append(spec)
        a["migration_state"]="native"
        c.execute("INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase) VALUES(?,?,?,?,?,'ready')",
                  (gen,project,sprint,aid,canonical(spec)))
    return aid


def merge_inputs(store, inputs, *, frozen=None):
    """Deterministic ordered, no-fast-forward merge using only isolated objects.
    No checkout, external merge drivers, remote credentials or Git hooks.
    """
    if len({head for _,head in inputs})==1:
        _require(not frozen,"legacy merge parents unexpectedly identical")
        return inputs[0]
    if frozen:
        _require(len(inputs)==2 and len({head for _,head in inputs})==2 and frozen.get("strategy")=="merge_no_ff",
                 "LEGACY_MULTI_PARENT_REQUIRES_REVIEW")
        _require([head for _,head in inputs]==[p["commit"] for p in frozen["parents"]],"legacy integration parents changed")
    first, head=inputs[0]
    with bundle_repo(store.artifacts/(first+".bundle"),head=head,scratch=store.scratch) as (repo,current):
        env=git_env()
        env.update(GIT_AUTHOR_NAME="nginx-qa integration",GIT_AUTHOR_EMAIL="integration@nginxqa.invalid",
                   GIT_COMMITTER_NAME="nginx-qa integration",GIT_COMMITTER_EMAIL="integration@nginxqa.invalid",
                   GIT_AUTHOR_DATE="2000-01-01T00:00:00+00:00",GIT_COMMITTER_DATE="2000-01-01T00:00:00+00:00")
        for index,(artifact,other) in enumerate(inputs[1:],1):
            if other==current:
                continue
            ref="refs/heads/input"+str(index)
            git(repo,"fetch","--no-tags",str((store.artifacts/(artifact+".bundle")).absolute()),"HEAD:"+ref)
            merge=git(repo,"merge-tree","--write-tree",current,other,allowed=(0,1))
            if merge.returncode:
                raise ValueError("INTEGRATION_CONFLICT")
            tree=merge.stdout.decode("ascii").splitlines()[0]
            date="@"+str(max(int(git(repo,"show","-s","--format=%ct",commit).stdout) for commit in (current,other)))+" +0000"
            env.update(GIT_AUTHOR_DATE=date,GIT_COMMITTER_DATE=date)
            message="Managed integration"
            if frozen:
                env.update(GIT_AUTHOR_NAME=frozen["author_name"],GIT_AUTHOR_EMAIL=frozen["author_email"],
                           GIT_AUTHOR_DATE=frozen["author_timestamp"],GIT_COMMITTER_NAME=frozen["committer_name"],
                           GIT_COMMITTER_EMAIL=frozen["committer_email"],GIT_COMMITTER_DATE=frozen["committer_timestamp"])
                message=frozen["commit_message"]
            current=git(repo,"commit-tree",tree,"-p",current,"-p",other,"-m",message,env=env).stdout.decode("ascii").strip()
            if frozen and frozen.get("integration_commit"):
                _require(frozen["integration_commit"]==current,"legacy integration commit changed")
        git(repo,"update-ref","refs/heads/result",current)
        git(repo,"symbolic-ref","HEAD","refs/heads/result")
        with tempfile.TemporaryDirectory(prefix="v3-merge-",dir=store.scratch) as name:
            bundle=Path(name)/"result.bundle"
            git(repo,"bundle","create",str(bundle),"HEAD")
            return install_bundle(store,bundle,source_commit=head)


def review(store,project,sprint,review_id,reviewer,decision,feedback="",*,policies=None):
    _require(decision in ("APPROVE","REJECT") and (decision!="REJECT" or bool(feedback.strip())),"invalid review decision")
    _require(len(feedback)<=16384 and not any(p.search(feedback.encode()) for p in PATTERNS.values()),
             "review feedback contains a possible credential or is too long")
    policies=policies or {}
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        r=record(domain["review_assignments"],"assignment_id",review_id)
        _require(r["reviewer_id"]==reviewer,"reviewer identity mismatch")
        fingerprint=review_request_fingerprint(review_id,decision,feedback.strip())
        if r["status"]=="decided":
            _require(r["decision"]==decision and r.get("v3_fingerprint",r.get("request_fingerprint"))==fingerprint,"review conflict")
            return {"replay":True}
        _require(r["status"]=="active","review is no longer active")
        _require(not unresolved_for_assignment(archive,domain,r["source_assignment_id"]),"legacy recovery must settle before review")
        a=record(state["assignments"],"assignment_id",r["source_assignment_id"])
        _require(a["status"]=="reviews_pending","source not awaiting reviews")
        receipt=record(domain["result_receipts"],"result_key",r["result_key"])
        r.update(status="decided",decision=decision,v3_fingerprint=fingerprint,decided_at=now())
        domain["reviews"].append({"assignment_id":review_id,"result_key":r["result_key"],"decision":decision,
                                  "feedback":feedback.strip(),"decided_at":now()})
        peers=[x for x in domain["review_assignments"] if x["result_key"]==r["result_key"]]
        meta=domain["assignment_meta"][a["assignment_id"]]
        revision=meta["graph_revision"]
        occurrence=record(domain["workflow"]["occurrences"],"occurrence_id",a["occurrence_id"])
        if decision=="REJECT":
            for peer in peers:
                if peer["status"]=="active":
                    peer["status"]="cancelled"
            cycle=meta["rework_cycle"]+1
            maximum=_graph_revision(domain,revision)["definition"]["execution"]["max_rework_cycles"]
            if cycle>maximum:
                settle(c,state,domain,a,"blocked")
                occurrence["state"]="blocked"
                domain["blockers"].append({"reason":"REWORK_LIMIT_EXCEEDED","assignment":a["assignment_id"]})
            else:
                artifact,head=input_bundle(store,c,state,domain,r["result_key"])
                settle(c,state,domain,a,"completed")
                occurrence["state"]="active"
                create_assignment(store,c,state,archive,domain,node_id=a["node_id"],occurrence=a["occurrence_id"],
                    revision=revision,source_kind="rework_result",result_keys=[r["result_key"]],
                    artifact=artifact,head=head,cycle=cycle,policy=policies.get(a["node_id"]))
        elif sum(p.get("decision")=="APPROVE" for p in peers)==2:
            settle(c,state,domain,a,"completed")
            occurrence["state"]="completed"
            target=_outcome_target(_graph_revision(domain,revision)["definition"],a["node_id"],receipt["outcome"])
            terminal=_node(domain,domain["graph_revision"],target).get("type")=="terminal"
            domain["workflow"]["transition_tokens"].append({
                "token_id":managed_transition_token_id(sprint,a["occurrence_id"],r["result_key"],target),
                "source_occurrence_id":a["occurrence_id"],"source_node_id":a["node_id"],"source_graph_revision":revision,
                "result_key":r["result_key"],"target_node_id":target,
                "target_graph_revision":domain["graph_revision"] if terminal else None,
                "status":"terminal" if terminal else "available","consumed_by_occurrence_id":None,"created_at":now()})
        save(c,state,domain,{"kind":"REVIEW_DECIDED","review":review_id,"decision":decision})
        return {"replay":False}


def schedule_join(store,c,state,archive,domain,*,target,selected,inputs,artifact,head,policy=None):
    revision=domain["graph_revision"]
    sprint=state["sprint_id"]
    keys=[t["result_key"] for t in selected]
    ids=[t["token_id"] for t in selected]
    divergent=len({head for _,head in inputs})>1
    occurrences=domain["workflow"]["occurrences"]
    generation=max((o["generation"] for o in occurrences if o["node_id"]==target),default=0)+1
    occ=managed_occurrence_id(sprint,revision,target,generation,ids)
    legacy_intent=any(i["target_node_id"]==target and i["trigger_token_ids"]==ids for i in domain.get("legacy_integrations",[]))
    create_assignment(store,c,state,archive,domain,node_id=target,occurrence=occ,revision=revision,
        source_kind=("integration" if legacy_intent else "integration_result") if divergent else "accepted_result",result_keys=keys,
        artifact=artifact,head=head,policy=policy)
    occurrences.append({"occurrence_id":occ,"node_id":target,"generation":generation,"state":"active",
                        "graph_revision":revision,"trigger_token_ids":ids})
    for token in selected:
        token.update(status="consumed",consumed_by_occurrence_id=occ,target_graph_revision=revision)
    if divergent:
        iid=managed_integration_id(sprint,revision,target,ids)
        wid=managed_integration_workspace_id(sprint,revision,target,ids)
        projection={"workspace_artifact_id":wid,"integration_id":iid,
            "base_commit":inputs[0][1],"head_commit":head,"artifact_status":"completed",
            "mirror_storage_key":archive["repository"]["mirror_storage_key"]}
        old=next((w for w in state["integration_workspaces"] if w["workspace_artifact_id"]==wid),None)
        if old:
            _require(old["integration_id"]==iid and old["base_commit"]==inputs[0][1],"legacy integration lineage mismatch")
            old.update(projection)
        else:
            state["integration_workspaces"].append(projection)
        domain["integrations"].append({"id":iid,"artifact":artifact,"head":head,"tokens":ids})
        for intent in domain.get("legacy_integrations",[]):
            if intent["integration_id"]==iid:
                intent.update(status="COMMITTED",integration_commit=head)

    save(c,state,domain,{"kind":"ASSIGNMENT_SCHEDULED","node":target,"occurrence":occ})
    return occ


def _bundle_at_commit(store, artifact, commit):
    """Project a verified bundle at an exact ancestor without host checkout."""
    with bundle_repo(store.artifacts/(artifact+".bundle"),scratch=store.scratch) as (repo, head):
        if head==commit:
            return artifact,head
        git(repo,"merge-base","--is-ancestor",commit,head)
        git(repo,"update-ref","refs/heads/result",commit)
        git(repo,"symbolic-ref","HEAD","refs/heads/result")
        with tempfile.TemporaryDirectory(prefix="v3-recovery-",dir=store.scratch) as name:
            path=Path(name)/"result.bundle"
            git(repo,"bundle","create",str(path),"HEAD")
            return install_bundle(store,path)


def resume_legacy_coordinator(store,c,state,archive,domain,policies):
    """Resume only already-authorized terminal/continue/rework decisions.

    All new state, branch lease transfer, receipt and due work commit in the
    caller's SQLite transaction. Unsupported or ambiguous actions remain
    blocked; no legacy queue, process, filesystem or credentials replay.
    """
    from .legacy_scope_control import active_amendment
    if active_amendment(archive.get("scope_control") or {}):
        return False
    for intent in domain.get("legacy_recoveries",[]):
        if intent["status"]!="pending" or len(intent["pending"])!=1:
            continue
        legacy=record(archive["recovery_records"],"recovery_id",intent["pending"][0])
        action=legacy["action"]
        if action not in ("CONTINUE_NODE","ROUTE_REWORK","BLOCK_EXTERNAL"):
            continue
        context=record(archive["coordinator_contexts"],"context_id",intent["context"])
        aid=context.get("failed_assignment_id")
        if (not aid or context.get("join_target") is not None or context.get("import_attempt_id") is not None
                or legacy.get("assignment_id")!=aid or legacy["graph_revision"]!=domain["graph_revision"]):
            continue
        source=record(state["assignments"],"assignment_id",aid)
        old=record(archive["assignments"],"assignment_id",aid)
        if source["status"] not in ("active","reviews_pending") or aid not in state["active_assignment_ids"]:
            continue
        live=c.execute("SELECT phase FROM attempts WHERE project=? AND sprint=? AND assignment=?",
                       (state["project_id"],state["sprint_id"],aid)).fetchone()
        if live and live[0] not in TERMINAL:
            continue
        params=legacy["parameters"]
        fingerprint=recovery_request_fingerprint(context["context_id"],legacy["graph_revision"],action,
                         legacy.get("import_attempt_id"),aid,params,legacy.get("join_target"))
        _require(fingerprint==legacy["request_fingerprint"],"legacy recovery fingerprint mismatch")
        journals=[j for j in archive.get("transition_journal",[]) if j["assignment_id"]==aid]
        if len(journals)>1:
            continue
        journal=journals[0] if journals else None
        receipt=next((r for r in domain["result_receipts"] if r["assignment_id"]==aid),None)
        if journal and (not receipt or journal["state"]!="REVIEWS_PENDING" or journal["disposition"]!="open"):
            continue
        decisions=[r for r in domain["reviews"] if receipt and r["result_key"]==receipt["result_key"]]
        approves=sum(r["decision"]=="APPROVE" for r in decisions)==2
        meta=domain["assignment_meta"][aid]
        occurrence=record(domain["workflow"]["occurrences"],"occurrence_id",source["occurrence_id"])
        revision=meta["graph_revision"]
        produced=[]
        completion="completed"
        if action=="CONTINUE_NODE":
            commit=params.get("source_commit")
            if (params.get("node_id")!=source["node_id"] or commit not in (old["source_commit"],old.get("result_commit"))
                    or (journal and not approves) or (not journal and old.get("result_commit") is not None)):
                continue
            w=record(state["workspaces"],"workspace_id",source["workspace_id"])
            if receipt and commit==receipt["result_commit"]:
                artifact,head=input_bundle(store,c,state,domain,receipt["result_key"])
            else:
                artifact,head=_bundle_at_commit(store,w["artifact"],commit)
            _require(head==commit,"legacy continuation source mismatch")
            settle(c,state,domain,source,"completed" if journal else "failed")
            occurrence["state"]="active"
            produced.append(create_assignment(store,c,state,archive,domain,node_id=source["node_id"],
                occurrence=source["occurrence_id"],revision=revision,source_kind=old["source_kind"],
                result_keys=old.get("source_result_keys",[]),artifact=artifact,head=head,cycle=meta["rework_cycle"],
                policy=policies.get(source["node_id"]),identity_salt=legacy["recovery_id"]))
        elif action=="ROUTE_REWORK":
            if not journal or receipt["result_key"]!=params.get("rejected_result_key") or not any(
                    r["decision"]=="REJECT" and r.get("feedback")==params.get("feedback") for r in decisions):
                continue
            cycle=meta["rework_cycle"]+1
            maximum=_graph_revision(domain,revision)["definition"]["execution"]["max_rework_cycles"]
            if cycle>maximum:
                # Known terminal cap; no replacement attempt or lease.
                settle(c,state,domain,source,"blocked")
                occurrence["state"]="blocked"
                domain["blockers"].append({"reason":"REWORK_LIMIT_EXCEEDED","assignment":aid})
                completion="failed"
            else:
                artifact,head=input_bundle(store,c,state,domain,receipt["result_key"])
                settle(c,state,domain,source,"completed")
                occurrence["state"]="active"
                produced.append(create_assignment(store,c,state,archive,domain,node_id=source["node_id"],
                    occurrence=source["occurrence_id"],revision=revision,source_kind="rework_result",
                    result_keys=[receipt["result_key"]],artifact=artifact,head=head,cycle=cycle,
                    policy=policies.get(source["node_id"])))
        else:
            terminal=ManagedContinuityRuntime._terminal_failure_target(archive,old)
            if not journal or not approves or not terminal or params.get("reason_code")!=context.get("reason_code"):
                continue
            target,terminal_status=terminal
            settle(c,state,domain,source,"completed")
            occurrence["state"]="completed"
            key=receipt["result_key"]
            token=managed_transition_token_id(state["sprint_id"],source["occurrence_id"],key,target)
            _require(not any(t["token_id"]==token for t in domain["workflow"]["transition_tokens"]),"legacy recovery token conflict")
            domain["workflow"]["transition_tokens"].append({"token_id":token,"source_occurrence_id":source["occurrence_id"],
                "source_node_id":source["node_id"],"source_graph_revision":revision,"result_key":key,
                "target_node_id":target,"target_graph_revision":domain["graph_revision"],"status":"terminal",
                "consumed_by_occurrence_id":None,"created_at":now()})
            produced.append(token)
        for r in domain["review_assignments"]:
            if r["source_assignment_id"]==aid and r["status"]=="active":
                r["status"]="cancelled"
        intent.update(status=completion,recovery_id=legacy["recovery_id"],action=action,
                      produced_record_ids=produced,completed_at=now())
        domain["blockers"]=[b for b in domain["blockers"] if b.get("context")!=context["context_id"]]
        save(c,state,domain,{"kind":"LEGACY_RECOVERY_COMPLETED","recovery":legacy["recovery_id"],"action":action})
        return True
    return False


def reconcile_one(store,project,sprint,policies):
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        if state["legacy_status"]!="active":
            return False
        if resume_legacy_coordinator(store,c,state,archive,domain,policies):
            return True
        if any(b["reason"].startswith("LEGACY_") for b in domain["blockers"]):
            return False
        revision=domain["graph_revision"]
        tokens=domain["workflow"]["transition_tokens"]
        for target in sorted({t["target_node_id"] for t in tokens if t["status"]=="available"}):
            if any(b.get("target")==target for b in domain["blockers"]):
                continue
            selected=ManagedContinuityRuntime._ready_tokens(domain,target)
            if not selected:
                continue
            keys=[t["result_key"] for t in selected]
            ids=[t["token_id"] for t in selected]
            node=_node(domain,revision,target)
            try:
                inputs=[input_bundle(store,c,state,domain,key) for key in keys]
                divergent=len({head for _,head in inputs})>1
                if divergent and node["workspace"].get("join_strategy","require_same_commit")!="merge_no_ff":
                    raise ValueError("JOIN_COMMIT_DIVERGENCE")
                frozen=next((i for i in domain.get("legacy_integrations",[]) if
                             i["target_node_id"]==target and i["status"]=="PREPARED" and i["trigger_token_ids"]==ids),None)
                pending=[i for i in domain.get("legacy_integrations",[]) if i["target_node_id"]==target and i["status"]=="PREPARED"]
                _require(not pending or frozen is not None,"legacy integration token selection changed")
                if frozen:
                    _require(frozen["target_graph_revision"]==revision and
                             [x["result_key"] for x in frozen["parents"]]==keys,"legacy integration intent changed")
                artifact,head=merge_inputs(store,inputs,frozen=frozen)
            except ValueError as exc:
                # A durable explicit blocker, never consume tokens or discard
                # a parent result on Git conflict or unavailable artifact.
                reason=str(exc) if str(exc) in {"INTEGRATION_CONFLICT","JOIN_COMMIT_DIVERGENCE"} else "INTEGRATION_ARTIFACT_UNAVAILABLE"
                domain["blockers"].append({"reason":reason,"tokens":ids,"target":target})
                save(c,state,domain,{"kind":"INTEGRATION_BLOCKED","reason":reason,"target":target})
                return True
            schedule_join(store,c,state,archive,domain,target=target,selected=selected,
                          inputs=inputs,artifact=artifact,head=head,policy=policies.get(target))
            return True
        if not state["active_assignment_ids"] and not any(t["status"]=="available" for t in tokens):
            terminal=[_node(domain,t["target_graph_revision"],t["target_node_id"]).get("status")
                      for t in tokens if t["status"]=="terminal"]
            if terminal or domain["blockers"]:
                state["legacy_status"]="failed" if "FAILED" in terminal else ("blocked" if "BLOCKED_EXTERNAL" in terminal or domain["blockers"] else "completed")
                save(c,state,domain,{"kind":"SPRINT_TERMINAL","status":state["legacy_status"]})
                return True
        return False


def resolve_integration(store,project,sprint,target,bundle,*,policy=None):
    """Operator-approved conflict resolution, bound to original parent tokens.

    No implicit graph repair or overwritten input commits. For merge_no_ff
    nodes, a manually resolved bundle must contain every original parent.
    """
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        blockers=[b for b in domain["blockers"] if b.get("target")==target]
        _require(len(blockers)==1 and blockers[0]["reason"]=="INTEGRATION_CONFLICT",
                 "target has no merge conflict eligible for resolution")
        _require(_node(domain,domain["graph_revision"],target)["workspace"].get("join_strategy")=="merge_no_ff",
                 "graph does not authorize an integration merge")
        selected=ManagedContinuityRuntime._ready_tokens(domain,target)
        _require([t["token_id"] for t in selected]==blockers[0]["tokens"],"original integration tokens changed")
        inputs=[input_bundle(store,c,state,domain,t["result_key"]) for t in selected]
        with bundle_repo(bundle,scratch=store.scratch) as (repo,head):
            for _,parent in inputs:
                git(repo,"merge-base","--is-ancestor",parent,head)
        artifact,head=install_bundle(store,bundle)
        domain["blockers"].remove(blockers[0])
        schedule_join(store,c,state,archive,domain,target=target,selected=selected,inputs=inputs,
                      artifact=artifact,head=head,policy=policy)
        return {"integration_head":head}


def retry_integration(store,project,sprint,target):
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        blockers=[b for b in domain["blockers"] if b.get("target")==target]
        _require(len(blockers)==1 and blockers[0]["reason"]=="INTEGRATION_ARTIFACT_UNAVAILABLE",
                 "only unavailable artifact errors may be retried without a resolution")
        domain["blockers"].remove(blockers[0])
        save(c,state,domain,{"kind":"INTEGRATION_RETRY","target":target})


def reconcile(store,config,result_root,*,limit=16):
    policies=config.get("nodes",{})
    outcomes=config.get("outcomes",{})
    _require(type(limit) is int and 1<=limit<=128,"invalid workflow batch")
    with store.connect() as c:
        # Visit least-recently reconciled rows via the durable due index.
        sprints=c.execute("""SELECT d.project,d.sprint FROM v3_workflow_due d JOIN sprints s
            ON s.project=d.project AND s.sprint=d.sprint
            WHERE d.next_at<=? AND json_extract(s.state_json,'$.legacy_status')='active'
            ORDER BY d.next_at,d.project,d.sprint LIMIT ?""",(time.time(),limit)).fetchall()
        due=[]
        if outcomes:
            due=c.execute("""SELECT a.project,a.sprint,a.assignment,a.generation,a.spec_json,
                COALESCE(d.attempts,0) attempts
                FROM attempts a LEFT JOIN v3_result_due d ON a.generation=d.generation
                WHERE a.phase='completed' AND json_extract(a.spec_json,'$.job') IN
                    (SELECT value FROM json_each(?))
                AND COALESCE(d.next_at,0)<=?
                AND NOT EXISTS(SELECT 1 FROM v3_results r
                    WHERE r.project=a.project AND r.sprint=a.sprint AND r.assignment=a.assignment)
                ORDER BY COALESCE(d.next_at,0),a.generation LIMIT ?""",
                (canonical(list(outcomes)),time.time(),limit)).fetchall()
    for row in due:
        spec=json.loads(row["spec_json"])
        try:
            submit_result(store,row["project"],row["sprint"],row["assignment"],outcomes[spec["job"]],result_root=result_root)
            with store.connect() as c:
                c.execute("DELETE FROM v3_result_due WHERE generation=?",(row["generation"],))
        except (ValueError,OSError):
            with store.connect() as c:
                c.execute("""INSERT INTO v3_result_due VALUES(?,?,?,?)
                    ON CONFLICT(generation) DO UPDATE SET next_at=excluded.next_at,attempts=excluded.attempts,error=excluded.error""",
                    (row["generation"],time.time()+min(300,2**min(row["attempts"]+1,8)),
                     row["attempts"]+1,"RESULT_VERIFICATION_OR_EXPORT_FAILED"))
    progress=0
    for project,sprint in sprints:
        error=None
        try:
            progress+=int(reconcile_one(store,project,sprint,policies))
        except (ValueError,OSError,RuntimeError) as exc:
            error="WORKFLOW_RECONCILIATION_FAILED"
        except Exception as exc:
            import sqlite3
            if not isinstance(exc,sqlite3.IntegrityError):
                raise
            error="WORKFLOW_LEASE_CONFLICT"
        with store.connect() as c:
            c.execute("""UPDATE v3_workflow_due SET next_at=?,error=?,
                attempts=CASE WHEN ? IS NULL THEN 0 ELSE attempts+1 END WHERE project=? AND sprint=?""",
                (time.time()+(30 if error else 2),error,error,project,sprint))
    return progress


def status(store,project,sprint):
    with store.connect() as c:
        state,_,domain=load(c,project,sprint)
        return {"active_reviews":[r for r in domain["review_assignments"] if r["status"]=="active"],
                "blockers":domain["blockers"],"tokens":domain["workflow"]["transition_tokens"],
                "legacy_recoveries":domain.get("legacy_recoveries",[]),
                "result_errors":[dict(r) for r in c.execute("""SELECT d.* FROM v3_result_due d JOIN attempts a
                    ON a.generation=d.generation WHERE a.project=? AND a.sprint=?""",(project,sprint))],
                "failed_attempts":[dict(r) for r in c.execute("SELECT generation,assignment,phase FROM attempts WHERE project=? AND sprint=? AND phase IN ('failed','uncertain','stopped')",(project,sprint))],
                "workflow_errors":[dict(r) for r in c.execute("SELECT error,attempts FROM v3_workflow_due WHERE project=? AND sprint=? AND error IS NOT NULL",(project,sprint))],
                "publications":[dict(r) for r in c.execute("SELECT id,assignment,branch,head,status,attempts,error FROM v3_publications WHERE project=? AND sprint=?",(project,sprint))]}
