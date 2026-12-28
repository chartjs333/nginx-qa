"""Native v3 review/rework/graph scheduling; no old host process/port operations.

Graph routing and join-token selection use the same pure functions as managed
continuity. All new durable effects share the v3 SQLite write transaction.
"""
from __future__ import annotations

from dataclasses import asdict
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import time

from .managed_continuity import (
    ManagedContinuityRuntime, _allowed_outcomes, _graph_revision, _node,
    _outcome_target, _stable_id, _recovery_settles_context, _is_rework_limit_context,
)
from .managed_git_safety import git, git_env, SecretPolicy, detect
from .managed_runtime_v3 import _require, canonical, digest, validate_state, TERMINAL
from .branch_leases import deterministic_branch_lease_id
from .managed_v3_publication import capture_result, bundle_repo, install_bundle
from .native_managed_pool import ManagedAttempt
from .legacy_scope_control import (assignment_binding, acknowledgement_for_binding,
    acknowledgement_id, require_exact_scope_context, LegacyScopeControlError)
from .scope_runtime_adapters import bind_new_assignments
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
    # Old exports did not seed due rows when pinned plans were absent.
    c.execute("""INSERT OR IGNORE INTO v3_workflow_due(project,sprint)
        SELECT s.project,s.sprint FROM sprints s LEFT JOIN v3_workflows w
          ON s.project=w.project AND s.sprint=w.sprint
        WHERE json_extract(s.state_json,'$.legacy_status')='failed' AND (
          EXISTS(SELECT 1 FROM json_each(COALESCE(w.body,s.archive_json),'$.import_attempts') a
              WHERE json_extract(a.value,'$.status')='running')
          OR (w.body IS NULL AND EXISTS(SELECT 1 FROM json_each(s.archive_json,'$.recovery_records') r
              WHERE json_extract(r.value,'$.status')='pending' AND json_extract(r.value,'$.action')='RETRY_IMPORT'))
          OR EXISTS(SELECT 1 FROM json_each(w.body,'$.legacy_recoveries') r
              WHERE json_extract(r.value,'$.status')='pending' AND json_array_length(r.value,'$.pending')=1))""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_result_due(
        generation TEXT PRIMARY KEY REFERENCES attempts(generation), next_at REAL NOT NULL,
        attempts INTEGER NOT NULL,error TEXT)""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_workflow_events(
        project TEXT NOT NULL,sprint TEXT NOT NULL,seq INTEGER NOT NULL,body TEXT NOT NULL,
        PRIMARY KEY(project,sprint,seq), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")


def initial_domain(archive):
    """Retain graph/receipts, not old process, host workspace, token or secret records."""
    _require(isinstance(archive.get("workflow"),dict) or archive.get("status")=="failed", "legacy workflow unavailable")
    fields = ("graph_revision","graph_revisions","workflow","result_receipts","review_assignments","reviews")
    domain = {k: deepcopy(archive[k]) for k in fields}
    if domain["workflow"] is None:
        domain["workflow"]={"graph_revision":domain["graph_revision"],"occurrences":[],"transition_tokens":[]}
    for field in ("repairs","coordinator_contexts","import_attempts","scope_workflow"):
        if field in archive:
            domain[field]=deepcopy(archive[field])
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
    for field in ("repairs","coordinator_contexts","import_attempts","scope_workflow"):
        if field in archive and field not in domain:
            domain[field]=deepcopy(archive[field])
    if "scope_control" not in domain and isinstance(archive.get("scope_control"),dict):
        domain["scope_control"]=deepcopy(archive["scope_control"])
        domain["scope_execution_revision"]=int(archive.get("execution_revision") or 0)
    domain.setdefault("scope_execution_revision",int(archive.get("execution_revision") or 0))
    domain["historically_settled_contexts"]=[ctx["context_id"] for ctx in archive.get("coordinator_contexts",[]) if _is_rework_limit_context(ctx) or any(r.get("context_id")==ctx["context_id"] and _recovery_settles_context(archive,r) for r in archive.get("recovery_records",[]))]
    bind_scope(state,domain)
    return state,archive,domain


def scope_projection(state,domain):
    """Logical managed aggregate, with no old host paths or process receipts."""
    assignments=[]
    for a in state["assignments"]:
        meta=domain["assignment_meta"][a["assignment_id"]]
        if meta.get("internal_role"):
            # Internal jobs are controller-authorized, not graph roles.
            # Preserve only the identity needed to bind their human reviews.
            if any(r["source_assignment_id"]==a["assignment_id"] for r in domain["review_assignments"]):
                assignments.append({**a,"status":"completed","graph_revision":meta["graph_revision"],
                                    "rework_cycle":meta["rework_cycle"],"phase":"node","internal_role":meta["internal_role"]})
            continue
        actor=_node(domain,meta["graph_revision"],a["node_id"])["agent"]
        assignments.append({**a,"graph_revision":meta["graph_revision"],
                            "rework_cycle":meta["rework_cycle"],"agent_id":actor["id"],"agent_phone":actor["phone"],"phase":"node",
                            "occurrence":next((o["generation"] for o in domain["workflow"]["occurrences"] if o["occurrence_id"]==a["occurrence_id"]),None)})
    # Verifier reviews are real role assignments; internal jobs are not.
    ids={a["assignment_id"] for a in assignments}
    reviews=[r for r in domain["review_assignments"] if r["source_assignment_id"] in ids]
    contexts=domain.get("coordinator_contexts",[])
    settled=[{"context_id":r["context"],"status":"completed"} for r in domain.get("legacy_recoveries",[]) if r["status"]!="pending"]
    settled.extend({"context_id":ctx,"status":"completed"} for ctx in domain.get("historically_settled_contexts",[]))
    projection={"sprint_type":"managed_workspace_v1","status":state["legacy_status"],
                "sprint_id":state["sprint_id"],"execution_revision":domain.get("scope_execution_revision",0),
                "graph_revision":domain["graph_revision"],"graph_revisions":domain["graph_revisions"],
                "workflow":domain["workflow"],"assignments":assignments,
                "review_assignments":reviews,"scope_control":domain.get("scope_control"),
                "coordinator_contexts":contexts,"recovery_records":settled}
    if "scope_workflow" in domain:
        projection["scope_workflow"]=domain["scope_workflow"]
    return projection


def bind_scope(state,domain):
    """Reuse pure legacy scope binding rules on v3 logical identities only."""
    if isinstance(domain.get("scope_control"),dict):
        bind_new_assignments(scope_projection(state,domain))


def scope_binding(domain,assignment):
    return assignment_binding({"scope_control":domain.get("scope_control")},assignment)


def require_scope(domain,assignment,context):
    binding=scope_binding(domain,assignment)
    if binding is None:
        if context is not None:
            raise LegacyScopeControlError("SCOPE_CONTEXT_MISMATCH","Assignment has no scope binding")
        return {}
    require_exact_scope_context(context,binding)
    if acknowledgement_for_binding(domain["scope_control"],binding) is None:
        raise LegacyScopeControlError("SCOPE_ACK_REQUIRED","ACK current effective scope before execution",status_code=428)
    return {"scope_context":deepcopy(binding["scope_context"]),"scope_ack_id":acknowledgement_id(binding)}


def require_delivery(c,project,sprint,assignment):
    """Close the discovery/submit race inside the writer transaction."""
    row=c.execute("""SELECT status FROM v3_agent_deliveries WHERE project=? AND sprint=? AND assignment=?
        ORDER BY attempt DESC LIMIT 1""",(project,sprint,assignment)).fetchone()
    if row is not None and row[0]!="acked":
        raise LegacyScopeControlError("DELIVERY_ACK_REQUIRED","ACK the claimed task before submission",status_code=428)


def save(c,state,domain,event=None):
    validate_state(state)
    bind_scope(state,domain)
    project,sprint=state["project_id"],state["sprint_id"]
    previous=c.execute("SELECT state_json,archive_json FROM sprints WHERE project=? AND sprint=?",(project,sprint)).fetchone()
    old=c.execute("SELECT body FROM v3_workflows WHERE project=? AND sprint=?",(project,sprint)).fetchone()
    if previous:
        old_state=json.loads(previous[0])
        old_domain=json.loads(old[0]) if old else initial_domain(json.loads(previous[1]))
        for field in ("repairs","coordinator_contexts","import_attempts","scope_workflow"):
            if field not in old_domain and field in json.loads(previous[1]):
                old_domain[field]=json.loads(previous[1])[field]
        fields=("graph_revision","workflow","review_assignments","result_receipts","reviews","blockers","merge_gates","legacy_recoveries","import_attempts")
        if old_state!=state or any(old_domain.get(k)!=domain.get(k) for k in fields):
            domain["scope_execution_revision"]=max(domain.get("scope_execution_revision",0),
                old_domain.get("scope_execution_revision",json.loads(previous[1]).get("execution_revision",0))+1)
    c.execute("UPDATE sprints SET state_json=? WHERE project=? AND sprint=?",(canonical(state),project,sprint))
    c.execute("""INSERT INTO v3_workflows VALUES(?,?,?) ON CONFLICT(project,sprint)
                DO UPDATE SET body=excluded.body""",(project,sprint,canonical(domain)))
    pending_import=state["legacy_status"]=="failed" and (
        any(a["status"]=="running" for a in domain.get("import_attempts",[]))
        or any(i["status"]=="pending" and i.get("pending") for i in domain.get("legacy_recoveries",[])))
    if state["legacy_status"] != "active" and not pending_import:
        c.execute("DELETE FROM v3_workflow_due WHERE project=? AND sprint=?",(project,sprint))
    else:
        c.execute("INSERT INTO v3_workflow_due(project,sprint,next_at) VALUES(?,?,0) ON CONFLICT(project,sprint) DO UPDATE SET next_at=0",(project,sprint))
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


def submit_result(store, project, sprint, assignment, outcome, *, bundle=None, result_root=None, expected_head=None, request_fingerprint=None, scope_context=None):
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        a=record(state["assignments"],"assignment_id",assignment)
        require_delivery(c,project,sprint,assignment)
        scope_provenance=require_scope(domain,assignment,scope_context)
        if domain["assignment_meta"][assignment].get("internal_role"):
            from .managed_v3_integration import internal_result
            return internal_result(store,c,state,archive,domain,a,outcome,bundle=bundle,
                                   result_root=result_root,expected_head=expected_head,request_fingerprint=request_fingerprint)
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
            "result_commit":head,"from_commit":a["initial_head_commit"],"artifact":artifact,"accepted_at":now(),**scope_provenance,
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
                      result_keys,artifact,head,cycle=0,policy=None,identity_salt=None,internal_role=None,gate_id=None):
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
    if internal_role:
        _require(internal_role in ("resolver","verifier") and gate_id and policy,"invalid integration job")
        branch="nginx-qa-internal/merge-"+digest(gate_id)[:32] if internal_role=="resolver" else None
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
    if internal_role:
        domain["assignment_meta"][aid].update(internal_role=internal_role,merge_gate=gate_id)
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


def _merge_frozen_inputs(store, inputs, frozen):
    """Reproduce the legacy porcelain tree and exact ordered parent object.

    A frozen integration is not a sequence of unrelated two-parent commits.
    Git's commit-tree folds duplicate parents, so use the same canonical raw
    commit encoding as the legacy controller. All checkout/merge effects live
    in a disposable repository with no source configuration or hooks.
    """
    parents = [head for _, head in inputs]
    _require(len(parents) >= 2 and len(set(parents)) > 1 and
             frozen.get("strategy") == "merge_no_ff", "invalid legacy integration parents")
    _require(parents == [p["commit"] for p in frozen["parents"]], "legacy integration parents changed")
    from .managed_runtime_v3 import file_digest
    for artifact, _ in inputs:
        _require(file_digest(store.artifacts/(artifact+".bundle")) == artifact, "integration artifact digest mismatch")
    first, head = inputs[0]
    with bundle_repo(store.artifacts/(first+".bundle"), head=head, scratch=store.scratch) as (repo, _):
        for index, (artifact, expected) in enumerate(inputs[1:], 1):
            ref = "refs/heads/input"+str(index)
            git(repo, "fetch", "--no-tags", str((store.artifacts/(artifact+".bundle")).absolute()), "HEAD:"+ref)
            _require(git(repo, "rev-parse", ref).stdout.decode("ascii").strip() == expected,
                     "integration artifact HEAD mismatch")
        env = git_env()
        env.update(GIT_AUTHOR_NAME=frozen["author_name"], GIT_AUTHOR_EMAIL=frozen["author_email"],
                   GIT_AUTHOR_DATE=frozen["author_timestamp"], GIT_COMMITTER_NAME=frozen["committer_name"],
                   GIT_COMMITTER_EMAIL=frozen["committer_email"], GIT_COMMITTER_DATE=frozen["committer_timestamp"],
                   LC_ALL="C", LANG="C")
        with tempfile.TemporaryDirectory(prefix="v3-frozen-merge-", dir=store.scratch) as name:
            work = Path(name)/"work"
            git(repo, "worktree", "add", "--detach", str(work), head)
            merge = git(work, "-c", "commit.gpgsign=false", "merge", "--no-ff", "--no-commit",
                        "--no-edit", *parents[1:], env=env, allowed=(0,1,2))
            if merge.returncode:
                raise ValueError("INTEGRATION_CONFLICT")
            tree = git(work, "write-tree").stdout.decode("ascii").strip()
            author = git(work, "var", "GIT_AUTHOR_IDENT", env=env).stdout.decode("utf-8").rstrip("\r\n")
            committer = git(work, "var", "GIT_COMMITTER_IDENT", env=env).stdout.decode("utf-8").rstrip("\r\n")
            _require(all(value and not any(ch in value for ch in "\r\n\0")
                         for value in (author, committer)), "legacy integration identity changed")
            content = "\n".join(["tree "+tree, *("parent "+parent for parent in parents),
                                  "author "+author, "committer "+committer, "", frozen["commit_message"]])+"\n"
            raw = Path(name)/"commit"
            raw.write_bytes(content.encode("utf-8"))
            current = git(repo, "hash-object", "-t", "commit", "-w", str(raw)).stdout.decode("ascii").strip()
            if frozen.get("integration_commit"):
                _require(frozen["integration_commit"]==current,"legacy integration commit changed")
            git(repo, "update-ref", "refs/heads/result", current)
            git(repo, "symbolic-ref", "HEAD", "refs/heads/result")
            bundle = Path(name)/"result.bundle"
            git(repo, "bundle", "create", str(bundle), "HEAD")
            return install_bundle(store, bundle, source_commit=head)


def merge_inputs(store, inputs, *, frozen=None):
    """Deterministic ordered merge using only isolated, verified objects."""
    if len({head for _,head in inputs})==1:
        _require(not frozen,"legacy merge parents unexpectedly identical")
        return inputs[0]
    if frozen:
        return _merge_frozen_inputs(store, inputs, frozen)
    if len(inputs)>2:
        # Preserve the exact declared vector, including duplicate result
        # commits, rather than substituting a chain of binary merges.
        return _merge_frozen_inputs(store,inputs,{"strategy":"merge_no_ff",
            "parents":[{"commit":head} for _,head in inputs],
            "author_name":"nginx-qa integration","author_email":"integration@nginxqa.invalid",
            "committer_name":"nginx-qa integration","committer_email":"integration@nginxqa.invalid",
            "author_timestamp":"2000-01-01T00:00:00+00:00","committer_timestamp":"2000-01-01T00:00:00+00:00",
            "commit_message":"Managed integration"})
    from .managed_runtime_v3 import file_digest
    for artifact, _ in inputs:
        _require(file_digest(store.artifacts/(artifact+".bundle")) == artifact, "integration artifact digest mismatch")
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
            _require(git(repo,"rev-parse",ref).stdout.decode("ascii").strip()==other,"integration artifact HEAD mismatch")
            merge=git(repo,"merge-tree","--write-tree",current,other,allowed=(0,1))
            if merge.returncode:
                raise ValueError("INTEGRATION_CONFLICT")
            tree=merge.stdout.decode("ascii").splitlines()[0]
            date="@"+str(max(int(git(repo,"show","-s","--format=%ct",commit).stdout) for commit in (current,other)))+" +0000"
            env.update(GIT_AUTHOR_DATE=date,GIT_COMMITTER_DATE=date)
            current=git(repo,"commit-tree",tree,"-p",current,"-p",other,"-m","Managed integration",env=env).stdout.decode("ascii").strip()
        git(repo,"update-ref","refs/heads/result",current)
        git(repo,"symbolic-ref","HEAD","refs/heads/result")
        with tempfile.TemporaryDirectory(prefix="v3-merge-",dir=store.scratch) as name:
            bundle=Path(name)/"result.bundle"
            git(repo,"bundle","create",str(bundle),"HEAD")
            return install_bundle(store,bundle,source_commit=head)


def review(store,project,sprint,review_id,reviewer,decision,feedback="",*,policies=None,scope_context=None):
    _require(decision in ("APPROVE","REJECT") and (decision!="REJECT" or bool(feedback.strip())),"invalid review decision")
    _require(len(feedback)<=16384 and not list(detect(feedback.encode(),"blob",SecretPolicy.configured())),
             "review feedback contains a possible credential or is too long")
    policies=policies or {}
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        r=record(domain["review_assignments"],"assignment_id",review_id)
        require_delivery(c,project,sprint,review_id)
        scope_provenance=require_scope(domain,review_id,scope_context)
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
                                  "feedback":feedback.strip(),"decided_at":now(),**scope_provenance})
        peers=[x for x in domain["review_assignments"] if x["result_key"]==r["result_key"]]
        meta=domain["assignment_meta"][a["assignment_id"]]
        revision=meta["graph_revision"]
        occurrence=record(domain["workflow"]["occurrences"],"occurrence_id",a["occurrence_id"])
        if meta.get("internal_role"):
            from .managed_v3_integration import internal_review
            return internal_review(c,state,domain,a,r,peers,occurrence)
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
    if divergent:
        from .managed_v3_integration import gate_id, require_acceptance
        gate=record(domain.get("merge_gates",[]),"id",gate_id(state,domain,target,selected))
        _require(gate["phase"]=="accepted" and gate["tokens"]==ids and gate["head"]==head
                 and gate["artifact"]==artifact and gate.get("verification_generation") and
                 len(gate.get("review_ids",[]))==2,"integration has no verified approval gate")
        require_acceptance(store,c,state,domain,gate)
        gate["phase"]="dispatched"
    occurrences=domain["workflow"]["occurrences"]
    generation=max((o["generation"] for o in occurrences if o["node_id"]==target),default=0)+1
    occ=managed_occurrence_id(sprint,revision,target,generation,ids)
    legacy_intent=any(i["target_node_id"]==target and i["trigger_token_ids"]==ids for i in domain.get("legacy_integrations",[]))
    aid=create_assignment(store,c,state,archive,domain,node_id=target,occurrence=occ,revision=revision,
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

    event_id=_stable_id("event-assignment",sprint,aid)
    ids_produced=[iid,wid] if divergent else [occ,aid,event_id]
    effect={"revision":revision,"target":target,"tokens":ids,"produced_record_ids":ids_produced}
    domain.setdefault("native_join_effects",[]).append(effect)
    finish_repaired_join(domain,effect)
    save(c,state,domain,{"kind":"ASSIGNMENT_SCHEDULED","node":target,"occurrence":occ,"event_id":event_id})
    return occ


def finish_repaired_join(domain,effect):
    for intent in domain.get("legacy_recoveries",[]):
        join=intent.get("repair_join")
        if intent["status"]=="pending" and join and all(join[k]==effect[k] for k in ("revision","target","tokens")):
            intent.update(status="completed",produced_record_ids=[join["repair_id"],*effect["produced_record_ids"]],completed_at=now())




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


def _recover_handoff(store,c,state,archive,domain,context,legacy):
    """Translate an already committed result-bound queue intent to native
    discovery. Only exact verified review/assignment bindings are eligible.
    A recovery receipt proves native availability, not consumer delivery/ACK.
    """
    if context.get("reason_code")!="HANDOFF_DELIVERY_FAILED" or context.get("failure_scope")!="recovery":
        return None
    key=legacy["parameters"].get("result_key")
    receipt=next((r for r in domain["result_receipts"] if r["result_key"]==key),None)
    if not receipt or receipt["assignment_id"]!=context.get("failed_assignment_id"):
        return None
    artifact,head=input_bundle(store,c,state,domain,key)
    from .managed_runtime_v3 import file_digest
    _require(file_digest(store.artifacts/(artifact+".bundle"))==artifact and head==receipt["result_commit"],
             "handoff result artifact unavailable")
    journal=next((j for j in archive.get("transition_journal",[]) if j.get("result_key")==key),{})
    relevant=[event for event in archive.get("outbox",[]) if event.get("payload",{}).get("result_key")==key
              or event["event_id"] in journal.get("outbox_event_ids",[])]
    if not relevant:
        return None
    mapped=[]
    for event in relevant:
        payload=event["payload"]
        if event["event_type"]=="REVIEW_ENQUEUE":
            target=next((r for r in domain["review_assignments"] if r["assignment_id"]==payload.get("review_assignment_id")),None)
            if not target or target["source_assignment_id"]!=receipt["assignment_id"] or target["result_key"]!=key or str(target["reviewer_phone"])!=str(payload.get("reviewer_phone")):
                return None
        elif event["event_type"]=="ASSIGNMENT_ENQUEUE":
            target=next((r for r in state["assignments"] if r["assignment_id"]==payload.get("assignment_id")),None)
            old_target=next((r for r in archive["assignments"] if r["assignment_id"]==payload.get("assignment_id")),None)
            if not target or not old_target or key not in old_target.get("source_result_keys",[]) or target["node_id"]!=payload.get("node_id"):
                return None
            actor=_node(domain,domain["assignment_meta"][target["assignment_id"]]["graph_revision"],target["node_id"])["agent"]
            if str(actor["phone"])!=str(payload.get("agent_phone")):
                return None
            workspace=record(state["workspaces"],"workspace_id",target["workspace_id"])
            if target["status"] in ("active","prepared") and (not workspace["artifact"] or
                    file_digest(store.artifacts/(workspace["artifact"]+".bundle"))!=workspace["artifact"]):
                return None
        else:
            return None
        mapped.append({"event_id":event["event_id"],"assignment_id":target["assignment_id"],
                       "status":"available" if target["status"] in ("active","prepared") else "settled"})
    domain.setdefault("native_handoffs",[]).extend(mapped)
    return [key,*(entry["event_id"] for entry in mapped)]


def resume_legacy_coordinator(store,c,state,archive,domain,policies,*,only_context=None):
    """Resume only already-authorized terminal/continue/rework decisions.

    All new state, branch lease transfer, receipt and due work commit in the
    caller's SQLite transaction. Unsupported or ambiguous actions remain
    blocked; no legacy queue, process, filesystem or credentials replay.
    """
    for intent in domain.get("legacy_recoveries",[]):
        if (only_context is not None and intent["context"]!=only_context) or intent["status"]!="pending" or len(intent["pending"])!=1:
            continue
        legacy=record(archive.get("recovery_records",[])+domain.get("v3_recovery_requests",[]),"recovery_id",intent["pending"][0])
        if intent.get("repair_join"):
            continue
        binding=scope_binding(domain,intent["context"])
        if binding is not None:
            supplied=legacy.get("scope_context")
            historical=legacy in archive.get("recovery_records",[])
            if historical and supplied is None:
                # Legacy verified ACK before recording the pending receipt,
                # but did not copy scope metadata into its recovery schema.
                # Adopt only the exact archived binding and pre-existing ACK.
                archived_binding=assignment_binding(archive,intent["context"])
                ack=acknowledgement_for_binding(archive.get("scope_control") or {},archived_binding) if archived_binding else None
                if (not ack or archived_binding["scope_context"]!=binding["scope_context"]
                        or not legacy.get("created_at") or not ack.get("acknowledged_at")
                        or ack["acknowledged_at"]>legacy["created_at"]):
                    continue
                supplied=archived_binding["scope_context"]
            try:
                proof=require_scope(domain,intent["context"],supplied)
            except LegacyScopeControlError:
                continue
            if not historical and any(legacy.get(k)!=v for k,v in proof.items()):
                continue
        action=legacy["action"]
        if action not in ("CONTINUE_NODE","ROUTE_REWORK","BLOCK_EXTERNAL","RETRY_HANDOFF","APPLY_REPAIR","RETRY_IMPORT"):
            continue
        context=record(domain.get("coordinator_contexts",[]),"context_id",intent["context"])
        if action in ("APPLY_REPAIR","RETRY_IMPORT"):
            fingerprint=recovery_request_fingerprint(context["context_id"],legacy["graph_revision"],action,legacy.get("import_attempt_id"),legacy.get("assignment_id"),legacy["parameters"],legacy.get("join_target"))
            _require(fingerprint==legacy["request_fingerprint"],"legacy recovery fingerprint mismatch")
            if action=="APPLY_REPAIR":
                _require(sum(context.get(k) is not None for k in ("import_attempt_id","failed_assignment_id","join_target"))==1,
                         "repair context must have exactly one target")
                from .managed_v3_repair import apply_repair
                _,rid=apply_repair(store,c,state,archive,domain,legacy["parameters"]["request"],context)
                produced=[rid]
                join=context.get("join_target")
                if join:
                    adopted=domain.get("repair_join_effects",{}).get(rid)
                    if adopted:
                        produced.extend(adopted)
                    else:
                        intent.update(recovery_id=legacy["recovery_id"],action=action,produced_record_ids=produced,
                            repair_join={"repair_id":rid,"revision":domain["graph_revision"],
                                         "target":join["target_node_id"],"tokens":join["trigger_token_ids"]})
                        domain["blockers"]=[b for b in domain["blockers"] if b.get("context")!=context["context_id"]]
                        save(c,state,domain,{"kind":"REPAIR_JOIN_PENDING","recovery":legacy["recovery_id"],"repair":rid})
                        return True
            else:
                from .managed_v3_import_recovery import retry_import
                produced=retry_import(store,c,state,archive,domain,context,legacy,policies)
            intent.update(status="completed",recovery_id=legacy["recovery_id"],action=action,produced_record_ids=produced,completed_at=now())
            domain["blockers"]=[b for b in domain["blockers"] if b.get("context")!=context["context_id"]]
            save(c,state,domain,{"kind":"LEGACY_RECOVERY_COMPLETED","recovery":legacy["recovery_id"],"action":action})
            return True
        aid=context.get("failed_assignment_id")
        if (not aid or context.get("join_target") is not None or context.get("import_attempt_id") is not None
                or legacy.get("assignment_id")!=aid or legacy["graph_revision"]!=domain["graph_revision"]):
            continue
        if action=="RETRY_HANDOFF":
            fingerprint=recovery_request_fingerprint(context["context_id"],legacy["graph_revision"],action,
                            legacy.get("import_attempt_id"),aid,legacy["parameters"],legacy.get("join_target"))
            _require(fingerprint==legacy["request_fingerprint"],"legacy recovery fingerprint mismatch")
            produced=_recover_handoff(store,c,state,archive,domain,context,legacy)
            if produced is None:
                continue
            intent.update(status="completed",recovery_id=legacy["recovery_id"],action=action,
                          produced_record_ids=produced,completed_at=now())
            domain["blockers"]=[b for b in domain["blockers"] if b.get("context")!=context["context_id"]]
            save(c,state,domain,{"kind":"LEGACY_RECOVERY_COMPLETED","recovery":legacy["recovery_id"],"action":action})
            return True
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


def submit_coordinator(store,project,sprint,context_id,coordinator,payload,policies):
    """Commit a new supported recovery against an existing frozen context.

    All effects and the idempotency receipt commit together. Unsupported
    imports/repairs or invalid context parameters never leave a pending
    placeholder or mutate the read-only legacy archive.
    """
    action=payload["action"]
    key=payload["idempotency_key"]
    params=payload["parameters"]
    fields={"CONTINUE_NODE":{"node_id","source_commit"},
            "ROUTE_REWORK":{"rejected_result_key","feedback"},
            "BLOCK_EXTERNAL":{"reason_code","operator_action"},
            "RETRY_HANDOFF":{"result_key"},"RETRY_IMPORT":{"failed_attempt_id","recovery_idempotency_key"},"APPLY_REPAIR":{"request"}}
    _require(action in fields and isinstance(key,str) and 1<=len(key)<=200 and
             isinstance(params,dict) and set(params)==fields[action] and
             (isinstance(params["request"],dict) if action=="APPLY_REPAIR" else all(isinstance(v,str) and v.strip() for v in params.values())),"unsupported or invalid recovery")
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        context=record(domain.get("coordinator_contexts",[]),"context_id",context_id)
        graph=_graph_revision(domain,context["graph_revision"])["definition"]
        actor=_node(domain,context["graph_revision"],graph["coordinator"]["node_id"])["agent"]
        _require(actor["id"]==coordinator,"coordinator identity mismatch")
        require_delivery(c,project,sprint,context_id)
        scope_provenance=require_scope(domain,context_id,payload.get("scope_context"))
        fingerprint=recovery_request_fingerprint(context_id,context["graph_revision"],action,
                       context.get("import_attempt_id"),context.get("failed_assignment_id"),params,context.get("join_target"))
        records=archive.get("recovery_records",[])+domain.get("v3_recovery_requests",[])
        existing=next((r for r in records if r["coordinator_id"]==coordinator and r["idempotency_key"]==key),None)
        intent=record(domain.get("legacy_recoveries",[]),"context",context_id)
        if existing:
            _require(existing["request_fingerprint"]==fingerprint and intent.get("recovery_id")==existing["recovery_id"]
                     and (intent["status"]=="completed" or intent.get("repair_join")),"recovery conflict")
            return {"recovery_id":existing["recovery_id"],"action":action,"status":"RECOVERY_COMPLETED" if intent["status"]=="completed" else "RECOVERY_PENDING",
                    "produced_record_ids":intent["produced_record_ids"],"deduplicated":True}
        _require(state["legacy_status"]==("failed" if action=="RETRY_IMPORT" else "active") and intent["status"]=="pending" and not intent["pending"],
                 "recovery conflict")
        rid=_stable_id("recovery",sprint,coordinator,key,fingerprint,compact=True)
        request={"recovery_id":rid,"coordinator_id":coordinator,"context_id":context_id,"graph_revision":context["graph_revision"],
                 "idempotency_key":key,"request_fingerprint":fingerprint,"action":action,"parameters":params,
                 "assignment_id":context.get("failed_assignment_id"),"import_attempt_id":context.get("import_attempt_id"),
                 "join_target":context.get("join_target"),**scope_provenance}
        domain.setdefault("v3_recovery_requests",[]).append(request)
        intent["pending"]=[rid]
        _require(resume_legacy_coordinator(store,c,state,archive,domain,policies,only_context=context_id) and intent.get("recovery_id")==rid
                 and (intent["status"]=="completed" or intent.get("repair_join")),"recovery cannot be safely applied")
        return {"recovery_id":rid,"action":action,"status":"RECOVERY_COMPLETED" if intent["status"]=="completed" else "RECOVERY_PENDING",
                "produced_record_ids":intent["produced_record_ids"],"deduplicated":False}


def reconcile_one(store,project,sprint,policies,integration=None):
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        if state["legacy_status"] not in ("active","failed"):
            return False
        if state["legacy_status"]=="failed":
            from .managed_v3_import_recovery import reconcile_import
            if reconcile_import(store,c,state,archive,domain,policies):
                return True
        if resume_legacy_coordinator(store,c,state,archive,domain,policies):
            return True
        if state["legacy_status"]!="active":
            return False
        if any(b["reason"].startswith("LEGACY_") for b in domain["blockers"]):
            return False
        from .managed_v3_integration import open_gate, progress_gate, conflict_seed
        if progress_gate(store,c,state,archive,domain,policies,integration):
            return True
        revision=domain["graph_revision"]
        tokens=domain["workflow"]["transition_tokens"]
        for target in sorted({t["target_node_id"] for t in tokens if t["status"]=="available"}):
            if (any(b.get("target")==target for b in domain["blockers"]) or
                any(g["target"]==target and g["phase"]!="dispatched" for g in domain.get("merge_gates",[]))):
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
                    if any(i.get("repair_join",{}).get("tokens")==ids and i["status"]=="pending" for i in domain.get("legacy_recoveries",[])):
                        context_id=_stable_id("context-join",sprint,revision,target,*ids,compact=True)
                        event_id=_stable_id("event-coordinator",context_id)
                        context={"context_id":context_id,"graph_revision":revision,"failure_scope":"integration",
                            "reason_code":"JOIN_SOURCE_DIVERGED","join_target":{"target_graph_revision":revision,
                            "target_node_id":target,"trigger_token_ids":ids,"integration_id":None},
                            "failed_assignment_id":None,"import_attempt_id":None,
                            "normalized_error":{"code":"JOIN_SOURCE_DIVERGED","message":"accepted parents have distinct commits"}}
                        domain.setdefault("coordinator_contexts",[]).append(context)
                        domain.setdefault("legacy_recoveries",[]).append({"context":context_id,"pending":[],"status":"pending"})
                        domain["blockers"].append({"reason":"LEGACY_COORDINATOR_REQUIRES_RECOVERY","context":context_id})
                        domain["blockers"].append({"reason":"JOIN_COMMIT_DIVERGENCE","target":target,"tokens":ids})
                        effect={"revision":revision,"target":target,"tokens":ids,"produced_record_ids":[context_id,event_id]}
                        domain.setdefault("native_join_effects",[]).append(effect)
                        finish_repaired_join(domain,effect)
                        save(c,state,domain,{"kind":"JOIN_SOURCE_DIVERGED","context":context_id,"event_id":event_id})
                        return True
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
                if str(exc)=="INTEGRATION_CONFLICT" and len(inputs)==2 and not frozen:
                    try:
                        artifact,head=conflict_seed(store,inputs)
                    except (ValueError,OSError):
                        pass  # preserve both tokens for explicit operator resolution
                    else:
                        open_gate(c,state,domain,target,selected,inputs,artifact,head,conflict=True)
                        return True
                # A durable explicit blocker, never consume tokens or discard
                # a parent result on Git conflict or unavailable artifact.
                reason=str(exc) if str(exc) in {"INTEGRATION_CONFLICT","JOIN_COMMIT_DIVERGENCE","INTEGRATION_SCOPE_AUTHORIZATION_REQUIRED"} else "INTEGRATION_ARTIFACT_UNAVAILABLE"
                domain["blockers"].append({"reason":reason,"tokens":ids,"target":target})
                save(c,state,domain,{"kind":"INTEGRATION_BLOCKED","reason":reason,"target":target})
                return True
            if divergent:
                open_gate(c,state,domain,target,selected,inputs,artifact,head)
            else:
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
        from .managed_v3_integration import open_gate, exact_inputs, verify_candidate
        from .managed_v3_integration import scope_authorization
        blockers=[b for b in domain["blockers"] if b.get("target")==target]
        gates=[g for g in domain.get("merge_gates",[]) if g["target"]==target and g["phase"]!="dispatched"]
        _require(_node(domain,domain["graph_revision"],target)["workspace"].get("join_strategy")=="merge_no_ff",
                 "graph does not authorize an integration merge")
        selected=ManagedContinuityRuntime._ready_tokens(domain,target)
        if gates:
            _require(len(gates)==1 and gates[0]["phase"] in ("awaiting_resolution","blocked"),
                     "active integration job or review cannot be overridden")
            gate=gates[0]
            selected,inputs=exact_inputs(store,c,state,domain,gate)
        else:
            _require(len(blockers)==1 and blockers[0]["reason"]=="INTEGRATION_CONFLICT" and
                     [t["token_id"] for t in selected]==blockers[0]["tokens"],
                     "target has no eligible merge conflict")
            inputs=[input_bundle(store,c,state,domain,t["result_key"]) for t in selected]
            gate=None
        with bundle_repo(bundle,scratch=store.scratch) as (repo,head):
            for _,parent in inputs:
                git(repo,"merge-base","--is-ancestor",parent,head)
        artifact,head=install_bundle(store,bundle)
        frozen=next((i for i in domain.get("legacy_integrations",[]) if i["target_node_id"]==target
                     and i["trigger_token_ids"]==[t["token_id"] for t in selected] and i["status"]=="PREPARED"),None)
        if frozen and frozen.get("integration_commit"):
            _require(head==frozen["integration_commit"],"legacy integration commit changed")
        if gate:
            _require(head!=gate.get("seed"),"unresolved seed is not a resolution")
            verify_candidate(store,gate,artifact,head)
            gate.update(phase="awaiting_verification",artifact=artifact,head=head,assignment=None,
                        scope_authorization=scope_authorization(domain))
            for field in ("error","verification_generation","verification_result","review_ids","ai_request"):
                gate.pop(field,None)
            save(c,state,domain,{"kind":"MERGE_RESOLUTION_PROPOSED","integration":gate["id"]})
        else:
            domain["blockers"].remove(blockers[0])
            gate=open_gate(c,state,domain,target,selected,inputs,artifact,head,manual=True)
            verify_candidate(store,gate,artifact,head)
        return {"integration_head":head,"verification_required":True}


def retry_integration(store,project,sprint,target):
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        blockers=[b for b in domain["blockers"] if b.get("target")==target]
        stale=[g for g in domain.get("merge_gates",[]) if g["target"]==target and g["phase"]=="blocked"
               and g.get("error")=="INTEGRATION_SCOPE_AUTHORIZATION_REQUIRED"]
        if stale:
            from .managed_v3_integration import scope_authorization,exact_inputs,verify_candidate
            _require(len(stale)==1,"ambiguous integration gate")
            gate=stale[0]
            exact_inputs(store,c,state,domain,gate)
            if gate.get("assignment"):
                assignment=record(state["assignments"],"assignment_id",gate["assignment"])
                _require(assignment["status"] not in ("active","reviews_pending"),"obsolete integration job is still active")
            phase="awaiting_resolution" if gate.get("seed")==gate["head"] else "awaiting_verification"
            if phase=="awaiting_verification":
                verify_candidate(store,gate,gate["artifact"],gate["head"])
            gate.update(phase=phase,scope_authorization=scope_authorization(domain),assignment=None)
            for field in ("error","verification_generation","verification_result","review_ids","ai_request","ai_policy"):
                gate.pop(field,None)
            save(c,state,domain,{"kind":"MERGE_SCOPE_REAUTHORIZED","integration":gate["id"]})
            return
        _require(len(blockers)==1 and blockers[0]["reason"]=="INTEGRATION_ARTIFACT_UNAVAILABLE",
                 "only unavailable artifact or stale scope authorization errors may be retried without a resolution")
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
            WHERE d.next_at<=? AND json_extract(s.state_json,'$.legacy_status') IN ('active','failed')
            ORDER BY d.next_at,d.project,d.sprint LIMIT ?""",(time.time(),limit)).fetchall()
        due=c.execute("""SELECT a.project,a.sprint,a.assignment,a.generation,a.spec_json,
                EXISTS(SELECT 1 FROM json_each(w.body,'$.assignment_meta') m
                  WHERE m.key=a.assignment AND json_extract(m.value,'$.internal_role') IS NOT NULL) internal,
                COALESCE(d.attempts,0) attempts
                FROM attempts a LEFT JOIN v3_result_due d ON a.generation=d.generation
                LEFT JOIN v3_workflows w ON w.project=a.project AND w.sprint=a.sprint
                WHERE a.phase='completed' AND (json_extract(a.spec_json,'$.job') IN
                    (SELECT value FROM json_each(?)) OR EXISTS(
                         SELECT 1 FROM json_each(w.body,'$.assignment_meta') m
                         WHERE m.key=a.assignment AND json_extract(m.value,'$.internal_role') IS NOT NULL
                           AND EXISTS(SELECT 1 FROM json_each(w.body,'$.merge_gates') g
                              WHERE json_extract(g.value,'$.assignment')=a.assignment
                              AND json_extract(g.value,'$.phase') IN ('resolving','verifying'))))
                AND NOT EXISTS(SELECT 1 FROM json_each(w.body,'$.merge_gates') g
                    WHERE json_extract(g.value,'$.assignment')=a.assignment
                      AND json_extract(g.value,'$.phase')='blocked')
                AND COALESCE(d.next_at,0)<=?
                AND NOT EXISTS(SELECT 1 FROM v3_results r
                    WHERE r.project=a.project AND r.sprint=a.sprint AND r.assignment=a.assignment)
                ORDER BY COALESCE(d.next_at,0),a.generation LIMIT ?""",
                (canonical(list(outcomes)),time.time(),limit)).fetchall()
    for row in due:
        spec=json.loads(row["spec_json"])
        try:
            submit_result(store,row["project"],row["sprint"],row["assignment"],("DONE" if row["internal"] else outcomes[spec["job"]]),result_root=result_root)
            with store.connect() as c:
                c.execute("DELETE FROM v3_result_due WHERE generation=?",(row["generation"],))
        except (ValueError,OSError):
            with store.connect() as c:
                c.execute("BEGIN IMMEDIATE")
                if row["internal"] and row["attempts"]>=2:
                    state,archive,domain=load(c,row["project"],row["sprint"])
                    a=record(state["assignments"],"assignment_id",row["assignment"])
                    if a["status"]=="active":
                        gate=record(domain["merge_gates"],"id",domain["assignment_meta"][a["assignment_id"]]["merge_gate"])
                        settle(c,state,domain,a,"blocked")
                        gate.update(phase="blocked",error="INTEGRATION_RESULT_VERIFICATION_FAILED")
                        save(c,state,domain,{"kind":"MERGE_GATE_BLOCKED","integration":gate["id"]})
                c.execute("""INSERT INTO v3_result_due VALUES(?,?,?,?)
                    ON CONFLICT(generation) DO UPDATE SET next_at=excluded.next_at,attempts=excluded.attempts,error=excluded.error""",
                    (row["generation"],time.time()+min(300,2**min(row["attempts"]+1,8)),
                     row["attempts"]+1,"RESULT_VERIFICATION_OR_EXPORT_FAILED"))
    progress=0
    for project,sprint in sprints:
        error=None
        try:
            progress+=int(reconcile_one(store,project,sprint,policies,config.get("integration")))
        except (ValueError,OSError,RuntimeError) as exc:
            code=getattr(exc,"code",None)
            error=code if code in {"IMPORT_RECOVERY_PLAN_REQUIRED","IMPORT_RECOVERY_SOURCE_REQUIRED","RECOVERY_CONFLICT",
                                   "REPAIR_SOURCE_UNAVAILABLE","REPAIR_SCOPE_AUTHORIZATION_REQUIRED"} else "WORKFLOW_RECONCILIATION_FAILED"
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
                "import_recovery_errors":[{"attempt_id":a["attempt_id"],"code":a["recovery_error_code"]} for a in domain.get("import_attempts",[]) if a.get("recovery_error_code")],
                "merge_gates":domain.get("merge_gates",[]),
                "native_handoffs":domain.get("native_handoffs",[]),
                "result_errors":[dict(r) for r in c.execute("""SELECT d.* FROM v3_result_due d JOIN attempts a
                    ON a.generation=d.generation WHERE a.project=? AND a.sprint=?""",(project,sprint))],
                "failed_attempts":[dict(r) for r in c.execute("SELECT generation,assignment,phase FROM attempts WHERE project=? AND sprint=? AND phase IN ('failed','uncertain','stopped')",(project,sprint))],
                "workflow_errors":[dict(r) for r in c.execute("SELECT error,attempts FROM v3_workflow_due WHERE project=? AND sprint=? AND error IS NOT NULL",(project,sprint))],
                "publications":[dict(r) for r in c.execute("SELECT id,assignment,branch,head,status,attempts,error FROM v3_publications WHERE project=? AND sprint=?",(project,sprint))]}
