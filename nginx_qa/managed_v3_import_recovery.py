"""Retry a fully pinned failed import with native, not legacy, ownership."""
from copy import deepcopy
import hashlib
import sqlite3

from .managed_continuity import _stable_id, _graph_revision, _node, ManagedContinuityError
from .managed_import import managed_schema_errors
from .managed_runtime_v3 import _require
from .managed_v3_workflow import create_assignment, now, record, _bundle_at_commit, save
from .managed_v3_scope import read_source
from .managed_v3_publication import bundle_repo
from .managed_git_safety import git
from .sprint_types import managed_occurrence_id, managed_graph_semantic_issues, canonical_json_sha256


def _entry_heads(archive,domain):
    definition=_graph_revision(domain,1)["definition"]
    execution=definition["execution"]
    entries=[execution["start_node"]] if execution["mode"]=="sequential" else execution["start_nodes"]
    source=archive.get("workspace_source_commit")
    if not isinstance(source,str) or len(source) not in (40,64) or any(x not in "0123456789abcdef" for x in source):
        raise ManagedContinuityError("IMPORT_RECOVERY_SOURCE_REQUIRED",409,"v3-import-recovery")
    heads={}
    for node_id in entries:
        node=_node(domain,1,node_id)
        workspace=node["workspace"]
        policy=workspace.get("git") or definition["git"]
        if workspace["access"]!="write" or policy["existing_branch_policy"] in ("create","reject_if_exists"):
            heads[node["id"]]=source
        elif policy["existing_branch_policy"]=="resume":
            # A resume branch could have advanced at the original preparation.
            # Never substitute the current branch or the frozen source.
            heads[node["id"]]=None
        else:
            heads[node["id"]]=policy.get("expected_branch_head")
    return heads


def _exact_head_policy(domain,node):
    definition=_graph_revision(domain,1)["definition"]
    workspace=_node(domain,1,node)["workspace"]
    policy=workspace.get("git") or definition["git"]
    return workspace["access"]=="write" and policy["existing_branch_policy"]=="require_exact_head"


def _generation(archive,domain,attempt):
    parents={}
    for r in archive.get("recovery_records",[])+domain.get("v3_recovery_requests",[]):
        if r.get("action")!="RETRY_IMPORT":
            continue
        for child in r.get("produced_record_ids",[]):
            parents[child]=r["parameters"]["failed_attempt_id"]
    for a in domain.get("import_attempts",[]):
        if a.get("recovery_of_attempt_id"):
            parents[a["attempt_id"]]=a["recovery_of_attempt_id"]
    aid=attempt["attempt_id"]
    seen=set()
    while aid in parents:
        _require(aid not in seen and len(seen)<100,"IMPORT_RECOVERY_LINEAGE_INVALID")
        seen.add(aid)
        aid=parents[aid]
    return attempt.get("recovery_generation",len(seen))


def pinned_plan(state,archive,domain,attempt):
    aid=attempt["attempt_id"]
    candidates=[p for p in state.get("import_recovery",[])+domain.get("native_import_plans",[]) if p["attempt_id"]==aid]
    if candidates:
        _require(all(p==candidates[0] for p in candidates),"IMPORT_RECOVERY_PLAN_CONFLICT")
        return candidates[0]
    heads=_entry_heads(archive,domain)
    if any(head is None for head in heads.values()):
        raise ManagedContinuityError("IMPORT_RECOVERY_PLAN_REQUIRED",409,"v3-import-recovery")
    return {"attempt_id":aid,"generation":_generation(archive,domain,attempt),
            "source_commit":archive["workspace_source_commit"],
            "plans":[{"node_id":node,"initial_head_commit":head} for node,head in heads.items()]}


def stage_plan(store,project,sprint,attempt_id,heads):
    """Explicit operator recovery of historical resume heads, never live refs."""
    from .managed_v3_workflow import load
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        _require(state["legacy_status"]=="failed" and archive.get("workflow") is None and not state["assignments"],
                 "IMPORT_RECOVERY_STATE_CONFLICT")
        attempt=record(domain["import_attempts"],"attempt_id",attempt_id)
        _require(attempt["status"] in ("failed","running") and attempt["identity"]==archive["identity"],"IMPORT_RECOVERY_ATTEMPT_CONFLICT")
        expected=_entry_heads(archive,domain)
        _require(isinstance(heads,dict) and set(heads)==set(expected),"IMPORT_RECOVERY_PLAN_CONFLICT")
        source=archive["workspace_source_commit"]
        for node,head in heads.items():
            _require(isinstance(head,str) and len(head)==len(source) and all(x in "0123456789abcdef" for x in head)
                     and expected[node] in (None,head),"IMPORT_RECOVERY_PLAN_CONFLICT")
            _,artifact,tip=read_source(store,c,state,domain,head,[],1)
            if not _exact_head_policy(domain,node):
                with bundle_repo(store.artifacts/(artifact+".bundle"),head=tip,scratch=store.scratch) as (repo,_):
                    git(repo,"merge-base","--is-ancestor",source,head)
        plan={"attempt_id":attempt_id,"generation":_generation(archive,domain,attempt),"source_commit":source,
              "plans":[{"node_id":node,"initial_head_commit":heads[node]} for node in expected]}
        existing=[p for p in state.get("import_recovery",[])+domain.get("native_import_plans",[]) if p["attempt_id"]==attempt_id]
        if existing:
            _require(all(p==plan for p in existing),"IMPORT_RECOVERY_PLAN_CONFLICT")
            return {**plan,"deduplicated":True}
        domain.setdefault("native_import_plans",[]).append(plan)
        save(c,state,domain,{"kind":"IMPORT_RECOVERY_PLAN_STAGED","attempt":attempt_id})
        return {**plan,"deduplicated":False}


def retry_import(store,c,state,archive,domain,context,request,policies):
    params=request["parameters"]
    _require(set(params)=={"failed_attempt_id","recovery_idempotency_key"},"invalid retry import")
    parent_id=params["failed_attempt_id"]
    key=params["recovery_idempotency_key"]
    _require(isinstance(key,str) and 1<=len(key)<=200 and context.get("import_attempt_id")==parent_id
             and not context.get("failed_assignment_id") and not context.get("join_target"),"retry import context mismatch")
    _require(state["legacy_status"]=="failed" and archive.get("workflow") is None and not state["assignments"]
             and domain["graph_revision"]==1,"retry import requires failed pre-activation state")
    attempts=domain["import_attempts"]
    parent=record(attempts,"attempt_id",parent_id)
    _require(parent["status"]=="failed" and not any(a["idempotency_key"]==key for a in attempts),"retry import conflict")
    pinned=pinned_plan(state,archive,domain,parent)
    source=pinned["source_commit"]
    _require(pinned["generation"]<100 and source==archive["workspace_source_commit"]
             and parent["identity"]==archive["identity"],"retry import provenance conflict")
    _require(not any(a["status"]=="running" for a in attempts),"another import retry is running")
    child_id=_stable_id("attempt",state["sprint_id"],parent_id,key,compact=True)
    # Match the legacy acceptance contract: a durable child and its completed
    # recovery receipt precede potentially expensive Git materialization.
    attempts.append({**deepcopy(parent),"attempt_id":child_id,"idempotency_key":key,"status":"running",
        "phase":"VALIDATE","recovery_of_attempt_id":parent_id,"recovery_generation":pinned["generation"]+1,
        "prepared_artifact_ids":[],"activation_response":None,"created_at":now(),"updated_at":now()})
    attempts[-1].pop("recovery_error_code",None)
    domain.setdefault("native_import_plans",[]).append({**deepcopy(pinned),"attempt_id":child_id,"generation":pinned["generation"]+1})
    return [child_id]


def _activate(store,c,state,archive,domain,child,pinned,policies):
    source=pinned["source_commit"]
    graph_revision=_graph_revision(domain,1)
    definition=graph_revision["definition"]
    _require(graph_revision["definition_sha256"]==canonical_json_sha256(definition)
             and not managed_schema_errors(definition,"managed-workspace-sprint-v1.schema.json",issue_code="MANAGED_MANIFEST_SCHEMA_INVALID")
             and not managed_graph_semantic_issues(definition),"invalid frozen import graph")
    identity=archive["identity"]
    manifest,_,_=read_source(store,c,state,domain,identity["commit"],[identity["manifest_path"]],4*1024*1024)
    original=manifest[identity["manifest_path"]]
    _require(hashlib.sha256(original).hexdigest()==identity["manifest_sha256"],"import manifest mismatch")
    # The archived definition is the validated legacy normalization of these
    # immutable manifest bytes. Recheck every pinned workspace file checksum.
    files,_,_=read_source(store,c,state,domain,source,[f["path"] for f in definition.get("files",[])],64*1024*1024)
    _require(all(hashlib.sha256(files[f["path"]]).hexdigest()==f["sha256"] for f in definition.get("files",[])),"import checksum mismatch")
    execution=definition["execution"]
    entries=[execution["start_node"]] if execution["mode"]=="sequential" else execution["start_nodes"]
    _require(len(pinned["plans"])==len(entries) and {p["node_id"] for p in pinned["plans"]}==set(entries),"import entry plan mismatch")
    workflow=domain["workflow"]
    _require(not workflow["occurrences"] and not workflow["transition_tokens"],"failed import has native workflow")
    state["legacy_status"]="active"
    workflow.update(execution_mode=execution["mode"],entry_node_ids=entries,entry_occurrence_ids=[])
    assignments=[]
    for node in entries:
        plan=record(pinned["plans"],"node_id",node)
        head=plan["initial_head_commit"]
        _,artifact,_=read_source(store,c,state,domain,head,[],1)
        artifact,head=_bundle_at_commit(store,artifact,head)
        expected=_entry_heads(archive,domain)[node]
        _require(expected in (None,head),"IMPORT_RECOVERY_PLAN_CONFLICT")
        if not _exact_head_policy(domain,node):
            with bundle_repo(store.artifacts/(artifact+".bundle"),head=head,scratch=store.scratch) as (repo,_):
                git(repo,"merge-base","--is-ancestor",source,head)
        occurrence=managed_occurrence_id(state["sprint_id"],1,node,1,[])
        aid=create_assignment(store,c,state,archive,domain,node_id=node,occurrence=occurrence,revision=1,
            source_kind="sprint_source",result_keys=[],artifact=artifact,head=head,policy=policies.get(node))
        # Preserve the distinction between the frozen source and initial head.
        a=record(state["assignments"],"assignment_id",aid)
        w=record(state["workspaces"],"workspace_id",a["workspace_id"])
        a["source_commit"]=w["source_commit"]=source
        if a["branch_lease_id"]:
            record(state["branch_leases"],"lease_id",a["branch_lease_id"])["source_commit"]=source
        workflow["entry_occurrence_ids"].append(occurrence)
        workflow["occurrences"].append({"occurrence_id":occurrence,"node_id":node,"graph_revision":1,
            "generation":1,"activation_policy":"entry","trigger_token_ids":[],"state":"active",
            "assignment_ids":[aid],"created_at":now(),"completed_at":None})
        assignments.append(aid)
    child.pop("recovery_error_code",None)
    child.update(status="succeeded",phase="ACTIVATE",
        prepared_artifact_ids=[a["workspace_id"] for a in state["assignments"]],
        activation_response={"sprint_id":state["sprint_id"],"assignment_ids":assignments,"runtime_kind":"native-isolated-pool"},
        updated_at=now())


def reconcile_import(store,c,state,archive,domain,policies):
    """Resume one durable running child; failed effects are rolled back atomically."""
    attempts=domain.get("import_attempts",[])
    children=[a for a in attempts if a["status"]=="running"]
    if not children:
        return False
    _require(len(children)==1 and state["legacy_status"]=="failed","ambiguous import retry")
    child=children[0]
    candidate,changed=deepcopy(state),deepcopy(domain)
    c.execute("SAVEPOINT native_import_activation")
    try:
        pinned=pinned_plan(state,archive,domain,child)
        _activate(store,c,candidate,archive,changed,record(changed["import_attempts"],"attempt_id",child["attempt_id"]),pinned,policies)
        save(c,candidate,changed,{"kind":"IMPORT_RETRY_ACTIVATED","attempt":child["attempt_id"]})
    except (ValueError, OSError, sqlite3.IntegrityError, ManagedContinuityError) as exc:
        c.execute("ROLLBACK TO native_import_activation")
        c.execute("RELEASE native_import_activation")
        code=exc.code if isinstance(exc,ManagedContinuityError) else (
            "IMPORT_RECOVERY_SOURCE_REQUIRED" if str(exc)=="SOURCE_COMMIT_NOT_AVAILABLE" else "SPRINT_PREPARE_FAILED")
        child.update(status="failed",phase="PREPARE",updated_at=now())
        child["recovery_error_code"]=code
        context_id=_stable_id("context-import",state["sprint_id"],child["attempt_id"],compact=True)
        context={"context_id":context_id,"graph_revision":domain["graph_revision"],"failure_scope":"prepare",
                 "reason_code":"SPRINT_PREPARE_FAILED","import_attempt_id":child["attempt_id"],
                 "failed_assignment_id":None,"join_target":None,"source_commit":None,"result_commit":None,
                 "normalized_error":{"code":"SPRINT_PREPARE_FAILED","http_status":409,"phase":"PREPARE","issue_codes":[code]}}
        domain.setdefault("coordinator_contexts",[]).append(context)
        domain["legacy_recoveries"].append({"context":context_id,"pending":[],"status":"pending"})
        domain["blockers"].append({"reason":"LEGACY_COORDINATOR_REQUIRES_RECOVERY","context":context_id})
        save(c,state,domain,{"kind":"IMPORT_RETRY_FAILED","attempt":child["attempt_id"],"context":context_id})
    else:
        c.execute("RELEASE native_import_activation")
    return True
