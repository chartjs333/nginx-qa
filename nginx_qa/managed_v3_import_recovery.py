"""Retry a fully pinned failed import with native, not legacy, ownership."""
from copy import deepcopy
import hashlib
import sqlite3

from .managed_continuity import _stable_id, _graph_revision
from .managed_import import managed_schema_errors
from .managed_runtime_v3 import _require
from .managed_v3_workflow import create_assignment, now, record, _bundle_at_commit, save
from .managed_v3_scope import read_source
from .managed_v3_publication import bundle_repo
from .managed_git_safety import git
from .sprint_types import managed_occurrence_id, managed_graph_semantic_issues, canonical_json_sha256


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
    pinned=record(state.get("import_recovery",[])+domain.get("native_import_plans",[]),"attempt_id",parent_id)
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
    pinned=record(state.get("import_recovery",[])+domain.get("native_import_plans",[]),"attempt_id",child["attempt_id"])
    candidate,changed=deepcopy(state),deepcopy(domain)
    c.execute("SAVEPOINT native_import_activation")
    try:
        _activate(store,c,candidate,archive,changed,record(changed["import_attempts"],"attempt_id",child["attempt_id"]),pinned,policies)
        save(c,candidate,changed,{"kind":"IMPORT_RETRY_ACTIVATED","attempt":child["attempt_id"]})
    except (ValueError, OSError, sqlite3.IntegrityError):
        c.execute("ROLLBACK TO native_import_activation")
        c.execute("RELEASE native_import_activation")
        child.update(status="failed",phase="PREPARE",updated_at=now())
        context_id=_stable_id("context-import",state["sprint_id"],child["attempt_id"],compact=True)
        context={"context_id":context_id,"graph_revision":domain["graph_revision"],"failure_scope":"prepare",
                 "reason_code":"SPRINT_PREPARE_FAILED","import_attempt_id":child["attempt_id"],
                 "failed_assignment_id":None,"join_target":None,"source_commit":None,"result_commit":None,
                 "normalized_error":{"code":"SPRINT_PREPARE_FAILED","http_status":409,"phase":"PREPARE","issue_codes":[]}}
        domain.setdefault("coordinator_contexts",[]).append(context)
        domain["legacy_recoveries"].append({"context":context_id,"pending":[],"status":"pending"})
        domain["blockers"].append({"reason":"LEGACY_COORDINATOR_REQUIRES_RECOVERY","context":context_id})
        save(c,state,domain,{"kind":"IMPORT_RETRY_FAILED","attempt":child["attempt_id"],"context":context_id})
    else:
        c.execute("RELEASE native_import_activation")
    return True
