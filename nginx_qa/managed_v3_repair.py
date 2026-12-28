"""Native future-graph repair. A repair never bypasses the merge verifier."""
from copy import deepcopy
import hashlib

from .managed_continuity import ManagedContinuityRuntime, ManagedContinuityError, _graph_revision, _node, _stable_id, _allowed_outcomes, _outcome_target
from .managed_import import managed_schema_errors
from .sprint_types import apply_managed_repair_patch, managed_graph_semantic_issues, repair_request_fingerprint, canonical_json_sha256
from .legacy_scope_control import active_amendment
from .managed_v3_workflow import load, save, now, scope_projection
from .managed_v3_scope import read_source
from .managed_git_safety import detect, SecretPolicy
from .managed_runtime_v3 import canonical


def error(code,status=409):
    raise ManagedContinuityError(code,status,"v3-graph-repair")


def apply_repair(store,c,state,archive,domain,request,context=None):
    ManagedContinuityRuntime._validate_schema(request,"repair-sprint-v1.schema.json","v3-graph-repair")
    if list(detect(canonical(request).encode(),"blob",SecretPolicy.configured())):
        error("REPAIR_PATCH_CONFLICT")
    sprint=state["sprint_id"]
    revision=request["expected_revision"]
    commit=request["repair_source_commit"]
    patch=request["patch"]
    key=request["idempotency_key"]
    fingerprint=repair_request_fingerprint(sprint,revision,commit,patch)
    repairs=domain.setdefault("repairs",[])
    existing=next((r for r in repairs if r["idempotency_key"]==key),None)
    if existing:
        if existing["request_fingerprint"]!=fingerprint:
            error("IDEMPOTENCY_KEY_CONFLICT")
        if context and domain["graph_revision"]!=existing["to_revision"]:
            error("RECOVERY_CONFLICT")
        response={**existing["response"],"deduplicated":True}
        repair_id=existing["repair_id"]
        candidate=_graph_revision(domain,existing["to_revision"])["definition"]
    else:
        if state["legacy_status"]!="active" or domain["graph_revision"]!=revision:
            error("GRAPH_REVISION_CONFLICT")
        # A running merge has a pinned graph and parent vector; never revise it
        # underneath a resolver or verifier.
        if any(g["phase"]!="dispatched" for g in domain.get("merge_gates",[])):
            error("REPAIR_INTEGRATION_IN_PROGRESS")
        if active_amendment(domain.get("scope_control") or {}):
            error("REPAIR_SCOPE_AUTHORIZATION_REQUIRED")
        projection=scope_projection(state,domain)
        issue=ManagedContinuityRuntime._repair_immutable_issue(projection,patch)
        if issue:
            error(issue)
        try:
            candidate=apply_managed_repair_patch(_graph_revision(domain,revision)["definition"],patch)
        except ValueError:
            error("REPAIR_PATCH_CONFLICT")
        if (managed_schema_errors(candidate,"managed-workspace-sprint-v1.schema.json",issue_code="MANAGED_MANIFEST_SCHEMA_INVALID")
                or managed_graph_semantic_issues(candidate)):
            error("REPAIR_PATCH_CONFLICT")
        nodes={n["id"]:n for n in candidate["nodes"]}
        for a in projection["assignments"]:
            if a["status"] not in ("prepared","active","reviews_pending"):
                continue
            old=_graph_revision(domain,a["graph_revision"])["definition"]
            outcomes=_allowed_outcomes(_node(domain,a["graph_revision"],a["node_id"]))
            if a["status"]=="reviews_pending":
                outcomes=[r["outcome"] for r in domain["result_receipts"] if r["assignment_id"]==a["assignment_id"]]
            for outcome in outcomes:
                target=_outcome_target(old,a["node_id"],outcome)
                if target not in nodes:
                    error("REPAIR_LIVE_ASSIGNMENT_TARGET_INVALID")
                if nodes[target].get("type","task")=="task" and a["node_id"] not in ManagedContinuityRuntime._inbound_parent_ids(candidate,target):
                    error("REPAIR_LIVE_ASSIGNMENT_TARGET_INELIGIBLE")
        for token in domain["workflow"]["transition_tokens"]:
            if token["status"]=="available" and token["target_node_id"] not in nodes:
                error("REPAIR_PATCH_CONFLICT")
        try:
            files,artifact,head=read_source(store,c,state,domain,commit,[f["path"] for f in candidate.get("files",[])],64*1024*1024)
        except ValueError:
            error("REPAIR_SOURCE_UNAVAILABLE")
        if any(hashlib.sha256(files[f["path"]]).hexdigest()!=f["sha256"] for f in candidate.get("files",[])):
            error("REPAIR_PATCH_CONFLICT")
        # Keep source objects live for the full lifetime of the revision.
        sources=domain.setdefault("source_artifacts",[])
        if {"artifact":artifact,"head":head} not in sources:
            sources.append({"artifact":artifact,"head":head})
        repair_id=_stable_id("repair",sprint,key,fingerprint)
        response={"sprint_id":sprint,"from_revision":revision,"graph_revision":revision+1,"repair_source_commit":commit,"deduplicated":False}
        repairs.append({"repair_id":repair_id,"from_revision":revision,"to_revision":revision+1,
            "repair_source_commit":commit,"idempotency_key":key,"request_fingerprint":fingerprint,
            "patch":deepcopy(patch),"response":deepcopy(response),"created_at":now()})
        domain["graph_revisions"].append({"revision":revision+1,"definition_sha256":canonical_json_sha256(candidate),
            "definition":candidate,"artifact_source_commit":commit,"created_at":now(),"source":"repair","repair_id":repair_id})
        domain["graph_revision"]=domain["workflow"]["graph_revision"]=revision+1
        for token in domain["workflow"]["transition_tokens"]:
            if token["status"]=="available" and nodes[token["target_node_id"]].get("type")=="terminal":
                token.update(status="terminal",target_graph_revision=revision+1,consumed_by_occurrence_id=None)
    if context and context.get("join_target"):
        join=context["join_target"]
        target=join["target_node_id"]
        old=_graph_revision(domain,context["graph_revision"])["definition"]
        old_target=_node(domain,context["graph_revision"],target)
        new_target=_node(domain,domain["graph_revision"],target)
        if (join["target_graph_revision"]!=context["graph_revision"] or
            old_target.get("activation_policy","all_parents")!="all_parents" or new_target.get("activation_policy","all_parents")!="all_parents" or
            old_target.get("join_parent_order")!=new_target.get("join_parent_order") or
            ManagedContinuityRuntime._inbound_parent_ids(old,target)!=ManagedContinuityRuntime._inbound_parent_ids(candidate,target)):
            error("REPAIR_PATCH_CONFLICT")
        selected=ManagedContinuityRuntime._ready_tokens(domain,target)
        if [t["token_id"] for t in selected]!=join["trigger_token_ids"]:
            error("REPAIR_PATCH_CONFLICT")
        # The scheduler re-materializes the repaired join from these exact
        # tokens. Divergent inputs still must pass the independent merge gate.
        domain["blockers"]=[b for b in domain["blockers"] if not (b.get("target")==target and b.get("tokens")==join["trigger_token_ids"])]
        for integration in domain.get("legacy_integrations",[]):
            if integration["target_node_id"]==target and integration["trigger_token_ids"]==join["trigger_token_ids"] and integration["status"] in ("CONFLICT","FAILED"):
                integration["status"]="SUPERSEDED_BY_REPAIR"
    return response,repair_id


def repair(store,sprint,request):
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        projects=c.execute("SELECT project FROM sprints WHERE sprint=?",(sprint,)).fetchall()
        if not projects:
            return None
        if len(projects)!=1:
            error("GRAPH_REVISION_CONFLICT")
        state,archive,domain=load(c,projects[0][0],sprint)
        response,repair_id=apply_repair(store,c,state,archive,domain,request)
        if not response["deduplicated"]:
            save(c,state,domain,{"kind":"GRAPH_REPAIRED","repair":repair_id})
        return response
