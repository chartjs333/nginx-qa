"""Native future-graph repair. A repair never bypasses the merge verifier."""
from copy import deepcopy
import hashlib

from .managed_continuity import ManagedContinuityRuntime, ManagedContinuityError, _graph_revision, _node, _stable_id, _allowed_outcomes, _outcome_target
from .managed_import import managed_schema_errors
from .sprint_types import apply_managed_repair_patch, managed_graph_semantic_issues, repair_request_fingerprint, canonical_json_sha256, managed_integration_id, managed_integration_workspace_id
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
        if context and domain["graph_revision"]<existing["to_revision"]:
            error("RECOVERY_CONFLICT")
        response={**existing["response"],"deduplicated":True}
        repair_id=existing["repair_id"]
        applied=_graph_revision(domain,existing["to_revision"])
        candidate=applied["definition"]
        try:
            materialized=apply_managed_repair_patch(_graph_revision(domain,revision)["definition"],patch)
        except (ValueError,KeyError,TypeError):
            error("RECOVERY_CONFLICT")
        if (existing["from_revision"]!=revision or existing["to_revision"]!=revision+1
                or existing["patch"]!=patch or existing["repair_source_commit"]!=commit
                or applied.get("repair_id")!=repair_id or applied.get("source")!="repair"
                or applied.get("artifact_source_commit")!=commit
                or canonical_json_sha256(candidate)!=canonical_json_sha256(materialized)):
            error("RECOVERY_CONFLICT")
    else:
        if state["legacy_status"]!="active" or domain["graph_revision"]!=revision:
            error("GRAPH_REVISION_CONFLICT")
        # A running merge has a pinned graph and parent vector; never revise it
        # underneath a resolver or verifier.
        if any(g["phase"]!="dispatched" for g in domain.get("merge_gates",[])):
            error("REPAIR_INTEGRATION_IN_PROGRESS")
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
        amendment=active_amendment(domain.get("scope_control") or {})
        if amendment:
            old_nodes={n["id"]:n for n in _graph_revision(domain,revision)["definition"]["nodes"]}
            # A repair may alter execution routing, but cannot silently remove
            # or replace an actor whose effective role was human-authorized.
            old_reviewers={r["id"]:r for r in _graph_revision(domain,revision)["definition"]["execution"]["reviewers"]}
            reviewers={r["id"]:r for r in candidate["execution"]["reviewers"]}
            if (any(n not in nodes or nodes[n].get("agent")!=old_nodes[n].get("agent")
                    for n in amendment.get("node_overrides",{})) or
                    any(r not in reviewers or reviewers[r]!=old_reviewers.get(r) for r in amendment.get("reviewer_overrides",{}))):
                error("REPAIR_SCOPE_AUTHORIZATION_REQUIRED")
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
        new_target=_node(domain,revision+1,target)
        if (join["target_graph_revision"]!=context["graph_revision"] or
            old_target.get("activation_policy","all_parents")!="all_parents" or new_target.get("activation_policy","all_parents")!="all_parents" or
            old_target.get("join_parent_order")!=new_target.get("join_parent_order") or
            ManagedContinuityRuntime._inbound_parent_ids(old,target)!=ManagedContinuityRuntime._inbound_parent_ids(candidate,target)):
            error("REPAIR_PATCH_CONFLICT")
        # An immutable legacy repair may already have created an exact join
        # effect. The same legacy verifier checks identities and provenance.
        historical=next((r for r in archive.get("repairs",[]) if r["repair_id"]==repair_id),None)
        if historical:
            adopted=ManagedContinuityRuntime._existing_repaired_join_effect(
                state["project_id"],sprint,archive,context,to_revision=revision+1,correlation="v3-graph-repair")
            if adopted:
                # A historical committed integration is adopted only with its
                # real Git object, not merely an archived list of parent IDs.
                integration=next((i for i in archive.get("integrations",[]) if i["integration_id"]==adopted[0]),None)
                if integration and integration["status"]=="COMMITTED":
                    from .managed_v3_publication import bundle_repo
                    from .managed_git_safety import git
                    head=integration["integration_commit"]
                    try:
                        _,artifact,tip=read_source(store,c,state,domain,head,[],1)
                        with bundle_repo(store.artifacts/(artifact+".bundle"),head=tip,scratch=store.scratch) as (repo,_):
                            raw=git(repo,"cat-file","-p",head).stdout.split(b"\n\n",1)[0]
                        parents=[line[7:].decode("ascii") for line in raw.splitlines() if line.startswith(b"parent ")]
                    except (ValueError,OSError):
                        error("REPAIR_SOURCE_UNAVAILABLE")
                    if parents!=[p["commit"] for p in integration["parents"]]:
                        error("RECOVERY_CONFLICT")
                # PREPARED integrations still reconcile through the native gate;
                # committed legacy effects must not be recreated.
                domain.setdefault("repair_join_effects",{})[repair_id]=list(adopted)
                return response,repair_id
        # A direct native repair may have already dispatched this exact join,
        # even if a later graph revision now exists.
        effects=domain.get("native_join_effects",[])
        effect=next((e for e in effects if e["revision"]==revision+1 and e["target"]==target
                     and e["tokens"]==join["trigger_token_ids"]),None)
        if effect:
            domain.setdefault("repair_join_effects",{})[repair_id]=effect["produced_record_ids"]
            return response,repair_id
        if domain["graph_revision"]!=revision+1:
            error("RECOVERY_CONFLICT")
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
