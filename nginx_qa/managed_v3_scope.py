"""Scope decisions over the native SQLite authority and immutable Git sources."""
from copy import deepcopy
import hashlib
import hmac
import json

from . import scope_workflow as flow, scope_runtime_adapters as adapters
from .legacy_scope_control import LegacyScopeControlError
from .managed_continuity import ManagedContinuityRuntime
from .managed_git_safety import git, GitOperationFailed, detect, SecretPolicy
from .managed_runtime_v3 import file_digest
from .managed_v3_publication import bundle_repo
from .managed_v3_workflow import load, save, scope_projection, now
from .scope_service import operation

IDENTITY_FIELDS=("assignment_id","agent_id","agent_phone","node_id","phase","occurrence","occurrence_id","source_assignment_id")


def identity_for(state, assignment):
    item=adapters.assignment_identity(state,assignment)
    if item.get("status")!="active":
        raise LegacyScopeControlError("SCOPE_ASSIGNMENT_NOT_ACTIVE","Active assignment required")
    return {k:deepcopy(item.get(k)) for k in IDENTITY_FIELDS}


def source_artifacts(c,state,domain):
    values=[(w["artifact"],w["head"]) for w in state["workspaces"] if w.get("artifact")]
    values.extend((r["artifact"],r["head"]) for r in state.get("result_artifacts",[]))
    values.extend((r["artifact"],r["head"]) for r in c.execute(
        "SELECT artifact,head FROM v3_results WHERE project=? AND sprint=?",(state["project_id"],state["sprint_id"])))
    values.extend((r["artifact"],r["head"]) for r in state.get("source_artifacts",[]))
    values.extend((r["artifact"],r["head"]) for r in domain.get("source_artifacts",[]))
    return list(dict.fromkeys(values))


def read_source(store,c,state,domain,commit,paths,limit):
    """Read only an exact ancestor from a project-bound verified bundle."""
    for artifact,head in source_artifacts(c,state,domain):
        bundle=store.artifacts/(artifact+".bundle")
        if bundle.is_symlink() or not bundle.is_file() or file_digest(bundle)!=artifact:
            continue
        with bundle_repo(bundle,head=head,scratch=store.scratch) as (repo,_):
            if git(repo,"merge-base","--is-ancestor",commit,head,allowed=(0,1,128)).returncode:
                continue
            content={}
            for path in paths:
                row=git(repo,"ls-tree","-z",commit,"--",":(literal)"+path).stdout
                if not row:
                    raise ValueError("SOURCE_FILE_NOT_FOUND")
                metadata,actual=row.rstrip(b"\0").split(b"\t",1)
                mode,kind,oid=metadata.split()
                if mode not in (b"100644",b"100755") or kind!=b"blob" or actual!=path.encode("utf-8"):
                    raise ValueError("SOURCE_FILE_NOT_REGULAR")
                size=int(git(repo,"cat-file","-s",oid.decode()).stdout)
                if size>limit:
                    raise ValueError("SOURCE_FILE_TOO_LARGE")
                content[path]=git(repo,"cat-file","blob",oid.decode()).stdout
            return content,artifact,head
    raise ValueError("SOURCE_COMMIT_NOT_AVAILABLE")


def control(protocol,project,sprint,action,request_id,body,token,operator,notification=None):
    store=protocol.store
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE" if action!="list" else "BEGIN")
        if not c.execute("SELECT 1 FROM sprints WHERE project=?",(project,)).fetchone():
            return None
        if not c.execute("SELECT 1 FROM sprints WHERE project=? AND sprint=?",(project,sprint)).fetchone():
            raise flow.ScopeDecisionError("SPRINT_NOT_FOUND",status_code=404)
        state,archive,domain=load(c,project,sprint)
        projection=scope_projection(state,domain)
        if action=="list":
            return flow.request_list(projection)
        if action!="create" and not operator:
            raise flow.ScopeDecisionError("OPERATOR_SESSION_REQUIRED",status_code=401)
        payload=ManagedContinuityRuntime.parse_body(body,"v3-scope-request")
        if action in ("create","decide"):
            ManagedContinuityRuntime._validate_schema(payload, "scope-change-request-v1.schema.json" if action=="create" else "scope-human-decision-v1.schema.json","v3-scope-request")
        def verify_role(phone,provided):
            protocol.authorize(c,provided,project,sprint,payload.get("assignment_id"),str(phone))
        def configured(phones):
            if any(not protocol.role_configured(project,sprint,phone) for phone in phones):
                raise LegacyScopeControlError("SCOPE_ROLE_TOKEN_REQUIRED","Configure every targeted role",status_code=409)
        def verify_source(entry,raw):
            source=deepcopy(raw)
            expected=source.get("sha256") if isinstance(source,dict) else None
            if isinstance(source,dict):
                source.setdefault("sha256","0"*64)
            source=flow.validate_source(source)
            if source["repository_key"].casefold()!=archive["repository"]["canonical_remote"].casefold():
                raise LegacyScopeControlError("SCOPE_REPOSITORY_MISMATCH","Source belongs to another repository")
            try:
                files,_,_=read_source(store,c,state,domain,source["commit"],[source["path"]],4*1024*1024)
            except (ValueError,GitOperationFailed) as exc:
                raise LegacyScopeControlError("SCOPE_SOURCE_UNAVAILABLE","Exact source document unavailable") from exc
            actual=hashlib.sha256(files[source["path"]]).hexdigest()
            if expected is not None and not hmac.compare_digest(actual,expected):
                raise LegacyScopeControlError("SCOPE_SOURCE_HASH_MISMATCH","Source hash does not match")
            source["sha256"]=actual
            return source
        # Never persist role tokens or probable secrets in the human ledger.
        decoded=json.dumps(payload,ensure_ascii=False).encode()
        if (token and (token.encode() in body or token.encode() in decoded)):
            raise flow.ScopeDecisionError("SCOPE_REQUEST_SECRET_REVIEW_REQUIRED",status_code=400)
        if list(detect(body,"blob",SecretPolicy.configured())) or list(detect(decoded,"blob",SecretPolicy.configured())):
            raise flow.ScopeDecisionError("SCOPE_REQUEST_SECRET_REVIEW_REQUIRED",status_code=400)
        changed,response=operation(projection,[],{},action,payload,request_id,now(),token,operator or "executor",
            notification=notification,identity_for=identity_for,verify_source=verify_source,verify_role_token=verify_role,
            require_role_tokens_configured=configured)
        if changed!=projection:
            for key in ("scope_control","scope_workflow"):
                if key in changed:
                    domain[key]=changed[key]
            domain["scope_execution_revision"]=adapters.execution_revision(changed)
            save(c,state,domain,{"kind":"SCOPE_"+action.upper(),"request":request_id or response.get("request_id")})
        return response


def request_context(protocol,project,assignment,token):
    with protocol.store.connect() as c:
        c.execute("BEGIN")
        if not c.execute("SELECT 1 FROM sprints WHERE project=?",(project,)).fetchone():
            return None
        matches=[entry for entry in protocol._bindings(c,project) if entry[4]["assignment_id"]==assignment]
        if len(matches)!=1:
            raise flow.ScopeDecisionError("SCOPE_ASSIGNMENT_NOT_FOUND",status_code=404)
        state,_,domain,_,_,phone=matches[0]
        protocol.authorize(c,token,project,state["sprint_id"],assignment,phone)
        candidate=scope_projection(state,domain)
        sprint=state["sprint_id"]
        return {"project_id":project,"sprint_id":sprint,"identity":identity_for(candidate,assignment),
            "expected_execution_revision":flow.execution_revision(candidate),"expected_scope_revision":flow.scope_revision(candidate),
            "endpoint":f"/api/v1/projects/{project}/sprints/{sprint}/scope-requests",
            "schema":"scope-change-request-v1.schema.json","mutated":False,
            "authorization":"Role token creates requests only; an operator records the decision."}


def stage_source(store,project,sprint,bundle):
    """Stage a verified project-source descendant or exact archived recovery pin.

    Older imports may need an independent manifest or require-exact-head
    object. A pending historical repair may need its exact source or committed
    integration object. Neither exception authorizes an arbitrary unrelated
    commit. No arbitrary network fetch from an executor request; GC and backup
    retain the verified source in the same native transaction as its reference.
    """
    from .managed_v3_publication import install_bundle
    from .managed_runtime_v3 import _require
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,archive,domain=load(c,project,sprint)
        anchor=archive.get("workspace_source_commit")
        _require(isinstance(anchor,str),"frozen workspace source unavailable")
        # Older packages may have pinned the manifest at a separate commit.
        # Accept that exact immutable object, not an arbitrary unrelated tip.
        with bundle_repo(bundle,scratch=store.scratch) as (repo,tip):
            exact=set()
            if state["legacy_status"]=="failed" and archive.get("workflow") is None:
                from .managed_v3_import_recovery import _entry_heads,_exact_head_policy
                exact.add(archive.get("identity",{}).get("commit"))
                exact.update(head for node,head in _entry_heads(archive,domain).items() if _exact_head_policy(domain,node))
            pending=[r for r in archive.get("recovery_records",[]) if r.get("status")=="pending" and r.get("action")=="APPLY_REPAIR"]
            exact.update(r["parameters"]["request"]["repair_source_commit"] for r in pending)
            vectors={(r["parameters"]["request"]["expected_revision"]+1,tuple(r["join_target"]["trigger_token_ids"]))
                     for r in pending if r.get("join_target")}
            exact.update(i.get("integration_commit") for i in archive.get("integrations",[]) if i.get("status")=="COMMITTED"
                         and (i["target_graph_revision"],tuple(i["trigger_token_ids"])) in vectors)
            separate_pinned=tip in exact
        artifact,head=install_bundle(store,bundle,source_commit=None if separate_pinned else anchor)
        item={"artifact":artifact,"head":head}
        sources=domain.setdefault("source_artifacts",[])
        replay=item in sources
        if not replay:
            sources.append(item)
            save(c,state,domain,{"kind":"SOURCE_STAGED","head":head,"artifact":artifact})
        return {**item,"deduplicated":replay}

def private_snapshot(protocol,project,sprint=None):
    """Trusted host only: detached logical data for the notification service."""
    with protocol.store.connect() as c:
        c.execute("BEGIN")
        ids=[r[0] for r in c.execute("SELECT sprint FROM sprints WHERE project=? ORDER BY sprint",(project,))]
        if not ids:
            return None
        if sprint is None:
            return {"sprints":ids}
        if sprint not in ids:
            raise flow.ScopeDecisionError("SPRINT_NOT_FOUND",status_code=404)
        state,_,domain=load(c,project,sprint)
        return {"state":scope_projection(state,domain)}


def stage_canonical_source(protocol,project,sprint,assignment,commit,bundle,token):
    """Private host uploads only from its operator-verified project checkout.

    Revalidate the active requester and exact object at the native authority.
    Neither a caller-supplied URL nor a host filesystem path crosses the socket.
    """
    from .managed_v3_publication import install_bundle
    store=protocol.store
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        state,_,domain=load(c,project,sprint)
        identity=identity_for(scope_projection(state,domain),assignment)
        protocol.authorize(c,token,project,sprint,assignment,str(identity["agent_phone"]))
        with bundle_repo(bundle,head=commit,scratch=store.scratch):
            pass
        artifact,head=install_bundle(store,bundle)
        item={"artifact":artifact,"head":head}
        sources=domain.setdefault("source_artifacts",[])
        if item not in sources:
            sources.append(item)
            save(c,state,domain,{"kind":"SCOPE_SOURCE_ACQUIRED","head":head,"artifact":artifact})
        return item
