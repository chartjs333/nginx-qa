"""Durable P0 merge gate: resolve -> exact native verification -> two reviews.

Only controller-configured finite native jobs may resolve or verify an
integration. The original parent tokens stay available but reserved by this
gate until verification and both reviewer receipts commit.
"""
from __future__ import annotations

from pathlib import Path
import tempfile
import time
import json

from .managed_git_safety import git, git_env
from .managed_runtime_v3 import _require, digest, file_digest, TERMINAL
from .managed_v3_publication import bundle_repo, install_bundle
from .legacy_scope_control import active_amendment
from .managed_continuity import ManagedContinuityRuntime
from .sprint_types import managed_integration_id


def gate_id(state, domain, target, selected):
    return managed_integration_id(state["sprint_id"], domain["graph_revision"], target,
                                  [t["token_id"] for t in selected])


def conflict_seed(store, inputs):
    """A private *unaccepted* conflict snapshot with both exact Git parents.

    The resolver can inspect its two parents and conflict-marker tree. Never
    publish it or interpret the existence of a commit as a successful merge.
    Octopus conflicts require explicit operator resolution, not a lossy seed.
    """
    _require(len(inputs)==2, "automatic resolver requires exactly two parents")
    for artifact, _ in inputs:
        _require(file_digest(store.artifacts/(artifact+".bundle"))==artifact,
                 "integration artifact digest mismatch")
    (first,head),(second,other)=inputs
    with bundle_repo(store.artifacts/(first+".bundle"),head=head,scratch=store.scratch) as (repo,_):
        git(repo,"fetch","--no-tags",str((store.artifacts/(second+".bundle")).absolute()),"HEAD:refs/heads/other")
        _require(git(repo,"rev-parse","refs/heads/other").stdout.decode().strip()==other,"integration artifact HEAD mismatch")
        merge=git(repo,"merge-tree","--write-tree",head,other,allowed=(0,1))
        _require(merge.returncode==1,"conflict input changed")
        tree=merge.stdout.splitlines()[0].decode("ascii")
        env=dict(git_env(),GIT_AUTHOR_NAME="nginx-qa unresolved integration",
                 GIT_AUTHOR_EMAIL="integration@nginxqa.invalid",
                 GIT_COMMITTER_NAME="nginx-qa unresolved integration",
                 GIT_COMMITTER_EMAIL="integration@nginxqa.invalid",
                 GIT_AUTHOR_DATE="2000-01-01T00:00:00+00:00",
                 GIT_COMMITTER_DATE="2000-01-01T00:00:00+00:00")
        seed=git(repo,"commit-tree",tree,"-p",head,"-p",other,"-m",
                 "UNRESOLVED merge candidate - must not publish",env=env).stdout.decode().strip()
        git(repo,"update-ref","refs/heads/result",seed)
        git(repo,"symbolic-ref","HEAD","refs/heads/result")
        with tempfile.TemporaryDirectory(prefix="v3-conflict-",dir=store.scratch) as tmp:
            path=Path(tmp)/"seed.bundle"
            git(repo,"bundle","create",str(path),"HEAD")
            return install_bundle(store,path,source_commit=head)


def scope_authorization(domain):
    """Pin the operator-approved amendment, not the mutable ACK ledger."""
    control=domain.get("scope_control") or {}
    amendment=active_amendment(control)
    if amendment is None:
        _require(not control.get("active_amendment_id"),"INTEGRATION_SCOPE_AUTHORIZATION_REQUIRED")
        return None
    return {"amendment_id":amendment["amendment_id"],
            "effective_revision":amendment["effective_revision"],"sha256":digest(amendment)}


def require_scope_authorization(domain,gate):
    _require(gate.get("scope_authorization")==scope_authorization(domain),
             "INTEGRATION_SCOPE_AUTHORIZATION_REQUIRED")


def open_gate(c,state,domain,target,selected,inputs,artifact,head,*,conflict=False,manual=False):
    from .managed_v3_workflow import save
    iid=gate_id(state,domain,target,selected)
    gates=domain.setdefault("merge_gates",[])
    _require(not any(g["id"]==iid or (g["target"]==target and g["phase"]!="dispatched") for g in gates),
             "integration gate already exists")
    gate={"id":iid,"target":target,"revision":domain["graph_revision"],
          "tokens":[t["token_id"] for t in selected],"parents":[h for _,h in inputs],
          "artifact":artifact,"head":head,"phase":"awaiting_resolution" if conflict else "awaiting_verification",
          "scope_authorization":scope_authorization(domain),
          "seed":head if conflict else None,"conflict_resolution":conflict or manual,"assignment":None,"resolver_job":None,"verifier_job":None}
    gates.append(gate)
    save(c,state,domain,{"kind":"MERGE_GATE_OPENED","integration":iid,"phase":gate["phase"]})
    return gate


def exact_inputs(store,c,state,domain,gate):
    from .managed_v3_workflow import input_bundle
    _require(domain["graph_revision"]==gate["revision"],"integration graph revision changed")
    tokens=ManagedContinuityRuntime._ready_tokens(domain,gate["target"])
    _require([t["token_id"] for t in tokens]==gate["tokens"],"integration parent tokens changed")
    inputs=[input_bundle(store,c,state,domain,t["result_key"]) for t in tokens]
    _require([h for _,h in inputs]==gate["parents"],"integration parents changed")
    return tokens,inputs


def progress_gate(store,c,state,archive,domain,policies,config):
    """Advance at most one durable gate step, never consume pending parents."""
    from .managed_v3_workflow import create_assignment, record, save, schedule_join, settle
    config=config or {}
    _require(isinstance(config,dict) and set(config)<={"resolver","verifier","ai"},"invalid integration policy")
    from . import managed_v3_ai as ai
    policy_ai=ai.policy_for(config,archive)
    collided=False
    if policy_ai and "phone" in policy_ai:
        from .managed_continuity import _graph_revision
        definition=_graph_revision(domain,domain["graph_revision"])["definition"]
        actors=[n["agent"] for n in definition["nodes"] if "agent" in n]+definition["execution"]["reviewers"]
        collided=policy_ai["phone"] in {str(a["phone"]) for a in actors}
    for gate in domain.get("merge_gates",[]):
        phase=gate["phase"]
        if phase in ("dispatched","blocked"):
            continue
        exact_inputs(store,c,state,domain,gate)
        if gate.get("scope_authorization")!=scope_authorization(domain):
            # Do not dispatch an obsolete candidate, even when both reviews
            # have previously approved it. Let a running native job reach a
            # terminal state before releasing its assignment/lease.
            aid=gate.get("assignment")
            if aid:
                a=record(state["assignments"],"assignment_id",aid)
                if a["status"] in ("active","reviews_pending"):
                    row=c.execute("SELECT phase FROM attempts WHERE project=? AND sprint=? AND assignment=?",
                                  (state["project_id"],state["sprint_id"],aid)).fetchone()
                    if row and row[0] not in TERMINAL:
                        continue
                    for r in domain["review_assignments"]:
                        if r["source_assignment_id"]==aid and r["status"]=="active":
                            r["status"]="cancelled"
                    settle(c,state,domain,a,"blocked")
                    record(domain["workflow"]["occurrences"],"occurrence_id",a["occurrence_id"])["state"]="blocked"
            gate.update(phase="blocked",error="INTEGRATION_SCOPE_AUTHORIZATION_REQUIRED")
            if gate.get("ai_request"):
                ai.retire_phone_response(c,gate["ai_request"])
            gate.pop("ai_request",None)
            save(c,state,domain,{"kind":"MERGE_SCOPE_STALE","integration":gate["id"]})
            return True
        if collided and phase in ("awaiting_resolution","awaiting_verification","awaiting_ai"):
            if gate.get("ai_request"):
                ai.retire_phone_response(c,gate["ai_request"])
                gate.pop("ai_request",None)
            gate.update(phase="blocked",error="AI_RESOLVER_PHONE_COLLISION")
            save(c,state,domain,{"kind":"MERGE_GATE_BLOCKED","integration":gate["id"]})
            return True
        # AI is opt-in per canonical repository and pinned to this gate.
        # A changed/revoked policy cannot consume an earlier model response.
        if gate.get("ai_policy") and gate["ai_policy"]!=policy_ai and phase=="awaiting_ai":
            gate.update(phase="blocked",error="AI_POLICY_CHANGED")
            ai.retire_phone_response(c,gate["ai_request"])
            gate.pop("ai_request",None)
            save(c,state,domain,{"kind":"MERGE_GATE_BLOCKED","integration":gate["id"]})
            return True
        if policy_ai and config.get("verifier") and phase=="awaiting_resolution":
            ai.begin(gate,policy_ai)
            save(c,state,domain,{"kind":"MERGE_AI_REQUESTED","integration":gate["id"],"request":gate["ai_request"]["id"]})
            return True
        if phase=="awaiting_ai":
            req=gate["ai_request"]
            try:
                if time.time()>=req["deadline"]:
                    raise ValueError("AI_TIMEOUT")
                if "phone" in req:
                    # The configured phone agent is a local, bounded proposal
                    # channel. Never poll or fall back to the paid API broker.
                    if gate.get("phone_context_checked")!=req["id"]:
                        ai.phone_context(store,gate)
                        gate["phone_context_checked"]=req["id"]
                        save(c,state,domain,{"kind":"MERGE_PHONE_CONTEXT_READY","integration":gate["id"]})
                        return True
                    response=ai.phone_response(c,state,req)
                else:
                    response=ai.read_response(req)
                if response is None:
                    continue
                if (isinstance(response,dict) and set(response)=={"request","error"}
                        and response["request"]==req["id"] and response["error"] in ai.CONTEXT_ERRORS):
                    raise ai.ContextBlocked(response["error"])
                artifact,head=ai.apply(store,gate,response)
                verify_candidate(store,gate,artifact,head)
            except ai.ContextBlocked as exc:
                ai.block_context(gate,exc.code)
            except (ValueError,OSError,TypeError,KeyError,RuntimeError):
                ai.reject(gate,"AI_PROPOSAL_FAILED")
            else:
                gate.setdefault("ai_proposals",[]).append({"request":req["id"],"model":req["model"],
                    "round":req["round"],"head":head,"artifact":artifact})
                gate.update(phase="awaiting_verification",artifact=artifact,head=head,assignment=None)
                gate.pop("ai_request",None)
                gate.pop("error",None)
            ai.retire_phone_response(c,req)
            save(c,state,domain,{"kind":"MERGE_AI_RESULT","integration":gate["id"],"phase":gate["phase"]})
            return True
        if phase in ("resolving","verifying"):
            row=c.execute("SELECT phase,generation,snapshot_json FROM attempts WHERE project=? AND sprint=? AND assignment=?",
                          (state["project_id"],state["sprint_id"],gate["assignment"])).fetchone()
            if row and row[0] in ("failed","stopped"):
                a=record(state["assignments"],"assignment_id",gate["assignment"])
                settle(c,state,domain,a,"blocked")
                occurrence=record(domain["workflow"]["occurrences"],"occurrence_id",a["occurrence_id"])
                occurrence["state"]="blocked"
                if phase=="verifying" and row[0]=="failed" and gate.get("ai_policy")==policy_ai and policy_ai:
                    snapshot=json.loads(row[2] or "{}")
                    code=snapshot.get("last_exit")
                    diagnostic=(" Native exit code: "+str(code)+".") if type(code) is int and -255<=code<=255 else ""
                    ai.reject(gate,"INTEGRATION_VERIFIER_FAILED",
                              "Independent native verifier failed."+diagnostic+" Fix candidate without changing verifier or parent commits.")
                    gate["repair_history"][-1]["failed_generation"]=row[1]
                    gate["repair_history"][-1]["failed_assignment"]=a["assignment_id"]
                else:
                    gate.update(phase="blocked",error="INTEGRATION_JOB_FAILED")
                save(c,state,domain,{"kind":"MERGE_GATE_BLOCKED","integration":gate["id"]})
                return True
            continue
        if phase=="reviews_pending":
            continue
        if phase=="accepted":
            tokens,inputs=exact_inputs(store,c,state,domain,gate)
            schedule_join(store,c,state,archive,domain,target=gate["target"],selected=tokens,
                          inputs=inputs,artifact=gate["artifact"],head=gate["head"],policy=policies.get(gate["target"]))
            return True
        if phase not in ("awaiting_resolution","awaiting_verification"):
            raise ValueError("invalid integration gate phase")
        role="resolver" if phase=="awaiting_resolution" else "verifier"
        if role=="verifier" and policy_ai:
            gate.setdefault("ai_policy",policy_ai)
        policy=config.get(role)
        if not policy:
            continue  # no implicit fallback to an untrusted/default job
        _require(isinstance(policy,dict) and bool(policy.get("job")),"invalid integration job policy")
        # The roles must be separate jobs; the verifier cannot be the resolver.
        other=config.get("verifier" if role=="resolver" else "resolver") or {}
        _require(policy["job"]!=other.get("job") and policy["job"]!=
                 (gate.get("verifier_job") if role=="resolver" else gate.get("resolver_job")),
                 "resolver and verifier must be separate jobs")
        target_policy=policies.get(gate["target"]) or {}
        _require(policy["job"]!=target_policy.get("job"),"integration job must be separate from target")
        generation=max((o["generation"] for o in domain["workflow"]["occurrences"] if o["node_id"]==gate["target"]),default=0)+1
        occurrence="merge-"+digest([gate["id"],role,generation])[:32]
        domain["workflow"]["occurrences"].append({"occurrence_id":occurrence,"node_id":gate["target"],
            "generation":generation,"graph_revision":gate["revision"],"state":"active"})
        tokens,_=exact_inputs(store,c,state,domain,gate)
        aid=create_assignment(store,c,state,archive,domain,node_id=gate["target"],occurrence=occurrence,
            revision=gate["revision"],source_kind="integration_"+role,result_keys=[t["result_key"] for t in tokens],
            artifact=gate["artifact"],head=gate["head"],policy=policy,internal_role=role,gate_id=gate["id"])
        gate.update(assignment=aid,phase="resolving" if role=="resolver" else "verifying")
        gate[role+"_job"]=policy["job"]
        save(c,state,domain,{"kind":"MERGE_JOB_SCHEDULED","integration":gate["id"],"role":role,"assignment":aid})
        return True
    return False


def verify_candidate(store,gate,artifact,head):
    path=store.artifacts/(artifact+".bundle")
    _require(file_digest(path)==artifact,"integration candidate digest mismatch")
    with bundle_repo(path,head=head,scratch=store.scratch) as (repo,_):
        for parent in gate["parents"]:
            git(repo,"merge-base","--is-ancestor",parent,head)
        if len(gate["parents"])>2:
            raw=git(repo,"cat-file","-p",head).stdout.split(b"\n\n",1)[0]
            parents=[line[7:].decode("ascii") for line in raw.splitlines() if line.startswith(b"parent ")]
            _require(parents==gate["parents"],"INTEGRATION_PARENT_VECTOR_MISMATCH")
        # Avoid accepting a committed conflict-marker snapshot as resolution.
        # This conservative text heuristic supplements (never replaces) the
        # independent native verifier and both reviews.
        if gate.get("seed") or gate.get("conflict_resolution"):
            marker=git(repo,"grep","-I","-E","^(<{7} |>{7} |\\|{7} )",head,"--",allowed=(0,1))
            _require(marker.returncode==1,"unresolved conflict markers remain")



def require_acceptance(store,c,state,domain,gate):
    from .managed_v3_workflow import record, require_scope
    require_scope_authorization(domain,gate)
    generation=gate["verification_generation"]
    row=c.execute("SELECT assignment,phase,snapshot_json FROM attempts WHERE generation=? AND project=? AND sprint=?",
                  (generation,state["project_id"],state["sprint_id"])).fetchone()
    _require(row is not None and row[1]=="completed" and row[0]==gate["assignment"],
             "merge verification native receipt missing")
    result=c.execute("SELECT head,generation FROM v3_results WHERE project=? AND sprint=? AND assignment=?",
                     (state["project_id"],state["sprint_id"],row[0])).fetchone()
    _require(result is not None and tuple(result)==(gate["head"],generation),"merge verification result mismatch")
    receipt=record(domain["result_receipts"],"result_key",gate["verification_result"])
    _require(receipt["assignment_id"]==row[0] and receipt["result_commit"]==gate["head"] and
             receipt.get("internal_role")=="verifier" and receipt.get("generation")==generation and
             receipt.get("scope_authorization")==gate.get("scope_authorization"),
             "merge verification receipt identity mismatch")
    reviews=[record(domain["review_assignments"],"assignment_id",rid) for rid in gate["review_ids"]]
    _require(len(reviews)==2 and len({r["reviewer_id"] for r in reviews})==2 and
             len({r["reviewer_phone"] for r in reviews})==2,"merge approval quorum mismatch")
    for r in reviews:
        durable=record(domain["reviews"],"assignment_id",r["assignment_id"])
        proof=require_scope(domain,r["assignment_id"],durable.get("scope_context"))
        _require(all(durable.get(k)==v for k,v in proof.items()),"merge review scope receipt mismatch")
        _require(r["result_key"]==receipt["result_key"] and r["result_commit"]==gate["head"] and
                 r["source_assignment_id"]==row[0] and r["status"]=="decided" and
                 r["decision"]==durable["decision"]=="APPROVE" and durable["result_key"]==receipt["result_key"],
                 "merge review receipt mismatch")
    verify_candidate(store,gate,gate["artifact"],gate["head"])


def internal_result(store,c,state,archive,domain,a,outcome,*,bundle,result_root,expected_head,request_fingerprint):
    from .managed_v3_workflow import record, settle, save, now
    from .managed_v3_publication import capture_result
    from .sprint_types import managed_result_key
    from .managed_continuity import _graph_revision, _stable_id
    meta=domain["assignment_meta"][a["assignment_id"]]
    role=meta["internal_role"]
    gate=record(domain["merge_gates"],"id",meta["merge_gate"])
    previous=next((r for r in domain["result_receipts"] if r["assignment_id"]==a["assignment_id"]),None)
    if previous:
        _require(outcome=="DONE" and bundle is None and request_fingerprint is None,
                 "internal receipt conflict")
        return {"result_key":previous["result_key"],"replay":True}
    _require(bundle is None and request_fingerprint is None and expected_head is None and outcome=="DONE" and
             a["status"]=="active" and gate["assignment"]==a["assignment_id"],
             "only completed native integration job may submit")
    require_scope_authorization(domain,gate)
    exact_inputs(store,c,state,domain,gate)
    _require(gate["phase"]==("resolving" if role=="resolver" else "verifying"),"integration phase mismatch")
    artifact,head,generation=capture_result(store,c,state,archive,a,result_root=result_root,publish_result=False)
    _require(generation is not None,"integration requires native result provenance")
    verify_candidate(store,gate,artifact,head)
    key=managed_result_key(a["assignment_id"],outcome,head)
    domain["result_receipts"].append({"result_key":key,"assignment_id":a["assignment_id"],"outcome":outcome,
        "result_commit":head,"from_commit":a["initial_head_commit"],"artifact":artifact,"accepted_at":now(),
        "merge_gate":gate["id"],"internal_role":role,"generation":generation,"scope_authorization":gate.get("scope_authorization")})
    occurrence=record(domain["workflow"]["occurrences"],"occurrence_id",a["occurrence_id"])
    if role=="resolver":
        _require(head!=gate["seed"],"resolver did not change unresolved candidate")
        settle(c,state,domain,a,"completed")
        occurrence["state"]="completed"
        gate.update(phase="awaiting_verification",artifact=artifact,head=head,assignment=None,resolution_generation=generation)
    else:
        _require(head==gate["head"],"verifier changed candidate commit")
        reviewers=_graph_revision(domain,gate["revision"])["definition"]["execution"]["reviewers"]
        _require(len(reviewers)==2 and len({r["id"] for r in reviewers})==2 and len({r["phone"] for r in reviewers})==2,"two distinct reviewers required")
        for index,reviewer in enumerate(reviewers,1):
            domain["review_assignments"].append({"assignment_id":_stable_id("review",key,index,compact=True),
                "source_assignment_id":a["assignment_id"],"result_key":key,"result_commit":head,
                "reviewer_id":reviewer["id"],"reviewer_phone":reviewer["phone"],"reviewer_index":index,
                "status":"active","decision":None})
        a["status"]="reviews_pending"
        occurrence["state"]="reviews_pending"
        gate.update(phase="reviews_pending",verification_generation=generation,verification_result=key)
    save(c,state,domain,{"kind":"MERGE_NATIVE_RESULT","integration":gate["id"],"role":role,"result":key})
    return {"result_key":key,"replay":False}


def internal_review(c,state,domain,a,r,peers,occurrence):
    from .managed_v3_workflow import record, settle, save
    meta=domain["assignment_meta"][a["assignment_id"]]
    gate=record(domain["merge_gates"],"id",meta["merge_gate"])
    require_scope_authorization(domain,gate)
    _require(meta["internal_role"]=="verifier" and gate["phase"]=="reviews_pending" and
             gate["verification_result"]==r["result_key"] and gate["assignment"]==a["assignment_id"],
             "merge review provenance mismatch")
    if r["decision"]=="REJECT":
        for peer in peers:
            if peer["status"]=="active":
                peer["status"]="cancelled"
        settle(c,state,domain,a,"blocked")
        occurrence["state"]="blocked"
        if gate.get("ai_policy"):
            from .managed_v3_ai import reject
            feedback=record(domain["reviews"],"assignment_id",r["assignment_id"])["feedback"]
            reject(gate,"INTEGRATION_REVIEW_REJECTED",feedback)
        else:
            gate.update(phase="blocked",error="INTEGRATION_REVIEW_REJECTED")
    elif sum(p.get("decision")=="APPROVE" for p in peers)==2:
        settle(c,state,domain,a,"completed")
        occurrence["state"]="completed"
        gate.update(phase="accepted",review_ids=[p["assignment_id"] for p in peers])
    save(c,state,domain,{"kind":"MERGE_REVIEW_DECIDED","integration":gate["id"],"phase":gate["phase"]})
    return {"replay":False}
