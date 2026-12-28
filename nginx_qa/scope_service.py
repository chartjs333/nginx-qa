"""Shared scope decision operation, with authority-specific identity and Git validation.

Both runtimes use the exact same semantic preview, ledger CAS, decision receipt
and replay code. I/O/locking and authentication are supplied by the runtime.
"""
from copy import deepcopy
from . import scope_workflow as flow
from . import scope_runtime_adapters as adapters
from .legacy_scope_control import assignment_binding, active_amendment, canonical_json_sha256
from .decision_notification_runtime import notification_snapshot
from .decision_notifications import is_expired, binding_matches


def operation(state, agents, entry, action, payload, request_id, now, role_token, actor, notification=None, *,
              identity_for, verify_source, verify_role_token, require_role_tokens_configured):
    if action == "create":
        assignment_id = str(payload.get("assignment_id") or "")
    else:
        record = next((r for r in (state.get("scope_workflow") or {}).get("requests", []) if r.get("request_id") == request_id), None)
        if record is None:
            raise flow.ScopeDecisionError("SCOPE_REQUEST_NOT_FOUND", status_code=404)
        assignment_id = record["assignment_id"]
    ledger = state.get("scope_workflow") or {}
    if action == "decide" and any(item.get("idempotency_key") == payload.get("idempotency_key") for item in [*ledger.get("decisions", []), *ledger.get("attempts", [])]):
        # Exact historical replay precedes current delivery/CAS. The pure
        # ledger still rejects reuse of a key for different request bytes.
        return flow.decide_request(state, request_id, payload, record["identity"], now,
            lambda *_: (_ for _ in ()).throw(RuntimeError("Replay cannot apply")), actor=actor)
    if notification is not None:
        # Email and ordinary UI use exactly this same authoritative lock,
        # ledger and CAS. No email-only approval state is written.
        current_request = next((r for r in flow.request_list(state)["requests"] if r["request_id"] == request_id), None)
        current_binding = notification_snapshot(notification["project_id"], notification["sprint_id"], state, current_request) if current_request else None
        binding_error = None
        if is_expired(notification):
            binding_error = flow.ScopeDecisionError("NOTIFICATION_LINK_EXPIRED", status_code=410)
        elif current_binding is None or not binding_matches(notification, current_binding):
            binding_error = flow.ScopeDecisionError("NOTIFICATION_STALE")
        if binding_error is not None:
            if action == "decide":
                def fail_binding():
                    raise binding_error
                return flow.decide_request(state, request_id, payload, record["identity"], now,
                    lambda *_: (_ for _ in ()).throw(RuntimeError("Failed binding cannot apply")),
                    actor=actor, precondition=fail_binding)
            raise binding_error
        if action == "validate" and "proposal" in payload and payload["proposal"] != record["proposal"]:
            raise flow.ScopeDecisionError("NOTIFICATION_EDIT_FORBIDDEN", status_code=400)
    if action == "create":
        prior = next((item for item in ledger.get("requests", []) if item.get("idempotency_key") == payload.get("idempotency_key")), None)
        if prior:
            verify_role_token(prior["identity"]["agent_phone"], role_token)
            payload = deepcopy(payload)
            # Replay uses the already verified immutable source, without
            # requiring the Git checkout to remain available after handoff.
            # All supplied reference fields remain part of the digest.
            payload["source"].setdefault("sha256", prior["source"]["sha256"])
            return flow.create_request(state, payload, prior["identity"], now)
    identity = identity_for(state, assignment_id)
    runtime_agents = adapters.runtime_agents(state, agents, adapters.assignment_identity(state, assignment_id))

    def effective_view(candidate, proposal):
        bound = assignment_binding(candidate, assignment_id)
        normalized, actors = adapters.normalized_scope_snapshot(candidate, agents, assignment_id)
        node_agents = {str(n.get("id")): str(n.get("agent_id")) for n in (normalized.get("workflow") or {}).get("nodes", [])}
        by_id = {a.get("id"): a for a in actors}
        amendment = active_amendment(candidate.get("scope_control") or {}) or {}
        def core(actor_id, rule=None):
            actor = (rule or {}).get("effective") or by_id.get(actor_id, {})
            return {"profile": deepcopy(actor.get("profile")), "tasks": deepcopy(actor.get("tasks") or [])}
        return {
            "assignment": deepcopy(bound["effective_core"]) if bound else core(identity["agent_id"]),
            "nodes": {node: core(node_agents.get(node, node), (amendment.get("node_overrides") or {}).get(node)) for node in proposal["node_ids"]},
            "reviewers": {reviewer: core(reviewer, (amendment.get("reviewer_overrides") or {}).get(reviewer)) for reviewer in proposal["reviewer_ids"]},
        }

    def apply(candidate, proposal, source, authorization):
        verify_source(entry, source)
        before_view = effective_view(candidate, proposal)
        normalized, targets = adapters.normalized_scope_snapshot(candidate, agents, assignment_id)
        nodes = {str(node.get("id")): str(node.get("agent_id")) for node in (normalized.get("workflow") or {}).get("nodes", [])}
        target_ids = {nodes.get(node_id, node_id) for node_id in proposal["node_ids"]} | set(proposal["reviewer_ids"])
        phones = [str(a.get("phone") or "") for a in targets if a.get("id") in target_ids]
        require_role_tokens_configured(phones)
        amendment_id = "scope-human-" + canonical_json_sha256({"authorization": authorization, "proposal": proposal, "source": source})[:32]
        changed, receipt = adapters.apply_scope_revision(candidate, runtime_agents,
            amendment_id=amendment_id, proposal=proposal, source=source, authorization=authorization,
            expected_scope_revision=flow.scope_revision(candidate), applied_at=now,
            assignment_id=assignment_id)
        if adapters.runtime_kind(candidate) != "managed_workspace_v1":
            adapters.advance_revision(changed)
            changed["updated_at"] = now
        receipt["before_effective_sha256"] = canonical_json_sha256(before_view)
        receipt["after_effective_sha256"] = canonical_json_sha256(effective_view(changed, proposal))
        return changed, receipt

    def preview(candidate, proposal, source, authorization):
        before = effective_view(candidate, proposal)
        changed, _ = apply(candidate, proposal, source, authorization)
        return before, effective_view(changed, proposal)

    if action == "create":
        verify_role_token(identity["agent_phone"], role_token)
        payload = deepcopy(payload)
        payload["source"] = verify_source(entry, payload.get("source"))
        proposal = flow.validate_proposal(payload.get("proposal"))
        preview(state, proposal, payload["source"], {"request_id": "validation-only"})
        return flow.create_request(state, payload, identity, now)
    if action == "validate":
        return flow.validate_request(state, request_id, payload, identity, now, preview)
    return flow.decide_request(state, request_id, payload, identity, now, apply, actor=actor)

