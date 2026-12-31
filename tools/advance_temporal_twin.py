"""Apply reviewed time/state transition rules to an observed twin.

Run as a trusted, separately authorized controller. Rules are static local
configuration, not commands supplied by an observation. A source cannot use
this API credential or change the approved graph. No physical actuation.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import time

from nginx_qa.temporal_twin import (
    MAX_REQUEST, TwinError, decode, digest, dt, exact, graph, instant, key, name, require, sha,
)
from nginx_qa.temporal_twin_client import Client


def structure(state):
    """Hash only topology and parameters; never compare measurement values here."""
    return digest({"nodes": {ident: {k: n[k] for k in ("kind", "module", "params")}
                            for ident, n in state["nodes"].items()}, "edges": state["edges"]})


def rules(document):
    exact(document, ("twin", "steps"))
    twin = name(document["twin"])
    items = document["steps"]
    require(isinstance(items, list) and 1 <= len(items) <= 64, "INVALID_RULES")
    result, seen, states = [], set(), set()
    prior = None
    for step in items:
        exact(step, ("id", "not_before", "from_graph", "to_graph", "conditions"), ("sprint_ref", "artifact"))
        ident, at = key(step["id"]), instant(step["not_before"])
        start = graph(step["from_graph"], at)
        end = graph(step["to_graph"], at)
        a, b = structure(start), structure(end)
        require(ident not in seen and a != b and b not in states
                and (prior is None or prior == a), "INVALID_RULE_CHAIN")
        seen.add(ident)
        states.update((a, b))
        prior = b
        checks = step["conditions"]
        require(isinstance(checks, list) and len(checks) <= 16, "INVALID_RULES")
        for cond in checks:
            exact(cond, ("node", "metric", "source", "unit", "operation", "value", "max_age_seconds"))
            node = name(cond["node"])
            key(cond["metric"]); name(cond["source"])
            require(node in start["nodes"] and cond["operation"] in ("eq", "gte", "lte")
                    and isinstance(cond["unit"], str) and 0 < len(cond["unit"]) <= 64
                    and type(cond["value"]) in (int, float) and abs(cond["value"]) <= 1e100
                    and math.isfinite(cond["value"]) and type(cond["max_age_seconds"]) is int
                    and 1 <= cond["max_age_seconds"] <= 31536000, "INVALID_RULE_CONDITION")
        if "sprint_ref" in step:
            key(step["sprint_ref"])
        if "artifact" in step:
            sha(step["artifact"])
        result.append((a, step, at))
    return twin, result


def unmet_conditions(state, checks, at):
    """Return bounded requests for missing evidence, without disclosing readings."""
    unmet = []
    for c in checks:
        measurement = state["nodes"][c["node"]]["metrics"].get(c["metric"])
        if not measurement:
            reason = "MISSING"
        elif measurement["source"] != c["source"]:
            reason = "SOURCE_MISMATCH"
        elif measurement["unit"] != c["unit"]:
            reason = "UNIT_MISMATCH"
        elif type(measurement["value"]) not in (int, float):
            reason = "NONNUMERIC"
        else:
            age = (dt(at) - dt(measurement["observed_at"])).total_seconds()
            actual, threshold = measurement["value"], c["value"]
            if not 0 <= age <= c["max_age_seconds"]:
                reason = "STALE"
            elif ((c["operation"] == "eq" and actual != threshold)
                  or (c["operation"] == "gte" and actual < threshold)
                  or (c["operation"] == "lte" and actual > threshold)):
                reason = "CONDITION_NOT_MET"
            else:
                continue
        unmet.append({**{k: c[k] for k in ("node", "metric", "source", "unit", "max_age_seconds")},
                      "reason": reason})
    return unmet


def matches(state, checks, at):
    return not unmet_conditions(state, checks, at)


def next_transition(client, document):
    twin, approved = rules(document)
    root = "/v1/twins/" + twin + "/branches/actual"
    head = client.call("GET", root + "/head")
    require(head["twin"] == twin and head["mode"] == "observed" and head["branch"] == "actual",
            "PLAN_IDENTITY_MISMATCH")
    current = structure(head["graph"])
    for start, step, at in approved:
        if current != start:
            continue
        missing = unmet_conditions(head["graph"], step["conditions"], head["time"])
        status = ("WAITING_TIME" if head["time"] < at else
                  "WAITING_EVIDENCE" if missing else "READY")
        return root, head, step, {"status": status, "step": step["id"],
                                   "snapshot": head["id"], "not_before": at, "requests": missing}
    final = structure(graph(approved[-1][1]["to_graph"], approved[-1][2]))
    return root, head, None, {"status": "COMPLETE" if current == final else "UNPLANNED_GRAPH",
                              "snapshot": head["id"], "requests": []}


def inspect_next(client, document):
    """Read-only controller diagnostic; does not authorize a transition."""
    return next_transition(client, document)[3]


def advance_once(client, document):
    root, head, step, diagnostic = next_transition(client, document)
    if diagnostic["status"] != "READY":
        return None
    twin = head["twin"]
    # Never evaluate expressions or execute code from measurement data.
    # The expected head prevents stale observations from authorizing a transition.
    body = {"request_id": "rule-" + digest([twin, step]),
            "expected_head": sha(head["id"]), "time": head["time"], "graph": step["to_graph"],
            **{k: step[k] for k in ("sprint_ref", "artifact") if k in step}}
    return client.call("POST", root + "/evolve", body)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--rules", required=True, type=Path)
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--ca-file")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--watch", action="store_true")
    mode.add_argument("--inspect", action="store_true", help="read-only missing-evidence diagnostic")
    parser.add_argument("--interval", type=int, default=5)
    parser.add_argument("--allow-private-http", action="store_true")
    args = parser.parse_args()
    try:
        require(1 <= args.interval <= 300)
        with args.rules.open("rb") as f:
            approved = decode(f.read(MAX_REQUEST + 1))
        rules(approved)  # validate the entire chain before applying anything
        client = Client(args.endpoint, args.token_file, allow_plaintext=args.allow_private_http, ca_file=args.ca_file)
        if args.inspect:
            print(json.dumps(inspect_next(client, approved), sort_keys=True))
            return
        while True:
            try:
                advance_once(client, approved)
            except TwinError as exc:
                if not args.watch or exc.status not in (409, 429, 500, 502, 503, 504):
                    raise
                # Re-read the authoritative head after a race or remote failure.
                # Only emit a fixed diagnostic; no measurement or credential values.
                print("temporal rule deferred: " + exc.code, flush=True)
            if not args.watch:
                break
            time.sleep(args.interval)
    except (TwinError, OSError, TypeError, KeyError, ValueError) as exc:
        code = exc.code if isinstance(exc, TwinError) else "RULE_CONTROLLER_UNAVAILABLE"
        parser.exit(1, "temporal rule controller stopped: " + code + "\n")


if __name__ == "__main__":
    main()
