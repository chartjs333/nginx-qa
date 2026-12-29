"""Reproducible synthetic organism qualification using the existing twin API.

No real health data, medical model, AI provider, or live Kubernetes cluster.
Use only on a disposable authority. The CLI creates a NEW local directory.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import secrets
import uuid

from fastapi.testclient import TestClient

from nginx_qa.temporal_twin import Store, TwinError, require
from nginx_qa.temporal_twin_http import Policy, create_app
from nginx_qa.temporal_twin_operator import catalog, deployment
from tools.advance_temporal_twin import advance_once, inspect_next
from tools.sync_temporal_twin import sync_once

TWIN = "synthetic-person"
ROOT = "/v1/twins/" + TWIN
ACTUAL = ROOT + "/branches/actual"

# A software lifecycle analogy, NOT an embryology timeline.
STAGES = [
    ("initial-cell", ["genome"]),
    ("cell-group", ["genome", "cell-group", "support"]),
    ("connected-model", ["genome", "cell-group", "support", "heart", "neural"]),
    ("organ-model", ["genome", "cell-group", "support", "heart", "neural", "lung", "liver", "kidney"]),
    ("integrated-model", ["genome", "cell-group", "support", "heart", "neural", "lung", "liver", "kidney",
                          "sensory", "coordination"]),
]


def stamp(day):
    return f"2000-01-{day:02d}T00:00:00Z"


def topology(nodes):
    edges = [{"from": "genome", "to": node, "relation": "model-input"} for node in nodes if node != "genome"]
    if "heart" in nodes:
        edges.extend([{"from": "heart", "to": "neural", "relation": "model-signal"},
                      {"from": "neural", "to": "heart", "relation": "model-feedback"}])
    return {"nodes": [{"id": node, "kind": "synthetic-component", "module": "synthetic-module",
                       "params": {"synthetic": True, "component": node}} for node in nodes], "edges": edges}


def event(ident, day, signal):
    return {"event_id": ident, "observed_at": stamp(day), "node": "genome",
            "measurements": {"progress": {"value": signal, "unit": "synthetic-unit"}}}


class Adapter:
    """Exercise real authenticated FastAPI routes over in-process test transport."""
    base = "https://synthetic-twin.invalid"

    def __init__(self, client, credential):
        self.client, self.headers = client, {"Authorization": "Bearer " + credential}

    def call(self, method, path, body=None):
        response = self.client.request(method, path, headers=self.headers, json=body)
        if response.status_code != 200:
            raise TwinError(response.json()["error"], response.status_code)
        return response.json()


def run_scenario(store, root):
    # Ephemeral random tokens; never included in report or artifacts.
    tokens = {role: secrets.token_hex(32) for role in ("admin", "source", "operator", "module")}
    def actor(role, **kwargs):
        return {"sha256": hashlib.sha256(tokens[role].encode()).hexdigest(), "role": role,
                "twins": [TWIN], "enabled": True, **kwargs}
    policy = {"actors": {"admin": actor("admin"), "operator": actor("operator"),
              "synthetic-source": actor("source", scope={"genome": ["progress"]}),
              "genome-module": actor("module", scope=["genome"], branches=["actual"])}}
    client = TestClient(create_app(store, lambda: Policy(policy)))
    with client:
        admin, source, operator, module = (Adapter(client, tokens[r]) for r in
                                           ("admin", "source", "operator", "module"))
        initial = admin.call("POST", ROOT, {"request_id": "initial", "time": stamp(1),
                             "graph": topology(STAGES[0][1])})["snapshot"]
        stages = [{"stage": STAGES[0][0], "snapshot": initial, "nodes": 1, "edges": 0}]
        steps = []
        for index in range(1, len(STAGES)):
            artifact = json.dumps({"stage": STAGES[index][0], "synthetic": True}, sort_keys=True).encode()
            sha = hashlib.sha256(artifact).hexdigest()
            (root / sha).write_bytes(artifact)
            steps.append({"id": STAGES[index][0], "not_before": stamp(index + 1),
                          "from_graph": topology(STAGES[index - 1][1]), "to_graph": topology(STAGES[index][1]),
                          "artifact": sha, "conditions": [{"node": "genome", "metric": "progress",
                          "source": "synthetic-source", "unit": "synthetic-unit", "operation": "gte",
                          "value": index, "max_age_seconds": 86400}]})
        rules = {"twin": TWIN, "steps": steps}
        spool, cursor = root / "observations.jsonl", root / "cursor.json"
        spool.touch()
        diagnostic = inspect_next(admin, rules)
        require(diagnostic["status"] == "WAITING_TIME" and diagnostic["requests"][0]["reason"] == "MISSING",
                "DEMO_MISSING_EVIDENCE_CHECK")
        require(advance_once(admin, rules) is None, "DEMO_PREMATURE_ADVANCE")
        for index, step in enumerate(steps, 1):
            with spool.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(event(f"event-{index}", index + 1, index)) + "\n")
            require(sync_once(source, TWIN, spool, cursor) == 1, "DEMO_SYNC_FAILED")
            require(inspect_next(admin, rules)["status"] == "READY", "DEMO_NOT_READY")
            receipt = advance_once(admin, rules)
            snap = admin.call("GET", ROOT + "/snapshots/" + receipt["snapshot"])
            require(snap["change"]["artifact"] == step["artifact"] and
                    hashlib.sha256((root / step["artifact"]).read_bytes()).hexdigest() == step["artifact"],
                    "DEMO_ARTIFACT_MISMATCH")
            require(set(snap["graph"]["nodes"]) == set(STAGES[index][1]), "DEMO_GRAPH_MISMATCH")
            require(advance_once(admin, rules) is None, "DEMO_DUPLICATE_TRANSITION")
            stages.append({"stage": step["id"], "snapshot": snap["id"], "nodes": len(snap["graph"]["nodes"]),
                           "edges": len(snap["graph"]["edges"]), "artifact": step["artifact"]})
        require(inspect_next(admin, rules)["status"] == "COMPLETE", "DEMO_INCOMPLETE")
        actual = admin.call("GET", ACTUAL + "/head")
        cursor.unlink()
        require(sync_once(source, TWIN, spool, cursor) == len(steps), "DEMO_REPLAY_FAILED")
        require(admin.call("GET", ACTUAL + "/head")["id"] == actual["id"], "DEMO_REPLAY_MUTATED")
        forecast = admin.call("POST", ROOT + "/forecast", {"request_id": "forecast", "branch": "forecast",
                    "base": actual["id"], "time": stamp(6), "targets": [{"node": "genome", "metric": "progress"}]})
        prediction = admin.call("GET", ROOT + "/snapshots/" + forecast["snapshot"])["predictions"]["genome"]["progress"]
        require(prediction["value"] == 5 and prediction["validated"] is False, "DEMO_FORECAST_MISMATCH")
        historical = admin.call("POST", ROOT + "/fork", {"request_id": "historical", "branch": "historical",
                                 "base": initial})["snapshot"]
        require(len(admin.call("GET", ROOT + "/snapshots/" + historical)["graph"]["nodes"]) == 1,
                "DEMO_RESTORE_FAILED")
        require(admin.call("GET", ACTUAL + "/head")["id"] == actual["id"], "DEMO_BRANCH_MUTATED_ACTUAL")
        plan = operator.call("GET", ACTUAL + "/plan")
        projection = module.call("GET", ROOT + "/snapshots/" + actual["id"] + "/nodes/genome")
        require(projection["state"]["metrics"]["progress"]["value"] == 4, "DEMO_PROJECTION_FAILED")
        forbidden = client.get(ROOT + "/snapshots/" + actual["id"] + "/nodes/heart", headers=module.headers)
        require(forbidden.status_code == 403, "DEMO_SCOPE_FAILURE")
        require(client.post(ACTUAL + "/evolve", headers=source.headers, json={}).status_code == 403,
                "DEMO_SOURCE_PRIVILEGE")
        # Compile, but DO NOT deploy, manifests using the production workload compiler.
        modules = catalog({"synthetic-module": {"image": "nginxqa-server:local", "health_port": 8080}})
        cr = {"metadata": {"name": TWIN, "uid": str(uuid.uuid4())}}
        manifests = [deployment(cr, TWIN, node["id"], plan["snapshot"], modules[node["module"]],
                                "https://temporal-twin.invalid", "synthetic-qualification")
                     for node in plan["nodes"]]
        (root / "deployments.json").write_text(json.dumps(manifests, indent=2), encoding="utf-8")
        history = admin.call("GET", ACTUAL + "/history")["snapshots"]
        require(len(history) == 9 and history[-1]["id"] == initial, "DEMO_HISTORY_FAILURE")
        for row in history:  # reads validate SHA256 in the existing authority
            store.snapshot(TWIN, row["id"])
    return {"synthetic": True, "stages": stages, "actual_snapshots": len(history), "actual_head": actual["id"],
            "forecast": {"snapshot": forecast["snapshot"], "value": prediction["value"], "validated": False},
            "historical_head": historical, "rendered_deployments": len(manifests),
            "scope_checks": "PASS", "replay": "PASS", "initial_missing_evidence": diagnostic}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path, help="new directory; existing paths refused")
    args = parser.parse_args()
    root = args.directory.resolve()
    root.mkdir(mode=0o700, parents=False, exist_ok=False)
    identity = str(uuid.uuid4())
    store = Store(identity=identity, sqlite_path=root / "authority.sqlite")
    store.initialize()
    result = run_scenario(store, root)
    reopened = Store(identity=identity, sqlite_path=root / "authority.sqlite")
    require(reopened.head(TWIN, "actual")["id"] == result["actual_head"], "DEMO_RESTART_FAILURE")
    result["restart"] = "PASS"
    (root / "report.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
