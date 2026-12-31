"""Live phone-agent qualification driver on an explicitly disposable twin.

The deployed Runtime assigns work and two independent reviews. The driver
never impersonates a worker/reviewer or creates approvals, and does not need
an OpenAI key. A real LLM identity cannot be inferred from a phone/token;
provider execution provenance must be verified by the operator separately.
"""
import argparse
from pathlib import Path
import time
import urllib.parse
import uuid
from nginx_qa.temporal_twin import canonical, digest, exact, key, name, require, sha, TwinError
from nginx_qa.temporal_twin_client import Client
from nginx_qa.temporal_twin_development import document
from nginx_qa.temporal_twin_native import OID
from nginx_qa.temporal_twin_physiology import challenge, CURRENT_VERSION, VERSIONS


def qualify(player, admin, twin, base, request_id, timeout=900, *, sleep=time.sleep, clock=time.monotonic, expected_model=CURRENT_VERSION):
    require(expected_model in VERSIONS, "PHYSIOLOGY_MODEL_UNKNOWN", 409)
    twin, base = name(twin), sha(base)
    prefix = "/v1/twins/" + twin
    root = prefix + "/game"
    original = admin.call("GET", prefix + "/branches/actual/head")["id"]
    adult = player.call("GET", root + "/snapshots/" + base)
    stage = player.call("GET", root + "/development/" + base)["current"]
    require(stage and stage["id"] == "adult" and adult["mode"] == "simulation", "PHYSIOLOGY_ADULT_REQUIRED", 409)
    body = {"request_id": request_id, "base": base, "parent": adult["change"]["scenario"],
            "time": adult["time"], "graph": document(adult["graph"]), "physiology_profile": "activity"}
    row = player.call("POST", root + "/scenarios", body)
    ident = sha(row["id"])
    end = clock()+timeout
    while clock() < end:
        rows = player.call("GET", root + "/scenarios")
        current = next((x for x in rows if x["id"] == ident), None)
        require(current is not None, "QUALIFICATION_SCENARIO_MISSING", 409)
        require(current["status"] != "blocked", "QUALIFICATION_SCENARIO_BLOCKED", 409)
        if current["status"] != "applied":
            sleep(3)
            continue
        result = current["result"]
        snap = player.call("GET", root + "/snapshots/" + sha(result["snapshot"]))
        artifact = admin.call("GET", root + "/artifacts/" + sha(result["artifact"]))
        proof = admin.call("GET", root + "/artifacts/" + sha(result["proof"]))
        report = artifact["physiology"]
        exact(proof, ("binding", "result_key", "commit", "bundle", "reviewers", "marker"))
        exact(proof["binding"], ("project", "sprint", "intake", "source_commit"))
        for value in proof["binding"].values():
            key(value)
        key(proof["result_key"]); sha(proof["bundle"])
        require(OID.fullmatch(proof["commit"]) and OID.fullmatch(proof["binding"]["source_commit"]), "QUALIFICATION_COMMIT_MISMATCH", 409)
        require(snap["change"]["scenario"] == ident and snap["change"]["artifact"] == result["artifact"]
                and snap["change"]["proof"] == result["proof"], "QUALIFICATION_SNAPSHOT_MISMATCH", 409)
        require(digest(artifact) == result["artifact"] and digest(proof) == result["proof"], "QUALIFICATION_ARTIFACT_MISMATCH", 409)
        require(report["model"] == expected_model and report["profile"] == "activity" and report["validated"] is False
                and report["patient_specific"] is False and snap["parent"] == base and snap["mode"] == "simulation"
                and snap["physiology"] == {**report,"provenance":"reviewed-artifact"}, "QUALIFICATION_REPORT_MISMATCH", 409)
        require(proof["marker"]["physiology_challenge"] == challenge(report) and proof["marker"]["scenario"] == ident
                and proof["marker"]["request_sha256"] == row["artifact"] and
                len(proof["reviewers"]) == 2 and len(set(proof["reviewers"])) == 2,
                "QUALIFICATION_REVIEW_REQUIRED", 409)
        require(admin.call("GET", prefix + "/branches/actual/head")["id"] == original,
                "QUALIFICATION_ORIGINAL_CHANGED", 409)
        # Never publish user identity, secrets or actual observations. Receipt
        # identities are kept in the authorised runtime, not printed here.
        return {"live_native_gate_passed": True, "provider_identity_verified": False,
                "scenario": ident, "simulation": result["snapshot"], "artifact": result["artifact"],
                "review_proof": result["proof"], "two_reviewers": True, "original_unchanged": True,
                "model": expected_model, "clinical_validity": False}
    raise TwinError("QUALIFICATION_TIMEOUT_WAITING_FOR_REAL_AGENTS", 409)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--twin", required=True)
    parser.add_argument("--adult-snapshot", required=True)
    parser.add_argument("--player-token-file", type=Path, required=True)
    parser.add_argument("--admin-token-file", type=Path, required=True)
    parser.add_argument("--ca-file", type=Path)
    parser.add_argument("--expected-model", choices=VERSIONS, default=CURRENT_VERSION)
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--request-id", default=None, help="reuse same ID after interruption")
    parser.add_argument("--confirm-disposable", action="store_true", required=True)
    parser.add_argument("--allow-loopback-http", action="store_true", help="local disposable test only")
    args = parser.parse_args()
    try:
        require(15 <= args.timeout <= 7200, "INVALID_TIMEOUT")
        endpoint = urllib.parse.urlsplit(args.endpoint)
        allow = args.allow_loopback_http and endpoint.hostname in ("127.0.0.1", "localhost", "::1")
        require(args.player_token_file.resolve() != args.admin_token_file.resolve(), "SEPARATE_ROLES_REQUIRED")
        player=Client(args.endpoint,args.player_token_file,allow_plaintext=allow,ca_file=args.ca_file)
        admin=Client(args.endpoint,args.admin_token_file,allow_plaintext=allow,ca_file=args.ca_file)
        request_id=args.request_id or "physiology-qualify-"+uuid.uuid4().hex
        # Print the generated request ID before submitting; it permits safe retry.
        key(request_id)
        print("qualification request:",request_id,flush=True)
        print(canonical(qualify(player,admin,args.twin,args.adult_snapshot,request_id,args.timeout,expected_model=args.expected_model)))
    except (TwinError, KeyError, OSError, TypeError, ValueError) as exc:
        parser.exit(1, "qualification stopped: "+(exc.code if isinstance(exc,TwinError) else "INVALID_CONFIGURATION_OR_RECEIPT")+"\n")


if __name__ == "__main__":
    main()
