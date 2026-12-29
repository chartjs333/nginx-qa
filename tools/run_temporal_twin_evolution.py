"""Trusted evolution bridge. Run with existing Managed Runtime mounts/authority.

Requires an explicitly approved private Git task project and reviewed template.
No credential, clinical observation or arbitrary user text enters Git.
"""
import argparse
from pathlib import Path
import time

from nginx_qa.temporal_twin import decode, exact, instant, now, require, TwinError
from nginx_qa.temporal_twin_http import configured_store, policy_loader, private_input
from nginx_qa.temporal_twin_game import Game
from nginx_qa.temporal_twin_native import GitTaskPublisher, NativeBridge


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    from nginx_qa.managed_runtime_v3 import RuntimeStore, read_json
    from nginx_qa.managed_v3_agent import AgentProtocol
    from nginx_qa.managed_v3_intake import Intake
    from nginx_qa.managed_import import ManagedImportError
    from nginx_qa.managed_v3_cluster_db import ClusterUnavailable
    try:
        cfg = decode(private_input(args.config, 64 * 1024))
        exact(cfg, ("twin", "project", "repository_id", "template_ref", "template_commit", "publication"))
        game = Game(configured_store())
        game.ready()
        policy = policy_loader(args.policy)
        def consent(twin, actor):
            info = policy().actors.get(actor)
            return (info is not None and info["role"] == "player" and info["enabled"] and twin in info["twins"]
                    and ("expires_at" not in info or instant(info["expires_at"]) > now()))
        runtime = RuntimeStore("/managed-v3", "/managed-artifacts")
        workflow = read_json(Path("/workflow/workflow.json"))
        sessions = Path("/agent-auth/sessions.json")
        protocol = AgentProtocol(runtime, read_json(Path("/agent-auth/roles.json")), "/managed-results",
                                 workflow.get("nodes", {}), sessions=read_json(sessions) if sessions.exists() else {},
                                 integration=workflow.get("integration", {}))
        intake = Intake(runtime, read_json(Path("/intake-config/intake.json")), "/intake-work", workflow, protocol)
        repo = intake.project(cfg["project"])["repositories"][cfg["repository_id"]]
        require(cfg["publication"]["url"] == repo["transport_url"], "TASK_REPOSITORY_MISMATCH")
        publisher = GitTaskPublisher(repo["canonical_remote"], cfg["publication"],
                                     cfg["template_ref"], cfg["template_commit"], scratch=runtime.scratch)
        bridge = NativeBridge(game, intake, publisher, cfg["project"], cfg["repository_id"], consent)
        while True:
            try:
                bridge.once(cfg["twin"])
            except (TwinError, ManagedImportError, ClusterUnavailable, ValueError, OSError, RuntimeError) as exc:
                code = exc.code if isinstance(exc, (TwinError, ManagedImportError)) else "EVOLUTION_DEFERRED"
                print("evolution controller: " + code, flush=True)
                if not args.watch:
                    raise
            if not args.watch:
                return
            time.sleep(5)
    except (TwinError, ManagedImportError, ClusterUnavailable, ValueError, KeyError, OSError, RuntimeError):
        parser.exit(1, "evolution controller configuration or authority unavailable\n")


if __name__ == "__main__":
    main()
