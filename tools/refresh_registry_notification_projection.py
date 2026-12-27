"""Offline metadata-only projection upgrade for already activated authorities."""
import argparse
from pathlib import Path
from nginx_qa.transactional_registry import configured_registry


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--writers-stopped", action="store_true", required=True)
    args = parser.parse_args()
    store = configured_registry(args.root / "port_git_map.json", args.root / "project_sprints.json")
    if store is None:
        parser.error("an activated SQLite or PostgreSQL registry is required")
    with store.transaction(write=True) as con:
        store.refresh_notification_projection(con)
    print("Registry notification projection verified and ready")


if __name__ == "__main__":
    main()
