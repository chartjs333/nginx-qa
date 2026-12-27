"""Run a Redis Streams wakeup relay alongside nginx-qa (optional)."""
import argparse
import asyncio
import os
from pathlib import Path

from nginx_qa.transactional_registry import configured_registry
from nginx_qa.postgres_registry import PostgresRegistry
from nginx_qa.redis_wakeup import URL_ENV, relay_loop


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    store = configured_registry(args.root / "port_git_map.json", args.root / "project_sprints.json")
    if not isinstance(store, PostgresRegistry):
        parser.error("PostgreSQL authority required")
    asyncio.run(relay_loop(store, os.environ[URL_ENV]))


if __name__ == "__main__":
    main()
