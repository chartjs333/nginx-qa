"""Initialize a new Docker volume; never silently replace existing authority."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import sys

from nginx_qa.transactional_registry import MARKER, REGISTRY_ENV
from tools.migrate_registry_sqlite import migrate

CODE_ROOT = Path(__file__).resolve().parent
STATE_ENV = "NGINX_QA_DOCKER_STATE_ROOT"
MUTABLE_BINDINGS = {
    "history_path": "conversation_log.jsonl",
    "git_config_path": "port_git_map.json",
    "email_routes_path": "email_routes.json",
    "agents_path": "agents.json",
    "sprint_history_path": "project_sprints.json",
    "pending_sprints_path": "pending_project_sprints.json",
    "specializations_path": "specializations.json",
    "attachments_path": "attachments",
    "screenshot_folders_path": "screenshot_folders",
    "evidence_folders_path": "evidence_folders",
}


def state_root() -> Path:
    root = Path(os.environ.get(STATE_ENV, "/data"))
    if (
        not root.is_absolute()
        or not root.is_dir()
        or root.resolve() != root
        or root == CODE_ROOT
        or CODE_ROOT in root.parents
        or root in CODE_ROOT.parents
    ):
        raise RuntimeError("Docker state root must be a separate canonical directory")
    return root


def bind_application(root: Path):
    """Use volume-relative writable files without changing packaged templates."""
    legacy = root / "legacy"
    database = root / "registry.sqlite3"
    if os.environ.get("NGINX_QA_REGISTRY_POSTGRES_DSN") or os.environ.get(REGISTRY_ENV, str(database)) != str(database):
        raise RuntimeError("Docker quickstart requires its own SQLite authority")
    os.environ[REGISTRY_ENV] = str(database)
    os.environ["NGINX_QA_REQUIRE_QUEUE_ACK"] = "1"
    os.environ["NGINX_QA_PROMPT_ROOT"] = str(root / "prompts")
    import main as application

    for name, filename in MUTABLE_BINDINGS.items():
        setattr(application, name, legacy / filename)
    return application


def initialize(root: Path) -> None:
    # Linux containers only. Serialize initialization if multiple entrypoints
    # race on a new volume; application workers start strictly afterwards.
    lock = root / ".bootstrap.lock"
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "rb+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        legacy = root / "legacy"
        marker = legacy / MARKER
        database = root / "registry.sqlite3"
        if marker.is_file():
            # Verify both authorities, including the v4 ACK schema. Missing or
            # altered files and obsolete versions must require offline repair.
            bind_application(root)._runtime_sqlite()
            return
        if any(path != lock for path in root.iterdir()):
            raise RuntimeError(
                "Nonempty Docker state without authority marker; "
                "refusing to initialize. Recover or migrate it offline."
            )
        legacy.mkdir(mode=0o700)
        (root / "prompts").mkdir(mode=0o700)
        (legacy / "runtime_state").mkdir(mode=0o700)
        with (legacy / "port_git_map.json").open("x", encoding="utf-8") as file:
            json.dump({"projects": {}, "phone_git_contexts": {}}, file)
        # Windows legacy defaults are not valid container paths. Persist the
        # initial settings once, leaving any later operator edits intact.
        settings = {
            "directory_template": str(root / "prompts" / "{repository}"),
            "agent_latest_file_template": str(root / "prompts" / "{repository}_{agent_phone}-latest.prompt"),
        }
        with (legacy / "runtime_state" / "sequential-prompt-settings.json").open("x", encoding="utf-8") as file:
            json.dump(settings, file)
        application = bind_application(root)
        migrate(legacy, database, activate=True)
        application._runtime_sqlite()


def launch() -> None:
    root = state_root()
    initialize(root)
    workers = int(os.environ.get("NGINX_QA_WORKERS", "1"))
    if workers < 1:
        raise ValueError("NGINX_QA_WORKERS must be positive")
    os.execv(sys.executable, [
        sys.executable, "-m", "uvicorn", "docker_app:app",
        "--host", "0.0.0.0", "--port", "8025", "--workers", str(workers),
        "--no-proxy-headers",
    ])


if __name__ == "__main__":
    launch()
