"""Offline-only migration. Does not launch/restart a service or delete inputs."""
import argparse
import hashlib
import json
import os
from pathlib import Path

from nginx_qa.transactional_registry import MARKER, RegistryStore, source_identity


def digest(path):
    if not path.exists():
        return None
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def strict_load(path, default):
    if not path.exists():
        return default

    def unique(pairs):
        result = {}
        for key,value in pairs:
            if key in result:
                raise ValueError("duplicate legacy JSON key")
            result[key] = value
        return result

    def invalid(_):
        raise ValueError("nonfinite legacy JSON value")

    with path.open("r", encoding="utf-8") as file:
        value = json.load(file, object_pairs_hook=unique, parse_constant=invalid)
    if not isinstance(value,dict) or not isinstance(value.get("projects",{}),dict):
        raise ValueError("invalid legacy registry")
    return value


def migrate(root, database, *, activate=False):
    root, database = Path(root).resolve(), Path(database).resolve()
    config, history = root / "port_git_map.json", root / "project_sprints.json"
    pending = root / "pending_project_sprints.json"
    marker = root / MARKER
    if not config.is_file():
        raise FileNotFoundError("offline root must contain port_git_map.json")
    if marker.exists():
        raise FileExistsError("authority marker already exists")
    if database in {config,history,pending,marker}:
        raise ValueError("database must be separate from legacy sources")
    identity_before = source_identity(config,history,pending)
    hashes_before = [digest(config),digest(history),digest(pending)]
    cfg = strict_load(config,{})
    hist = strict_load(history,{"schema_version":1,"projects":{}})
    if history.exists() and "projects" not in hist:
        raise ValueError("legacy sprint history missing projects")
    hist.setdefault("schema_version",1)
    pending_data = strict_load(pending, {"schema_version":1,"projects":{}})
    if pending.exists() and "projects" not in pending_data:
        raise ValueError("legacy pending sprints missing projects")
    pending_data.setdefault("schema_version",1)
    if source_identity(config,history,pending) != identity_before:
        raise RuntimeError("legacy files changed during offline capture")
    store = RegistryStore(database)
    store.initialize(cfg,hist,sources=identity_before,pending=pending_data)
    if source_identity(config,history,pending) != identity_before or [digest(config),digest(history),digest(pending)] != hashes_before:
        raise RuntimeError("legacy files changed during migration; do not activate")
    store.check_authority(config,history,pending)
    if activate:
        # Only an explicitly authorized offline operator creates the marker.
        # Fail closed if interrupted while writing it, rather than fall back.
        with marker.open("x", encoding="utf-8") as file:
            json.dump({"format":"registry-v1","database":str(store.path)},file)
            file.flush()
            os.fsync(file.fileno())
    return {"database":str(store.path),"source_sha256":hashes_before,
            "round_trip_verified":True,"marker_created":activate,
            "legacy_files_untouched":True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="offline copied registry root")
    parser.add_argument("--database", type=Path, required=True, help="new SQLite database file")
    parser.add_argument("--confirm-offline", action="store_true", required=True,
                        help="confirm every writer is stopped and a verified backup exists")
    parser.add_argument("--activate", action="store_true",
                        help="create authority marker in that offline root; no service start")
    args = parser.parse_args()
    print(json.dumps(migrate(args.root,args.database,activate=args.activate),indent=2))


if __name__ == "__main__":
    main()
