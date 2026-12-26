"""Generate disposable synthetic registry bytes and qualify catalog RAM.

No main import, credentials, live registry, service or sockets. Linux prints
maximum RSS for the Python parent and native child separately, not summed.
"""
import argparse
import hashlib
import json
from pathlib import Path
import tempfile
import time

from nginx_qa.native_registry_index import NativeRegistryIndex

try:
    import resource
except ImportError:
    resource = None


def synthetic_registry(path, desired_bytes):
    # Constant memory generator. Unique checkpoint IDs, repeated fixed-size
    # snapshots, with exact canonical payload digests for targeted reads.
    snapshot = {"result": "x" * (100 * 1024)}
    digest = hashlib.sha256(json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    prefix = b'{"projects":{"synthetic":{"project_phone":"1001","project_name":"Synthetic","agent_assignment":{"execution_audit":{"checkpoints":['
    suffix = b']}}}}}'
    count = 0
    with path.open("wb") as file:
        file.write(prefix)
        while file.tell() < desired_bytes - len(suffix):
            record = json.dumps({"checkpoint_id": f"cp-{count}", "execution_revision": count,
                                 "snapshot_sha256": digest, "snapshot": snapshot}, separators=(",", ":")).encode()
            if count:
                file.write(b",")
            file.write(record)
            count += 1
        file.write(suffix)
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scanner", type=Path, required=True)
    parser.add_argument("--bytes", type=int, default=434_000_000)
    args = parser.parse_args()
    if args.bytes <= 0:
        parser.error("--bytes must be positive")
    with tempfile.TemporaryDirectory(prefix="native-registry-benchmark-") as directory:
        root = Path(directory)
        config = root / "port_git_map.json"
        history = root / "project_sprints.json"
        count = synthetic_registry(config, args.bytes)
        history.write_text('{"schema_version":1,"projects":{}}', encoding="utf-8")
        with NativeRegistryIndex(args.scanner.resolve()) as index:
            start = time.perf_counter()
            catalog = index.catalog(config, history)
            cold = time.perf_counter() - start
            start = time.perf_counter()
            assert index.catalog(config, history) == catalog
            warm = time.perf_counter() - start
            checkpoint = index.read_checkpoint(config, "synthetic", f"cp-{count - 1}")
            assert checkpoint["execution_revision"] == count - 1
            result = {"synthetic_only": True, "source_bytes": config.stat().st_size, "checkpoints": count,
                      "cold_catalog_seconds": cold, "warm_catalog_seconds": warm,
                      "selected_checkpoint_verified": True}
            if resource is not None:
                # ru_maxrss is KiB on Linux, bytes on macOS; keep units explicit.
                import sys
                result["rss_units"] = "KiB" if sys.platform.startswith("linux") else "platform_units"
                result["python_parent_maxrss"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                result["native_child_maxrss"] = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
            print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
