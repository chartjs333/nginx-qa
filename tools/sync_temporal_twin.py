"""One-way JSONL observation spool bridge; safe resume with idempotent events.

A trusted source adapter writes complete lines with event_id, observed_at,
node, and measurements. This process never reads arbitrary remote URLs from
the feed and never writes back to the original.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import tempfile
import time
from urllib.parse import quote

from nginx_qa.temporal_twin import MAX_REQUEST, TwinError, decode, digest, name, require
from nginx_qa.temporal_twin_client import Client


def atomic_cursor(path, value):
    require(not path.is_symlink(), "INVALID_CURSOR")
    fd, tmp = tempfile.mkstemp(prefix=".cursor-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(value, f, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def sync_once(client, twin, spool, cursor):
    name(twin)
    require(spool.is_file() and not spool.is_symlink() and not cursor.is_symlink()
            and spool.resolve() != cursor.resolve(), "INVALID_SPOOL")
    with spool.open("rb") as f:
        info = os.fstat(f.fileno())
        identity = [info.st_dev, info.st_ino]
        binding = digest([client.base, twin])
        state = {"identity": identity, "offset": 0, "binding": binding}
        if cursor.exists():
            with cursor.open("rb") as checkpoint:
                state = decode(checkpoint.read(4097), 4096)
            require(isinstance(state, dict) and set(state) == {"identity", "offset", "binding"}
                    and state["binding"] == binding
                    and state["identity"] == identity and type(state["offset"]) is int
                    and 0 <= state["offset"] <= info.st_size, "SPOOL_ROTATED_OR_TRUNCATED", 409)
        f.seek(state["offset"])
        delivered = 0
        # Bounded work per polling cycle. Never advance before a durable receipt.
        while delivered < 100:
            line = f.readline(MAX_REQUEST + 1)
            if not line:
                break
            require(len(line) <= MAX_REQUEST, "PAYLOAD_LIMIT", 413)
            if not line.endswith(b"\n"):
                break  # wait for the producer to finish the line
            body = decode(line)
            result = client.call("POST", "/v1/twins/" + quote(twin, safe="") + "/observations", body)
            require(isinstance(result, dict) and isinstance(result.get("snapshot"), str),
                    "INVALID_REMOTE_RECEIPT", 503)
            from nginx_qa.temporal_twin import sha
            sha(result["snapshot"])
            state["offset"] = f.tell()
            atomic_cursor(cursor, state)
            delivered += 1
        return delivered


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--twin", required=True)
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--spool", required=True, type=Path)
    parser.add_argument("--cursor", required=True, type=Path)
    parser.add_argument("--ca-file")
    parser.add_argument("--watch", action="store_true")
    parser.add_argument("--interval", type=int, default=5)
    parser.add_argument("--allow-private-http", action="store_true",
                        help="explicitly allow trusted lab/internal plaintext transport")
    args = parser.parse_args()
    try:
        require(1 <= args.interval <= 300)
        client = Client(args.endpoint, args.token_file, allow_plaintext=args.allow_private_http, ca_file=args.ca_file)
        while True:
            try:
                sync_once(client, args.twin, args.spool, args.cursor)
            except TwinError as exc:
                if not args.watch or exc.status not in (429, 500, 502, 503, 504):
                    raise
            if not args.watch:
                break
            time.sleep(args.interval)
    except (TwinError, OSError, ValueError) as exc:
        code = exc.code if isinstance(exc, TwinError) else "SPOOL_UNAVAILABLE"
        parser.exit(1, "observation bridge stopped: " + code + "\n")


if __name__ == "__main__":
    main()
