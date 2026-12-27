"""Run a disjoint slice of the ordinary unittest discovery suite.

Keep each discovered module suite intact, including custom load_tests hooks,
and preserve discovery order within each shard. Greedy deterministic assignment
balances test counts. No tests are excluded, even duplicate discovered tests.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import unittest


def partition(suite: unittest.TestSuite, shard_count: int):
    if shard_count < 1:
        raise ValueError("shard count must be positive")
    modules = list(suite)
    loads = [0] * shard_count
    indexes: list[list[int]] = [[] for _ in loads]
    for i in sorted(range(len(modules)), key=lambda i: (-modules[i].countTestCases(), i)):
        target = min(range(shard_count), key=lambda j: (loads[j], j))
        indexes[target].append(i)
        loads[target] += modules[i].countTestCases()
    return [unittest.TestSuite(modules[i] for i in sorted(j)) for j in indexes]


def test_ids(suite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from test_ids(item)
        else:
            yield item.id()


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--shards", type=int, required=True)
    p.add_argument("--index", type=int, required=True)
    args = p.parse_args()
    if not 0 <= args.index < args.shards:
        p.error("index must be in [0, shards)")
    discovery = unittest.defaultTestLoader.discover("tests")
    parts = partition(discovery, args.shards)
    ids = list(test_ids(discovery))
    # Retain multiplicity and compare before running (unittest mutates suites).
    assert sorted(ids) == sorted(i for part in parts for i in test_ids(part))
    total = sum(part.countTestCases() for part in parts)
    selected = parts[args.index]
    print(json.dumps({
        "discovered": total,
        "shard": args.index,
        "shards": args.shards,
        "selected": selected.countTestCases(),
        "discovery_sha256": hashlib.sha256("\n".join(ids).encode()).hexdigest(),
        "shard_sha256": hashlib.sha256("\n".join(test_ids(selected)).encode()).hexdigest(),
    }), flush=True)
    return 0 if unittest.TextTestRunner(verbosity=2).run(selected).wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
