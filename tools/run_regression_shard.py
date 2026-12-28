"""Run a disjoint slice of the ordinary unittest discovery suite.

Keep each discovered module suite intact, including custom load_tests hooks,
and preserve discovery order within each shard. Greedy deterministic assignment
balances test counts. No tests are excluded, even duplicate discovered tests.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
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


class AuditResult(unittest.TextTestResult):
    """Machine-readable outcomes, independent of interleaved child output."""
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.outcomes=[]
    def record(self,test,outcome,reason=None):
        entry={"id":test.id(),"outcome":outcome}
        if reason is not None:
            entry["reason"]=str(reason)
        self.outcomes.append(entry)
    def addSuccess(self,test):
        super().addSuccess(test)
        self.record(test,"passed")
    def addSkip(self,test,reason):
        super().addSkip(test,reason)
        self.record(test,"skipped",reason)
    def addError(self,test,err):
        super().addError(test,err)
        self.record(test,"error")
    def addFailure(self,test,err):
        super().addFailure(test,err)
        self.record(test,"failed")
    def addExpectedFailure(self,test,err):
        super().addExpectedFailure(test,err)
        self.record(test,"expected_failure")
    def addUnexpectedSuccess(self,test):
        super().addUnexpectedSuccess(test)
        self.record(test,"unexpected_success")
    def addSubTest(self,test,subtest,err):
        super().addSubTest(test,subtest,err)
        if err is not None:
            self.record(subtest,"failed_subtest")


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--shards", type=int, required=True)
    p.add_argument("--index", type=int, required=True)
    p.add_argument("--pattern",default="test*.py")
    p.add_argument("--report",type=Path)
    p.add_argument("--environment",default=sys.platform)
    args = p.parse_args()
    if not 0 <= args.index < args.shards:
        p.error("index must be in [0, shards)")
    discovery = unittest.defaultTestLoader.discover("tests",pattern=args.pattern)
    parts = partition(discovery, args.shards)
    ids = list(test_ids(discovery))
    # Retain multiplicity and compare before running (unittest mutates suites).
    assert sorted(ids) == sorted(i for part in parts for i in test_ids(part))
    total = sum(part.countTestCases() for part in parts)
    selected = parts[args.index]
    selected_ids=list(test_ids(selected))
    metadata={
        "discovered": total,
        "shard": args.index,
        "shards": args.shards,
        "selected": selected.countTestCases(),
        "discovery_sha256": hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest(),
        "shard_sha256": hashlib.sha256("\n".join(selected_ids).encode()).hexdigest(),
    }
    print(json.dumps(metadata),flush=True)
    result=unittest.TextTestRunner(verbosity=2,resultclass=AuditResult).run(selected)
    if args.report:
        args.report.write_text(json.dumps({**metadata,"environment":args.environment,
            "commit":os.environ.get("GITHUB_SHA"),"pattern":args.pattern,"selected_ids":selected_ids,
            "tests_run":result.testsRun,"success":result.wasSuccessful(),"outcomes":result.outcomes},
            ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
