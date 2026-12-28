"""Fail CI on missing shard evidence or tests never passing in any real OS/service job."""
from collections import Counter, defaultdict
import argparse
import hashlib
import json
from pathlib import Path


def sha(ids):
    return hashlib.sha256("\n".join(ids).encode()).hexdigest()


def audit(reports, required=("ubuntu-latest","windows-2022"), supplemental="postgres-redis"):
    groups=defaultdict(list)
    for report in reports:
        groups[report["environment"]].append(report)
    commits={report["commit"] for report in reports}
    if set(groups)!=set((*required,supplemental)):
        raise ValueError("unexpected or missing regression environments")
    if len(commits)!=1 or None in commits:
        raise ValueError("reports must identify the same exact commit")
    expected=None
    coverage=Counter()
    skips=[]
    for environment in (*required,supplemental):
        group=groups[environment]
        if not group:
            raise ValueError(f"missing environment: {environment}")
        shard_count=group[0]["shards"]
        if len(group)!=shard_count or {r["shard"] for r in group}!=set(range(shard_count)):
            raise ValueError(f"missing or duplicate shards: {environment}")
        if any(r["shards"]!=shard_count or r["discovered"]!=group[0]["discovered"] for r in group):
            raise ValueError(f"inconsistent shard metadata: {environment}")
        if len({r["discovery_sha256"] for r in group})!=1:
            raise ValueError(f"discovery changed among shards: {environment}")
        ids=Counter()
        passed=Counter()
        for r in group:
            selected=r["selected_ids"]
            if not r["success"] or len(selected)!=r["selected"] or sha(selected)!=r["shard_sha256"]:
                raise ValueError(f"invalid or failed shard: {environment}/{r['shard']}")
            ids.update(selected)
            if r["tests_run"]!=len(selected):
                raise ValueError(f"test execution count mismatch: {environment}/{r['shard']}")
            if Counter(o["id"] for o in r["outcomes"])!=Counter(selected):
                raise ValueError(f"test outcome inventory mismatch: {environment}/{r['shard']}")
            for outcome in r["outcomes"]:
                if outcome["outcome"]=="passed":
                    passed[outcome["id"]]+=1
                elif outcome["outcome"]=="skipped":
                    skips.append({"environment":environment,**outcome})
                else:
                    raise ValueError(f"non-passing outcome: {environment}/{outcome['id']}")
        if (sum(ids.values())!=group[0]["discovered"] or passed-ids
                or sha(sorted(ids.elements()))!=group[0]["discovery_sha256"]):
            raise ValueError(f"discovery or results mismatch: {environment}")
        if environment in required:
            if expected is None:
                expected=ids
            elif expected!=ids:
                raise ValueError("OS discovery inventories differ")
        elif ids-expected:
            raise ValueError("supplemental suite is not a subset of full discovery")
        coverage |= passed
    missing=list((expected-coverage).elements())
    return {"commit":next(iter(commits)),"discovered":sum(expected.values()),
            "covered":sum((expected & coverage).values()),"not_passed":missing,"skipped":skips}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    reports=[json.loads(p.read_text(encoding="utf-8")) for p in sorted(args.reports.rglob("regression-report.json"))]
    result=audit(reports)
    args.output.write_text(json.dumps(result,indent=2,ensure_ascii=False)+"\n",encoding="utf-8")
    print(json.dumps({k:v for k,v in result.items() if k!="skipped"},indent=2))
    return 1 if result["not_passed"] else 0


if __name__=="__main__":
    raise SystemExit(main())
