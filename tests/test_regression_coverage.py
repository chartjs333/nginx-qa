import unittest
from tools.audit_regression_coverage import audit, sha


def report(env,ids,outcomes):
    return {"commit":"fixture","environment":env,"shard":0,"shards":1,"selected":len(ids),
            "discovered":len(ids),"selected_ids":ids,"discovery_sha256":sha(sorted(ids)),"shard_sha256":sha(ids),
            "success":True,"tests_run":len(ids),"outcomes":[{"id":t,"outcome":v} for t,v in zip(ids,outcomes)]}


class CoverageAuditTests(unittest.TestCase):
    def test_os_and_real_service_complement_each_other(self):
        ids=["linux","windows","db"]
        reports=[report("ubuntu-latest",ids,["passed","skipped","skipped"]),
                 report("windows-2022",ids,["skipped","passed","skipped"]),
                 report("postgres-redis",["db"],["passed"])]
        result=audit(reports)
        self.assertEqual(result["not_passed"],[])
        self.assertEqual(result["covered"],3)
        self.assertEqual(len(result["skipped"]),4)
        reports[2]["outcomes"][0]["outcome"]="skipped"
        self.assertEqual(audit(reports)["not_passed"],["db"])

    def test_missing_or_forged_inventory_fails(self):
        ids=["a"]
        reports=[report("ubuntu-latest",ids,["passed"]),
                 report("windows-2022",ids,["passed"]),
                 report("postgres-redis",ids,["passed"])]
        with self.assertRaises(ValueError):
            audit(reports[:2])
        reports[1]["shard_sha256"]="wrong"
        with self.assertRaises(ValueError):
            audit(reports)

    def test_duplicate_missing_and_fabricated_skip_are_rejected(self):
        ids=["a","b"]
        a=report("ubuntu-latest",ids,["passed","passed"])
        b=report("windows-2022",ids,["passed","passed"])
        c=report("postgres-redis",["a"],["passed"])
        a["outcomes"][0]["id"]="b"
        with self.assertRaises(ValueError):
            audit([a,b,c])
        a=report("ubuntu-latest",ids,["passed","passed"])
        a["discovery_sha256"]=sha(["a","a"])
        with self.assertRaises(ValueError):
            audit([a,b,c])
