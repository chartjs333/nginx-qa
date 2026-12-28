"""Storage policies on real files and SQLite; no fake production quota."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from nginx_qa.managed_runtime_v3 import RuntimeStore
from nginx_qa.managed_v3_storage import (admission_allowed, artifact_budget, collect_orphans, collect_one, usage,
                                         quota_snapshot, database, MIB)


class StorageTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.store=RuntimeStore(self.root/"state",self.root/"artifacts")

    def test_orphan_collection_keeps_recent_corrupt_and_unknown_files(self):
        def put(data,old=True,corrupt=False):
            sha=hashlib.sha256(data).hexdigest()
            path=self.store.artifacts/(sha+".bundle")
            path.write_bytes(b"corrupt" if corrupt else data)
            if old:
                os.utime(path,(100,100))
            return path
        old=put(b"old")
        recent=put(b"recent",False)
        corrupt=put(b"evidence",corrupt=True)
        unknown=self.store.artifacts/"unrecognized";unknown.write_text("keep")
        partial=self.store.artifacts/".bundle-abc123_4";partial.write_text("interrupted installer")
        os.utime(partial,(100,100))
        retained=put(b"persisted receipt")
        with self.store.connect() as c:
            c.execute("INSERT INTO packages VALUES('fixture')")
            c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)",("p","s",json.dumps({"artifact":retained.stem}),"{}","fixture"))
        self.assertEqual(collect_orphans(self.store,now=time.time(),grace=3600),2)
        self.assertFalse(partial.exists())
        self.assertTrue(retained.exists())
        self.assertFalse(old.exists())
        self.assertTrue(all(p.exists() for p in (recent,corrupt,unknown)))

    @unittest.skipUnless(os.name=="posix","Linux read-only SQLite WAL")
    def test_idle_connection_keeps_readonly_wal_available(self):
        # The sidecar volume is read-only in Compose. An idle live writer
        # connection makes WAL/SHM available without granting write access.
        with self.store.connect() as anchor:
            anchor.execute("SELECT 1 FROM attempts LIMIT 1").fetchall()
            self.assertTrue(Path(str(self.store.path)+"-wal").is_file())
            self.assertTrue(Path(str(self.store.path)+"-shm").is_file())
            self.store.root.chmod(0o555)
            try:
                with closing(database(self.store.root)) as read:
                    self.assertEqual(read.execute("SELECT COUNT(*) FROM attempts").fetchone()[0],0)
                    with self.assertRaises(Exception) as exc:
                        read.execute("DELETE FROM attempts")
                    self.assertIn("readonly",str(exc.exception))
            finally:
                self.store.root.chmod(0o700)

    def test_gc_never_removes_active_or_corrupt_result(self):
        slot="slot-a";gen="gen";sha="a"*64;aid="a"
        work={slot:self.root/"work"};results={slot:self.root/"results"}
        for p in (*work.values(),*results.values()):
            p.mkdir()
        folder=work[slot]/gen;folder.mkdir()
        source=results[slot]/(gen+".bundle");source.write_bytes(b"kept")
        (self.store.artifacts/(sha+".bundle")).write_bytes(b"wrong digest")
        row={"generation":gen,"artifact":sha,"project":"p","sprint":"s","assignment":aid,
             "snapshot_json":json.dumps({"generation":gen,"phase":"completed","slot":slot,
                                          "project":"p","sprint":"s","assignment":aid}),
             "state_json":json.dumps({"assignments":[{"assignment_id":aid,"status":"active"}],"active_assignment_ids":[aid]})}
        self.assertFalse(collect_one(row,self.store.artifacts,work,results))
        row["state_json"]=json.dumps({"assignments":[{"assignment_id":aid,"status":"completed"}],"active_assignment_ids":[]})
        with self.assertRaisesRegex(ValueError,"archive digest mismatch"):
            collect_one(row,self.store.artifacts,work,results)
        self.assertTrue(folder.is_dir() and source.is_file())
        self.assertFalse((results[slot]/(gen+".collected")).exists())

    def test_artifact_admission_limit(self):
        with patch.dict(os.environ,{"NGINX_QA_ARTIFACT_QUOTA_BYTES":str(16*MIB),"NGINX_QA_STORAGE_RESERVE_BYTES":"0"}):
            artifact_budget(self.store,1)
            with self.assertRaisesRegex(ValueError,"ARTIFACT_QUOTA"):
                artifact_budget(self.store,17*MIB)

    def test_stale_or_unhealthy_heartbeat_blocks_admission(self):
        path=self.root/"heartbeat.json"
        with patch.dict(os.environ,{"NGINX_QA_MANAGED_QUOTA_STATUS":str(path)}):
            self.assertFalse(admission_allowed())
            for ready,age,expected in ((True,5,True),(True,60,False),(False,0,False)):
                path.write_text(json.dumps({"at":time.time()-age,"ready":ready}))
                self.assertEqual(admission_allowed(),expected)

    @unittest.skipUnless(os.scandir in os.supports_fd and hasattr(os,"O_NOFOLLOW"),"Linux FD traversal")
    def test_usage_does_not_follow_symlinks_and_limits_entries(self):
        work=self.root/"work";work.mkdir()
        outside=self.root/"outside";outside.mkdir()
        (outside/"big").write_bytes(bytes(MIB))
        (work/"link").symlink_to(outside,target_is_directory=True)
        (work/"small").write_bytes(b"abc")
        size,entries=usage(work)
        self.assertEqual(entries,2)
        self.assertLess(size,MIB)
        with self.assertRaisesRegex(ValueError,"inode limit"):
            usage(work,entry_limit=1)

    @unittest.skipUnless(os.scandir in os.supports_fd and hasattr(os,"O_NOFOLLOW"),"Linux FD traversal")
    def test_overquota_slot_refuses_new_work(self):
        roots={s:self.root/("work-"+s) for s in ("slot-a","slot-b")}
        results={s:self.root/("result-"+s) for s in roots}
        for p in (*roots.values(),*results.values()):
            p.mkdir()
        generation=roots["slot-a"]/"gen";generation.mkdir()
        with (generation/"huge").open("wb") as f:
            f.truncate(17*MIB)
        with patch.dict(os.environ,{"NGINX_QA_WORKSPACE_QUOTA_BYTES":str(16*MIB),
                                   "NGINX_QA_STORAGE_RESERVE_BYTES":"0"}):
            with self.store.connect() as c:
                c.execute("INSERT INTO packages VALUES('fixture')")
                c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)",("p","s","{}","{}","fixture"))
                c.execute("INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase) VALUES(?,?,?,?,?,?)",
                          ("gen","p","s","a","{}","running"))
            stopped=[]
            result=quota_snapshot(self.store.root,roots,results,stop=stopped.append)
            self.assertEqual(stopped,["gen"])
            self.assertFalse(result["ready"])
            self.assertFalse(result["slots"]["slot-a"]["ready"])
            self.assertTrue(result["slots"]["slot-b"]["ready"])
            with patch.dict(os.environ,{"NGINX_QA_REQUIRE_BOUNDED_FILESYSTEM":"1"}):
                # An ordinary shared filesystem never passes strict admission,
                # even if its reported capacity happens to fit the budget.
                self.assertFalse(quota_snapshot(self.store.root,roots,results)["ready"])


if __name__=="__main__":
    unittest.main()
