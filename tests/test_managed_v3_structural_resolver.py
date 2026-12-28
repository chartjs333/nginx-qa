"""Exercise shipped resolver on real Git conflict snapshots, with no model mock."""
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest


path=Path(__file__).resolve().parents[1]/"deploy/server/supervisor/jobs/merge-resolver.py"
spec=importlib.util.spec_from_file_location("structural_resolver",path)
resolver=importlib.util.module_from_spec(spec)
spec.loader.exec_module(resolver)


class StructuralResolverTests(unittest.TestCase):
    def test_disjoint_nested_edits_delete_and_add(self):
        self.assertEqual(resolver.merge({"x":{"a":0,"b":0},"remove":1},
             {"x":{"a":1,"b":0}},{"x":{"a":0,"b":2},"remove":1,"new":3}),
             {"x":{"a":1,"b":2},"new":3})
        for base,left,right in ((0,1,2),([0],[1],[2]),({"a":0},{},{"a":1}),(None,True,1)):
            with self.assertRaises(resolver.Unresolved):
                resolver.merge(base,left,right)
        with self.assertRaises(resolver.Unresolved):
            resolver.parse(b'{"secret":0,"secret":1}')

    def fixture(self,left,right,filename="settings.json"):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root=Path(tmp.name)
        def git(*a,allowed=(0,)):
            r=subprocess.run(["git","-C",str(root),*a],capture_output=True)
            self.assertIn(r.returncode,allowed,r.stderr)
            return r.stdout.decode().strip()
        git("init","--initial-branch=main","--template=")
        git("config","user.name","QA")
        git("config","user.email","qa@example.invalid")
        def commit(data,message):
            (root/filename).write_text(json.dumps(data)+"\n")
            git("add",filename)
            git("commit","-m",message)
            return git("rev-parse","HEAD")
        base=commit({"left":0,"right":0},"base")
        a=commit(left,"left")
        git("checkout","-B","other",base)
        b=commit(right,"right")
        tree=git("merge-tree","--write-tree",a,b,allowed=(1,)).splitlines()[0]
        seed=git("commit-tree",tree,"-p",a,"-p",b,"-m","unresolved")
        git("checkout","-B","resolver",seed)
        self.assertIn("<<<<<<<",(root/filename).read_text())
        return root,git,seed

    def run_in_repo(self,root):
        # The resolver is a worker executable whose cwd is the assigned repo.
        import os
        old=os.getcwd()
        try:
            os.chdir(root)
            resolver.resolve()
        finally:
            os.chdir(old)

    def test_real_conflicting_json_commits_safe_resolution(self):
        root,git,seed=self.fixture({"left":1,"right":0},{"left":0,"right":2})
        self.run_in_repo(root)
        self.assertEqual(json.loads((root/"settings.json").read_text()),{"left":1,"right":2})
        self.assertEqual(git("rev-parse","HEAD^"),seed)
        self.assertEqual(git("status","--porcelain"),"")

    def test_real_semantic_conflict_retains_unmodified_candidate(self):
        root,git,seed=self.fixture({"left":1,"right":0},{"left":2,"right":0})
        with self.assertRaises(resolver.Unresolved):
            self.run_in_repo(root)
        self.assertEqual(git("rev-parse","HEAD"),seed)
        self.assertEqual(git("status","--porcelain"),"")

    def test_non_json_conflict_is_not_guessed(self):
        root,git,seed=self.fixture({"left":1,"right":0},{"left":0,"right":2},"settings.txt")
        with self.assertRaises(resolver.Unresolved):
            self.run_in_repo(root)
        self.assertEqual(git("rev-parse","HEAD"),seed)


if __name__=="__main__":
    unittest.main()
