"""Exact legacy multi-parent recovery using real Git bundles and v3 artifacts."""
import tempfile
from pathlib import Path
import unittest

from nginx_qa.managed_git_safety import git, git_env
from nginx_qa.managed_runtime_v3 import RuntimeStore
from nginx_qa.managed_v3_publication import install_bundle, bundle_repo
from nginx_qa.managed_v3_workflow import merge_inputs


class FrozenMergeTests(unittest.TestCase):
    def test_ordered_octopus_and_duplicate_provenance_is_restart_stable(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            store=RuntimeStore(root/"state",root/"artifacts")
            repo=root/"repo"
            repo.mkdir()
            git(repo,"init","--initial-branch=base","--template=")
            env=dict(git_env(),GIT_AUTHOR_NAME="Fixture",GIT_AUTHOR_EMAIL="fixture@example.invalid",
                     GIT_COMMITTER_NAME="Fixture",GIT_COMMITTER_EMAIL="fixture@example.invalid")
            def commit(name):
                (repo/name).write_text(name)
                git(repo,"add",name)
                git(repo,"commit","-m",name,env=env)
                return git(repo,"rev-parse","HEAD").stdout.decode().strip()
            base=commit("base")
            inputs=[]
            for index in range(3):
                git(repo,"checkout","-B",f"parent-{index}",base)
                head=commit(f"file-{index}")
                bundle=root/f"{index}.bundle"
                git(repo,"bundle","create",str(bundle),"HEAD")
                artifact,installed=install_bundle(store,bundle)
                self.assertEqual(head,installed)
                inputs.append((artifact,head))
            # The legacy commit retains declaration order, including an exact
            # duplicate result commit. Git commit-tree would fold that parent.
            inputs.insert(2,inputs[1])
            parents=[head for _,head in inputs]
            frozen={"strategy":"merge_no_ff","parents":[{"commit":head} for head in parents],
                    "author_name":"Legacy integration","author_email":"integration@example.invalid",
                    "author_timestamp":"2001-01-01T00:00:00+00:00",
                    "committer_name":"Legacy integration","committer_email":"integration@example.invalid",
                    "committer_timestamp":"2001-01-01T00:00:00+00:00",
                    "commit_message":"Legacy integration"}
            artifact,head=merge_inputs(store,inputs,frozen=frozen)
            with bundle_repo(store.artifacts/(artifact+".bundle")) as (merged,actual):
                self.assertEqual(actual,head)
                raw=git(merged,"cat-file","-p",head).stdout.decode()
                self.assertEqual([line[7:] for line in raw.splitlines() if line.startswith("parent ")],parents)
                files=git(merged,"ls-tree","--name-only",head).stdout.decode().splitlines()
                self.assertEqual(files,["base","file-0","file-1","file-2"])
            reopened=RuntimeStore(store.root,store.artifacts)
            self.assertEqual(merge_inputs(reopened,inputs,frozen={**frozen,"integration_commit":head})[1],head)
            with self.assertRaisesRegex(ValueError,"commit changed"):
                merge_inputs(reopened,inputs,frozen={**frozen,"integration_commit":"0"*40})
