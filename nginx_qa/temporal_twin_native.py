"""Trusted bridge to real Managed Runtime v3 intake, result bundles and reviews.

The game never receives Git credentials or a review token. Only synthetic
structured task data is exported to an explicitly configured private project.
Existing Runtime v3 manages phone identities, rework, scheduling and leases.
"""
import hashlib
import re
from pathlib import Path

from .temporal_twin import TwinError, canonical, decode, name, require, sha
from .temporal_twin_game import expected_physiology, task_marker

TASK = "twin-evolution-task.json"
RESULT = "twin-evolution-result.json"
PHYSIOLOGY_RESULT = "twin-physiology-result.json"
MANIFEST = "orchestration/sprint.json"
OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")


def marker(scenario):
    return task_marker(scenario["id"], scenario["artifact"], scenario["proposal"])


def git_blob(git, repo, commit, path, limit=64 * 1024):
    size = git(repo, "cat-file", "-s", commit + ":" + path).stdout
    require(int(size) <= limit, "NATIVE_BLOB_LIMIT", 409)
    return git(repo, "show", commit + ":" + path).stdout


class GitTaskPublisher:
    def __init__(self, canonical_remote, target, template_ref, template_commit, *, scratch=None, allow_local=False):
        require(isinstance(template_commit, str) and OID.fullmatch(template_commit), "INVALID_TEMPLATE")
        require(isinstance(template_ref, str) and re.fullmatch(r"refs/heads/[A-Za-z0-9_/.-]{1,100}", template_ref)
                and ".." not in template_ref, "INVALID_TEMPLATE")
        require(isinstance(target, dict) and target.get("allow_create") is True, "EXPLICIT_PRIVATE_GIT_TARGET_REQUIRED")
        self.remote, self.target = canonical_remote, target
        self.ref, self.commit, self.scratch, self.allow_local = template_ref, template_commit, scratch, allow_local

    def publish(self, scenario):
        from .managed_git_safety import git, git_env, git_tempdir, scan_history
        from .managed_v3_publication import remote_env, remote_git
        ident = sha(scenario["id"])
        branch = "refs/heads/twin-evolution/" + ident
        with git_tempdir(prefix="twin-task-", scratch=self.scratch) as repo:
            git(repo, "init", "--bare", "--template=", "--object-format=" + ("sha1" if len(self.commit)==40 else "sha256"))
            with remote_env(self.remote, self.target, allow_local=self.allow_local) as (url, env):
                remote_git(repo, "fetch", "--no-tags", "--", url, self.ref + ":refs/heads/template", env=env)
                head = git(repo, "rev-parse", "refs/heads/template").stdout.decode().strip()
                require(head == self.commit, "TEMPLATE_MOVED", 409)
                for path in (TASK, RESULT, PHYSIOLOGY_RESULT):
                    require(not git(repo, "ls-tree", head, "--", path).stdout, "TEMPLATE_PATH_COLLISION", 409)
                manifest = decode(git_blob(git, repo, head, MANIFEST, 256 * 1024))
                # Existing importer validates all roles, hashes and workflow.
                # The trusted template defines who works and reviews; the game
                # supplies no executable commands or credentials.
                manifest["git"].update(source_ref=branch, expected_source_commit=None,
                                       assigned_branch="agent/twin-" + ident)
                reviewers = manifest["execution"]["reviewers"]
                require(len(reviewers) == 2 and len({r["id"] for r in reviewers}) == 2
                        and len({r["phone"] for r in reviewers}) == 2, "TEMPLATE_REVIEW_QUORUM")
                for i, reviewer in enumerate(reviewers):
                    reviewer["git_branch"] = "review/twin-" + ident + "-" + str(i)
                task = canonical(marker(scenario), 64 * 1024).encode()
                manifest["files"].append({"path": TASK, "sha256": hashlib.sha256(task).hexdigest()})
                git(repo, "read-tree", head)
                for path, data in ((TASK, task), (MANIFEST, canonical(manifest, 256 * 1024).encode())):
                    local = repo / "task-input"
                    local.write_bytes(data)
                    blob = git(repo, "hash-object", "-w", str(local)).stdout.decode().strip()
                    git(repo, "update-index", "--add", "--cacheinfo", "100644," + blob + "," + path)
                    local.unlink()
                tree = git(repo, "write-tree").stdout.decode().strip()
                # Deterministic commit on every retry; no force update of an occupied ref.
                author = {**git_env(), "GIT_AUTHOR_NAME": "Twin Controller", "GIT_AUTHOR_EMAIL": "twin@example.invalid",
                          "GIT_COMMITTER_NAME": "Twin Controller", "GIT_COMMITTER_EMAIL": "twin@example.invalid",
                          "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z"}
                commit = git(repo, "commit-tree", tree, "-p", head, "-m", "Synthetic evolution task", env=author).stdout.decode().strip()
                git(repo, "update-ref", "refs/heads/task", commit)
                require(scan_history(repo, "refs/heads/task")["clean"], "NATIVE_TASK_SECRET_SCAN_BLOCKED", 409)
                result = remote_git(repo, "ls-remote", "--heads", "--", url, branch, env=env).stdout.decode().split()
                if result:
                    require(result == [commit, branch], "TASK_BRANCH_CONFLICT", 409)
                else:
                    remote_git(repo, "push", "--force-with-lease=" + branch + ":", "--", url,
                               "refs/heads/task:" + branch, env=env)
                return branch, commit


def reviewed_result(state, domain):
    """Require the actual terminal result and two distinct decided approvals."""
    require(state["legacy_status"] == "completed", "NATIVE_NOT_COMPLETE", 409)
    tokens = [t for t in domain["workflow"]["transition_tokens"] if t["status"] == "terminal"]
    require(len(tokens) == 1, "NATIVE_TERMINAL_RESULT_AMBIGUOUS", 409)
    key = tokens[0]["result_key"]
    records = [r for r in domain["result_receipts"] if r["result_key"] == key]
    require(len(records) == 1 and records[0]["outcome"] == "DONE", "NATIVE_RESULT_UNVERIFIED", 409)
    receipt = records[0]
    assignments = [a for a in state["assignments"] if a["assignment_id"] == receipt["assignment_id"]]
    require(len(assignments) == 1 and assignments[0]["status"] == "completed"
            and tokens[0].get("source_occurrence_id") == assignments[0].get("occurrence_id")
            and tokens[0].get("source_node_id") == assignments[0].get("node_id")
            and bool(assignments[0].get("occurrence_id")) and bool(assignments[0].get("node_id")),
            "NATIVE_ASSIGNMENT_UNVERIFIED", 409)
    reviews = [r for r in domain["review_assignments"] if r["result_key"] == key]
    require(len(reviews) == 2 and len({r["reviewer_id"] for r in reviews}) == 2
            and len({r["reviewer_phone"] for r in reviews}) == 2, "REVIEW_QUORUM_REQUIRED", 409)
    for r in reviews:
        decisions = [d for d in domain["reviews"] if d["assignment_id"] == r["assignment_id"] and d["result_key"] == key]
        require(r["status"] == "decided" and r["decision"] == "APPROVE"
                and r["result_commit"] == receipt["result_commit"]
                and r["source_assignment_id"] == receipt["assignment_id"]
                and len(decisions) == 1 and decisions[0]["decision"] == "APPROVE",
                "REVIEW_QUORUM_REQUIRED", 409)
    return receipt, sorted(r["reviewer_id"] for r in reviews)


class NativeBridge:
    def __init__(self, game, intake, publisher, project, repository, consent):
        self.game, self.intake, self.publisher = game, intake, publisher
        self.project, self.repository, self.consent = project, repository, consent

    def submit(self, twin, scenario):
        branch, commit = self.publisher.publish(scenario)
        staged = self.intake.stage(self.project, {"repository_id": self.repository, "ref": branch,
            "manifest_path": MANIFEST, "idempotency_key": "twin-" + scenario["id"]})
        response = self.intake.activate(self.project, staged["id"]).response
        require(response["identity"]["commit"] == commit and response["workspace_source_commit"] == commit,
                "NATIVE_SOURCE_MISMATCH", 409)
        return self.game.bind(twin, scenario["id"], {"project": self.project, "sprint": response["sprint_id"],
                             "intake": staged["id"], "source_commit": commit})

    def verify(self, scenario):
        from .managed_v3_workflow import load
        from .managed_v3_publication import bundle_repo
        from .managed_runtime_v3 import file_digest
        from .managed_git_safety import git, GitOperationFailed
        binding = scenario["binding"]
        require(binding["project"] == self.project, "NATIVE_PROJECT_MISMATCH", 409)
        project, sprint = binding["project"], binding["sprint"]
        store = self.intake.store
        # Intake binding is authoritative, not values returned by a game client.
        with store.connect() as c:
            intake = c.execute("SELECT status,sprint,response FROM v3_intake_requests WHERE project=? AND id=?",
                               (project, binding["intake"])).fetchone()
            require(intake and intake[0] == "activated" and intake[1] == sprint, "NATIVE_INTAKE_MISMATCH", 409)
            response = decode(intake[2])
            require(response["identity"]["commit"] == binding["source_commit"] and
                    response["workspace_source_commit"] == binding["source_commit"], "NATIVE_SOURCE_MISMATCH", 409)
            state, _, domain = load(c, project, sprint)
            if state["legacy_status"] in ("failed", "blocked"):
                raise TwinError("NATIVE_SPRINT_BLOCKED", 409)
            if state["legacy_status"] != "completed":
                return None
            receipt, reviewers = reviewed_result(state, domain)
            row = c.execute("SELECT artifact,head FROM v3_results WHERE project=? AND sprint=? AND assignment=?",
                            (project, sprint, receipt["assignment_id"])).fetchone()
            require(row and row[0] == receipt["artifact"] and row[1] == receipt["result_commit"],
                    "NATIVE_BUNDLE_MISMATCH", 409)
            artifact, commit = sha(row[0]), row[1]
            require(OID.fullmatch(commit), "NATIVE_COMMIT_INVALID", 409)
        bundle = store.artifacts / (artifact + ".bundle")
        require(bundle.is_file() and not bundle.is_symlink() and file_digest(bundle) == artifact, "NATIVE_BUNDLE_MISMATCH", 409)
        with bundle_repo(bundle, head=commit, scratch=store.scratch) as (repo, _):
            expected = marker(scenario)
            try:
                git(repo, "merge-base", "--is-ancestor", binding["source_commit"], commit)
                expected_bytes = canonical(expected)
                for revision, path in ((binding["source_commit"], TASK), (commit, TASK), (commit, RESULT)):
                    require(canonical(decode(git_blob(git, repo, revision, path))) == expected_bytes,
                            "NATIVE_MARKER_MISMATCH", 409)
            except (GitOperationFailed, TwinError, ValueError):
                raise TwinError("NATIVE_MARKER_MISMATCH", 409) from None
            physiology_report = expected_physiology(scenario["proposal"])
            if physiology_report is not None:
                try:
                    calculated = decode(git_blob(git, repo, commit, PHYSIOLOGY_RESULT))
                    require(canonical(calculated) == canonical(physiology_report),
                            "NATIVE_PHYSIOLOGY_RESULT_MISMATCH", 409)
                except (GitOperationFailed, TwinError, ValueError):
                    raise TwinError("NATIVE_PHYSIOLOGY_RESULT_MISMATCH", 409) from None
        return {"binding": binding, "result_key": receipt["result_key"], "commit": commit,
                "bundle": artifact, "reviewers": reviewers, "marker": expected}

    def once(self, twin):
        name(twin)
        count = 0
        # A submitted task is checked first. Intake serializes active project
        # sprints; retries preserve the exact Git commit and intake request.
        rows = sorted(self.game.list(twin), key=lambda x: x["status"] != "submitted")
        for row in rows:
            if row["status"] not in ("pending", "submitted"):
                continue
            if not self.consent(twin, row["actor"]):
                # Revocation stops future processing/publication. Previously
                # submitted native work may finish, but cannot publish here.
                continue
            task = self.game.get(twin, row["id"])
            if row["status"] == "pending":
                self.submit(twin, task)
                return count + 1
            try:
                proof = self.verify(task)
            except TwinError as exc:
                if exc.status == 409:
                    self.game.block(twin, row["id"], exc.code)
                    return count + 1
                raise
            if proof:
                # Reload consent immediately before the irreversible append.
                if self.consent(twin, row["actor"]):
                    self.game.apply_verified(twin, row["id"], proof)
                    return count + 1
            return count
        return count
