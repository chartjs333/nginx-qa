"""Offline v2 cutover and single-host native runtime v3 control plane.

The retired source database is fenced; the native executor sees only a verified
Git bundle and the fixed native attempt protocol. Exact historical snapshots
are private audit data, never mounted in an executor.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager, nullcontext
from dataclasses import asdict, replace
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import time
from types import SimpleNamespace

from jsonschema import Draft202012Validator
from .checkpoint_store import canonical, iter_managed, validate_managed_anchor, validate_record
from .native_managed_pool import ManagedAttempt, NativeManagedProcessAdapter, export_stopped_host_attempt
from .native_supervisor import SupervisorRejected, SupervisorUnavailable

SCHEMA = Path(__file__).resolve().parents[1] / "schemas/managed-runtime-state-v3.schema.json"
TERMINAL = {"completed", "failed", "stopped"}
DB_NAME = "managed-runtime-v3.sqlite3"
MAX_BUNDLE = 2 * 1024**3


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def file_digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def write_json(path, value):
    with path.open("x", encoding="utf-8") as f:
        f.write(canonical(value) + "\n")
        f.flush()
        os.fsync(f.fileno())


def read_json(path):
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def _safe_file(root, name):
    path = root / name
    _require(path.parent == root and not path.is_symlink() and path.is_file(), "package file missing or unsafe")
    return path


def _records(values, key):
    result = {}
    for item in values:
        value = item[key]
        _require(value not in result, "duplicate legacy or v3 identity")
        result[value] = item
    return result


def _select(record, keys):
    return {k: record[k] for k in keys}


def validate_state(state):
    """Strict schema plus cross-record identities and native capability checks."""
    validator = Draft202012Validator(read_json(SCHEMA))
    if not validator.is_valid(state):
        raise ValueError("invalid managed runtime schema v3")
    assignments = _records(state["assignments"], "assignment_id")
    workspaces = _records(state["workspaces"], "workspace_id")
    leases = _records(state["branch_leases"], "lease_id")
    keys = [(l["mirror_storage_key"], l["branch"].casefold()) for l in leases.values()
            if l["status"] == "active" and l["mode"] == "write"]
    _require(len(keys) == len(set(keys)), "duplicate active write-branch lease")
    _records(state["integration_workspaces"], "workspace_artifact_id")
    for result in _records(state.get("result_artifacts", []), "result_key").values():
        _require(result["assignment_id"] in assignments, "legacy result artifact has no assignment")
    attempts = _records(state["native_attempts"], "assignment")
    _records(state["native_attempts"], "generation")
    _records(state["native_attempts"], "process")
    active = set(state["active_assignment_ids"])
    _require(state["legacy_status"] == "active" or not active, "terminal sprint has live assignments")
    _require(active <= assignments.keys(), "active assignment missing")
    for a in assignments.values():
        w = workspaces.get(a["workspace_id"])
        _require(w and w["assignment_id"] == a["assignment_id"] and
                 w["source_commit"] == a["source_commit"] and
                 w["initial_head_commit"] == a["initial_head_commit"], "assignment/workspace mismatch")
        lease = leases.get(a["branch_lease_id"])
        if a["branch_lease_id"] is not None:
            _require(lease and lease["assignment_id"] == a["assignment_id"] and
                     lease["branch"] == w["legacy_branch"] and
                     lease["source_commit"] == a["source_commit"] and
                     lease["initial_head_commit"] == a["initial_head_commit"], "assignment/lease mismatch")
            _require(lease["status"] == ("released" if a["status"] in ("completed", "failed", "blocked")
                                         else "active"), "branch lease lifecycle mismatch")
        else:
            _require(w["legacy_branch"] is None, "unleased write branch")
    for a_id in active:
        _require(assignments[a_id]["status"] in ("prepared", "active", "reviews_pending"), "terminal assignment is active")
    for a_id, spec in attempts.items():
        a = assignments.get(a_id)
        _require(a and a_id in active and state["legacy_status"] == "active", "native attempt not active")
        w = workspaces[a["workspace_id"]]
        attempt = ManagedAttempt(**spec)
        attempt.wire()
        _require(attempt.project == state["project_id"] and attempt.sprint == state["sprint_id"] and
                 attempt.artifact == w["artifact"] and attempt.git_head == w["head"] and
                 attempt.git_branch == w["native_branch"] and attempt.git_cwd == w["cwd"],
                 "native workspace identity mismatch")
        _require(w["artifact"] is not None and (w["legacy_branch"] is None or
                 w["native_branch"] == w["legacy_branch"]), "native attempt missing bundle or write branch")
    for a_id, a in assignments.items():
        expected = ("native" if a_id in attempts else "awaiting_job") if a_id in active else "historical"
        _require(a["migration_state"] == expected, "assignment migration disposition mismatch")
        w = workspaces[a["workspace_id"]]
        _require(a_id not in active or w["artifact"] is not None, "active worktree not staged")
    _require({w["workspace_id"] for w in workspaces.values()} ==
             {a["workspace_id"] for a in assignments.values()}, "orphan workspace")
    _require(set(leases) == {a["branch_lease_id"] for a in assignments.values() if a["branch_lease_id"]},
             "orphan branch lease")
    return state


def _git(root, *args):
    # No inherited GIT_* values, global credential helpers, filters or remote
    # network operations. Source is a trusted local, stopped workspace.
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "WINDIR", "TEMP", "TMP") if k in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0")
    result = subprocess.run(["git", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=" + os.devnull,
                             "-C", str(root), *args], env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=600)
    _require(result.returncode == 0, "local Git verification/export failed")
    return result.stdout.decode("utf-8", errors="strict").strip()


def _clean_worktree(root):
    status_args=("status","--porcelain=v1","--untracked-files=all","--ignored=matching")
    from .managed_git_safety import git
    flags=git(root,"ls-files","-v","-z").stdout.split(b"\0")
    if any(f and (f[:1].islower() or f.startswith(b"S ")) for f in flags):
        return False
    if not _git(root,*status_args):
        return True
    # Windows worktrees may have CRLF bytes because Git's system/global
    # core.autocrlf was in effect at checkout. Do not import that Git config
    # (which can contain credential helpers, filters, or arbitrary commands).
    # Read only two enumerated, non-executable normalization settings, then
    # repeat the entire clean/untracked/ignored check in the sanitized env.
    lookup_env={k:os.environ[k] for k in ("PATH","SystemRoot","WINDIR","TEMP","TMP",
        "HOME","USERPROFILE","XDG_CONFIG_HOME","PROGRAMDATA","ProgramFiles") if k in os.environ}
    lookup_env["GIT_TERMINAL_PROMPT"]="0"
    overrides=[]
    crlf=None
    for key,allowed in (("core.autocrlf",{"true","false","input"}),
                        ("core.eol",{"lf","crlf","native"})):
        proc=subprocess.run(["git","-C",str(root),"config","--get",key],
            env=lookup_env,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=30)
        if proc.returncode==0:
            value=proc.stdout.decode("ascii").strip().lower()
            _require(value in allowed,"unsupported Git normalization setting")
            overrides.extend(("-c",key+"="+value))
            if key=="core.autocrlf":
                crlf=value
        elif proc.returncode!=1:
            raise ValueError("Git normalization configuration could not be verified")
    if crlf not in ("true","input"):
        return False
    # Git status may still report a stat-cache-only modification when the
    # normalized blob is identical. Test both actual diffs and explicitly
    # enumerate all untracked and ignored files instead of trusting that cache.
    if (git(root,*overrides,"ls-files","--others","--exclude-standard","-z").stdout or
        git(root,*overrides,"ls-files","--others","--ignored","--exclude-standard","-z").stdout):
        return False
    opts=("--quiet","--no-ext-diff","--no-textconv","--ignore-submodules=none")
    return (git(root,*overrides,"diff",*opts,"--",allowed=(0,1)).returncode==0 and
            git(root,*overrides,"diff","--cached",*opts,"HEAD","--",allowed=(0,1)).returncode==0)


def export_workspace(record, process, managed_root, artifacts):
    """Verify actual linked worktree, commit ancestry and clean state, not a host path copy."""
    root = Path(record["expected_root"]).resolve(strict=True)
    _require(root.is_relative_to(managed_root) and root != managed_root and
             root == Path(record["actual_git_toplevel"]).resolve(strict=True), "worktree path mismatch")
    _require(root == Path(_git(root, "rev-parse", "--show-toplevel")).resolve(strict=True) and
             Path(_git(root, "rev-parse", "--absolute-git-dir")).resolve(strict=True) ==
             Path(record["actual_git_dir"]).resolve(strict=True), "Git worktree identity mismatch")
    _require(_clean_worktree(root),
             "dirty, untracked or ignored worktree files require operator review")
    head = _git(root, "rev-parse", "HEAD")
    _git(root, "merge-base", "--is-ancestor", record["initial_head_commit"], head)
    _git(root, "merge-base", "--is-ancestor", record["source_commit"], head)
    branch = record["assigned_branch"]
    current = _git(root, "rev-parse", "--abbrev-ref", "HEAD")
    _require(current == (branch or "HEAD"), "Git branch no longer matches the lease")
    if branch is None:
        _require(head == record["initial_head_commit"], "read-only checkout changed")
        branch = "native-read-" + digest(record["workspace_id"])[:24]
    _require(not any(line.startswith("160000 ") for line in _git(root, "ls-tree", "-r", head).splitlines()),
             "submodules must be staged through a separately reviewed migration")
    cwd = Path(process["cwd"]).resolve(strict=True)
    _require(cwd.is_dir() and cwd.is_relative_to(root), "legacy cwd escapes verified worktree")
    relative = cwd.relative_to(root).as_posix()
    # Git bundle preserves objects/commit IDs; no .git config, worktree admin
    # directory, hooks, ignored files, credential helper, or remote URL copied.
    temporary = artifacts / ("pending-" + digest(record["workspace_id"]) + ".bundle")
    _git(root, "bundle", "create", str(temporary), "HEAD")
    _require(0 < temporary.stat().st_size <= MAX_BUNDLE, "Git bundle outside size limit")
    with temporary.open("rb+") as f:
        os.fsync(f.fileno())
    artifact = file_digest(temporary)
    final = artifacts / (artifact + ".bundle")
    if final.exists():
        _require(file_digest(final) == artifact, "bundle collision")
        temporary.unlink()
    else:
        temporary.rename(final)
    return {"artifact": artifact, "head": head, "native_branch": branch, "cwd": relative}


def _project_state(state, policy, artifacts):
    """One validated v2 snapshot -> strict v3 identities, no host capabilities."""
    _require(state["schema_version"] == 2, "only validated legacy schema v2 may be cut over")
    project, sprint = state["identity"]["project_id"], state["sprint_id"]
    assignments = []
    raw_workspaces = _records(state["workspaces"], "workspace_id")
    processes = _records(state["processes"], "process_id")
    ports = _records(state["port_leases"], "lease_id")
    active = state["active_assignment_ids"] if state["status"] == "active" else []
    _require(state["status"] != "preparing", "preparing sprint must finish or be aborted on source")
    _require(all(p["state"] in ("STOPPED", "FAILED") for p in processes.values()) and
             all(p["status"] == "released" for p in ports.values()), "host ownership is not quiescent")
    leases = [_select(l, ("lease_id", "assignment_id", "branch", "source_commit", "initial_head_commit",
                          "status", "mode", "acquired_at", "released_at", "mirror_storage_key"))
              for l in state["branch_leases"]]
    workspaces, attempts, used = [], [], set()
    for raw in state["assignments"]:
        a = _select(raw, ("assignment_id", "node_id", "occurrence_id", "status", "workspace_id",
                          "source_commit", "initial_head_commit"))
        a["branch_lease_id"] = raw.get("branch_lease_id")
        assignments.append(a)
        w = raw_workspaces[a["workspace_id"]]
        w3 = _select(w, ("workspace_id", "assignment_id", "source_commit", "initial_head_commit"))
        w3.update(legacy_branch=w["assigned_branch"], artifact=None, head=None, native_branch=None, cwd=None)
        if a["assignment_id"] in active:
            # Only an explicitly mapped, terminal attempt can be relaunched;
            # no guessed mapping, no implicit execution of legacy argv.
            candidates = [p for p in processes.values()
                          if p["assignment_id"] == a["assignment_id"] and p["process_id"] in policy]
            _require(len(candidates) <= 1, "active assignment has multiple approved stopped attempts")
            if candidates:
                from .managed_continuity import _recovery_settles_context, _is_rework_limit_context
                unresolved=[ctx for ctx in state.get("coordinator_contexts",[]) if
                    ctx.get("failed_assignment_id")==a["assignment_id"] and not _is_rework_limit_context(ctx) and
                    not any(r.get("context_id")==ctx["context_id"] and _recovery_settles_context(state,r)
                            for r in state.get("recovery_records",[]))]
                _require(not unresolved,"assignment with unresolved Coordinator recovery must not relaunch")
                _require(a["status"] != "reviews_pending", "review-pending legacy assignment must not relaunch")
                p = candidates[0]
                _require(p["workspace_id"] == w["workspace_id"], "legacy process workspace mismatch")
                mapping = policy[p["process_id"]]
                _require(set(mapping) == {"legacy_command", "job", "port", "health_path", "startup_seconds"},
                         "invalid explicit native job mapping")
                used.add(p["process_id"])
                generation = "v3-" + digest([project, sprint, a["assignment_id"], p["process_id"]])[:48]
                context = SimpleNamespace(project_id=project, sprint_id=sprint, process=p,
                                          lease=ports[p["port_lease_id"]], runtime_state=state)
                spec = export_stopped_host_attempt(context, generation=generation, job=mapping["job"],
                                                   expected_legacy_command=mapping["legacy_command"],
                                                   isolated_workspace=True, startup_seconds=mapping["startup_seconds"])
                _require(mapping["port"] not in {lease["port"] for lease in ports.values()}, "native loopback port must be newly allocated")
                w3.update(export_workspace(w, p, Path(state["runtime_config"]["managed_root"]).resolve(strict=True),
                                           artifacts))
                spec = replace(spec, port=mapping["port"], health_path=mapping["health_path"],
                               artifact=w3["artifact"], git_head=w3["head"],
                               git_branch=w3["native_branch"], git_cwd=w3["cwd"])
                spec.wire()
                attempts.append(asdict(spec))
                a["migration_state"] = "native"
            else:
                # Agent-only assignments and unmapped/secret-bearing host
                # attempts retain their worktree and lease, without launching
                # anything. Operator can provision a fresh native job later.
                w3.update(export_workspace(w, {"cwd": w["expected_root"]},
                                           Path(state["runtime_config"]["managed_root"]).resolve(strict=True),
                                           artifacts))
                a["migration_state"] = "awaiting_job"
        else:
            a["migration_state"] = "historical"
            # A released workspace may already have been cleaned by the old
            # engine. Preserve its identity even when no physical tree exists;
            # if the tree survives, preserve its reviewed Git objects as well.
            if Path(w["expected_root"]).exists():
                w3.update(export_workspace(w, {"cwd": w["expected_root"]},
                                           Path(state["runtime_config"]["managed_root"]).resolve(strict=True),
                                           artifacts))
        workspaces.append(w3)
    state3 = {"schema_version": 3, "runtime_kind": "native-isolated-pool", "project_id": project,
              "sprint_id": sprint, "legacy_status": state["status"], "legacy_state_sha256": digest(state),
              "active_assignment_ids": active, "assignments": assignments, "workspaces": workspaces,
              "branch_leases": leases, "native_attempts": attempts,
              "integration_workspaces": [
                  _select(w, ("workspace_artifact_id", "integration_id", "base_commit", "head_commit",
                              "artifact_status", "mirror_storage_key"))
                  for w in state["integration_workspaces"]] }
    return state3, used


def _verified_legacy_mirror(state, *, required=True):
    repository=state["repository"]
    path=Path(repository["mirror_path"])
    if not path.exists() and not required:
        return None
    expected=(Path(state["runtime_config"]["managed_root"]).resolve(strict=True) /
              "repositories" / (repository["mirror_storage_key"] + ".git"))
    mirror=path.resolve(strict=True)
    _require(mirror == expected and _git(mirror,"rev-parse","--is-bare-repository")=="true",
             "legacy result mirror identity mismatch")
    return mirror


def _legacy_recovery_sources(state,control,mirror,artifacts):
    """Preserve only pinned, project-bound Git objects and non-executable plans."""
    from .managed_git_safety import git, git_tempdir
    metadata,commits=[],set()
    pending=[r for r in state.get("recovery_records",[]) if r.get("status")=="pending" and r.get("action")=="APPLY_REPAIR"]
    commits.update(r["parameters"]["request"]["repair_source_commit"] for r in pending)
    # Retain actual committed join objects for pending recovery adoption even
    # if its old host checkout or historical parent checkout was collected.
    repaired_vectors={(r["parameters"]["request"]["expected_revision"]+1,tuple(r["join_target"]["trigger_token_ids"]))
                      for r in pending if r.get("join_target")}
    commits.update(i["integration_commit"] for i in state.get("integrations",[])
                   if i.get("status")=="COMMITTED" and i.get("integration_commit")
                   and (i["target_graph_revision"],tuple(i["trigger_token_ids"])) in repaired_vectors)
    if state["status"]=="failed" and state.get("workflow") is None:
        known={a["attempt_id"]:a["status"] for a in state.get("import_attempts",[])}
        records=control.get("start_idempotency_records",[])
        by_id={r["attempt_id"]:r for r in records}
        for parent in records:
            aid=parent.get("attempt_id")
            if known.get(aid) not in ("failed","running") or any(r.get("recovery_of_attempt_id")==aid for r in records):
                continue
            if known[aid]=="failed" and parent.get("status")!="FAILED":
                continue
            if known[aid]=="running" and parent.get("status") not in ("VALIDATING","PREPARING","ACTIVATING"):
                continue
            source=parent.get("workspace_source_commit")
            # The legacy retry child may have committed its receipt but not
            # yet copied its frozen plans. Walk the validated lineage only.
            evidence=parent.get("evidence") or {}
            plans=evidence.get("plans")
            ancestor=parent
            visited={aid}
            while not plans and ancestor.get("recovery_of_attempt_id"):
                ancestor=by_id.get(ancestor["recovery_of_attempt_id"],{})
                prior=ancestor.get("attempt_id")
                if not prior or prior in visited or ancestor.get("workspace_source_commit")!=source or ancestor.get("pinned_identity")!=state["identity"]:
                    break
                visited.add(prior)
                plans=(ancestor.get("evidence") or {}).get("plans")
            if (not source or source!=state.get("workspace_source_commit") or parent.get("pinned_identity")!=state["identity"]
                    or not isinstance(plans,list) or not plans or not isinstance(parent.get("recovery_generation"),int)):
                continue
            pinned=[{"node_id":p["node_id"],"initial_head_commit":p["initial_head_commit"]} for p in plans]
            commits.update([source,state["identity"]["commit"],*(p["initial_head_commit"] for p in pinned)])
            metadata.append({"attempt_id":aid,"generation":parent["recovery_generation"],"source_commit":source,"plans":pinned})
    sources=[]
    if commits:
        _require(mirror is not None,"missing mirror for pending legacy recovery")
    for head in sorted(commits):
        with git_tempdir(prefix="v3-legacy-source-",scratch=artifacts.parent) as repo:
            git(repo,"init","--bare","--template=","--object-format="+("sha256" if len(head)==64 else "sha1"))
            git(repo,"fetch","--no-tags",str(mirror),head+":refs/heads/source")
            git(repo,"symbolic-ref","HEAD","refs/heads/source")
            bundle=artifacts/("source-"+digest(head)+".bundle")
            git(repo,"bundle","create",str(bundle),"HEAD")
            _require(0<bundle.stat().st_size<=MAX_BUNDLE,"legacy source bundle too large")
            with bundle.open("rb+") as f:
                os.fsync(f.fileno())
            sha=file_digest(bundle)
            bundle.replace(artifacts/(sha+".bundle"))
            sources.append({"artifact":sha,"head":head})
    return sources,metadata


def _legacy_result_artifacts(state, projected, artifacts):
    """Carry exact commits needed by unfinished legacy review/join tokens.

    A cleaned historical worktree is not an excuse to drop a live graph
    dependency. Fall back to the frozen repository mirror, never to a remote.
    """
    reviews = {r["result_key"] for r in state.get("review_assignments", []) if r["status"] == "active"}
    tokens = {t["result_key"] for t in (state.get("workflow") or {}).get("transition_tokens", [])
              if t["status"] == "available"}
    needed = reviews | tokens
    # Pending Coordinator decisions may require the result of a previously
    # settled review, even when neither active review nor available token
    # references it anymore. Retain its exact verified commit.
    pending_ids={r.get("assignment_id") for r in state.get("recovery_records",[])
                 if r.get("status")=="pending" and r.get("action") in ("CONTINUE_NODE","ROUTE_REWORK","BLOCK_EXTERNAL")}
    needed.update(r["result_key"] for r in state.get("result_receipts",[]) if r["assignment_id"] in pending_ids)
    result = []
    assignments = _records(projected["assignments"], "assignment_id")
    workspaces = _records(projected["workspaces"], "workspace_id")
    for receipt in state.get("result_receipts", []):
        if receipt["result_key"] not in needed:
            continue
        a = assignments[receipt["assignment_id"]]
        w = workspaces[a["workspace_id"]]
        head = receipt["result_commit"]
        if w["artifact"] and w["head"] == head:
            artifact = w["artifact"]
        else:
            from .managed_git_safety import git, git_tempdir
            mirror = _verified_legacy_mirror(state)
            with git_tempdir(prefix="v3-legacy-result-",scratch=artifacts.parent) as repo:
                git(repo, "init", "--bare", "--template=", "--object-format=" + ("sha256" if len(head)==64 else "sha1"))
                git(repo, "fetch", "--no-tags", str(mirror), head + ":refs/heads/result")
                git(repo, "symbolic-ref", "HEAD", "refs/heads/result")
                git(repo, "merge-base", "--is-ancestor", a["initial_head_commit"], head)
                bundle = artifacts / ("receipt-" + digest(receipt["result_key"]) + ".bundle")
                git(repo, "bundle", "create", str(bundle), "HEAD")
                _require(0 < bundle.stat().st_size <= MAX_BUNDLE, "legacy result bundle too large")
                with bundle.open("rb+") as f:
                    os.fsync(f.fileno())
                artifact = file_digest(bundle)
                dest = artifacts / (artifact + ".bundle")
                if dest.exists():
                    _require(file_digest(dest)==artifact,"legacy result bundle collision")
                    bundle.unlink()
                else:
                    bundle.rename(dest)
        result.append({"result_key":receipt["result_key"],"assignment_id":a["assignment_id"],
                       "head":head,"artifact":artifact})
    _require({r["result_key"] for r in result} == needed,"legacy review or join result receipt missing")
    return result


def _source_projection(connection, state):
    """Check SQL ownership against the exact validated source runtime, including leases."""
    for p in state["processes"]:
        row = connection.execute("SELECT * FROM managed_process_owners WHERE process_id=?", (p["process_id"],)).fetchone()
        _require(row and row["state"] == p["state"] and row["assignment_id"] == p["assignment_id"] and
                 row["port_lease_id"] == p["port_lease_id"] and row["pid"] == p.get("pid") and
                 json.loads(row["process_json"]) == p, "legacy process index mismatch")
    for p in state["port_leases"]:
        row = connection.execute("SELECT * FROM managed_port_leases WHERE lease_id=?", (p["lease_id"],)).fetchone()
        _require(row and row["status"] == p["status"] and row["port"] == p["port"] and
                 row["assignment_id"] == p["assignment_id"] and row["process_id"] == p["process_id"] and
                 json.loads(row["lease_json"]) == p, "legacy port index mismatch")
    for lease in state["branch_leases"]:
        if lease["mode"] != "write":
            continue
        row = connection.execute("SELECT * FROM branch_leases WHERE lease_id=?", (lease["lease_id"],)).fetchone()
        _require(row and all(row[k] == lease[k] for k in lease), "legacy branch lease index mismatch")


def _freeze(connection, package_digest):
    # Database triggers fence even a previous binary which does not know v3.
    # All source services (including Git writers) must already be stopped.
    connection.execute("CREATE TABLE IF NOT EXISTS managed_v3_cutover (digest TEXT PRIMARY KEY)")
    previous = connection.execute("SELECT digest FROM managed_v3_cutover").fetchone()
    _require(not previous or previous[0] == package_digest, "source was already fenced for another package")
    if not previous:
        connection.execute("INSERT INTO managed_v3_cutover VALUES(?)", (package_digest,))
    for table in ("managed_projects", "managed_sprints", "managed_process_owners", "managed_port_leases",
                  "managed_queue_items", "branch_leases", "managed_checkpoint_ledgers", "managed_checkpoint_refs"):
        if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
            for op in ("INSERT", "UPDATE", "DELETE"):
                connection.execute(f"CREATE TRIGGER IF NOT EXISTS v3_fence_{table}_{op} BEFORE {op} ON {table} "
                                   "BEGIN SELECT RAISE(ABORT,'managed runtime retired by v3 cutover'); END")


def export_legacy(database, output, policy, *, writers_stopped=False, git_history_reviewed=False, scan_report=None):
    return _export_package(database,output,policy,writers_stopped=writers_stopped,
                           git_history_reviewed=git_history_reviewed,scan_report=scan_report)


def export_prepared_intake(database, output, *, scan_report):
    """Fresh, private preparation only; not a bypass of the legacy cutover gate."""
    return _export_package(database,output,{},writers_stopped=True,fresh_prepared=True,scan_report=scan_report)


def _export_package(database, output, policy, *, writers_stopped=False, git_history_reviewed=False, scan_report=None, fresh_prepared=False):
    """Export every sprint in a consistent snapshot, then durably retire legacy writes."""
    _require(writers_stopped is True, "stop all legacy service, agents and Git writers first")
    _require(git_history_reviewed is True or fresh_prepared is True, "review committed Git history for embedded credentials before export")
    from .managed_import import ManagedImportStore
    from .managed_cutover_preflight import verify_quiescent
    from .managed_git_safety import scan_bundle, scan_history, write_report, HistoryBlocked
    database, output = Path(database).absolute(), Path(output).absolute()
    _require(database.is_file() and not output.exists(), "source DB missing or output already exists")
    store = ManagedImportStore(database)
    store._ensure_initialized()
    staging = Path(tempfile.mkdtemp(prefix=".managed-v3-", dir=output.parent))
    fenced = False
    try:
        artifacts = staging / "artifacts"
        artifacts.mkdir(mode=0o700)
        items, used, expected_leases, mirrors = [], set(), set(), {}
        with closing(store._connect()) as con:
            con.execute("BEGIN IMMEDIATE")
            if fresh_prepared:
                rows=con.execute("SELECT state_json FROM managed_sprints").fetchall()
                _require(len(rows)==1,"online intake must prepare exactly one sprint")
                prepared=json.loads(rows[0][0])
                _require(prepared["status"]=="active" and not any(prepared.get(k) for k in
                         ("processes","port_leases","result_receipts","review_assignments","reviews","integrations","coordinator_contexts","recovery_records")),
                         "online intake cannot publish legacy runtime history or host processes")
            _require(not con.execute("SELECT 1 FROM managed_process_owners WHERE state NOT IN ('STOPPED','FAILED')").fetchone()
                     and not con.execute("SELECT 1 FROM managed_port_leases WHERE status!='released'").fetchone(),
                     "source has a live process or host port lease")
            verify_quiescent(database, (json.loads(row[0]) for row in con.execute("SELECT state_json FROM managed_sprints")))
            for row in con.execute("SELECT * FROM managed_sprints ORDER BY project_id,sprint_id"):
                project, sprint = row["project_id"], row["sprint_id"]
                control, _ = store._load_control(con, project)
                store._validate_control_snapshot(con, project, control)
                state = json.loads(row["state_json"])
                _require(not store._runtime_row_issues(control, row, state, require_indexed=False),
                         "legacy runtime schema or invariant invalid")
                _source_projection(con, state)
                mirror=_verified_legacy_mirror(state,required=state["status"]=="active")
                if mirror:
                    mirrors[state["repository"]["mirror_storage_key"]]=mirror
                expected_leases.update(l["lease_id"] for l in state["branch_leases"]
                                       if l["mode"] == "write" and l["status"] == "active")
                v3, mapped = _project_state(state, policy, artifacts)
                v3["result_artifacts"] = _legacy_result_artifacts(state, v3, artifacts)
                sources,recovery=_legacy_recovery_sources(state,control,mirror,artifacts)
                if sources:
                    v3["source_artifacts"]=sources
                if recovery:
                    v3["import_recovery"]=recovery
                used |= mapped
                key = digest([project, sprint])
                # Exact historical checkpoint content remains in private audit
                # storage, never in the artifact directory or executor protocol.
                audit_file = staging / (key + ".checkpoints.jsonl")
                count = 0
                with audit_file.open("x", encoding="utf-8", newline="\n") as f:
                    anchor = validate_managed_anchor(con, project, sprint, state)
                    records = iter_managed(con, project, sprint) if anchor is not None else (
                        state.get("execution_audit", {}).get("checkpoints", []))
                    for count, record in enumerate(records, 1):
                        validate_record(record, count)
                        f.write(canonical(record) + "\n")
                    f.flush()
                    os.fsync(f.fileno())
                # Full historical domain snapshot is private, immutable and
                # not executable. Inline ledger is externalized exactly once.
                archive = dict(state)
                archive["execution_audit"] = {**state.get("execution_audit", {}), "checkpoints": []}
                archive_path = staging / (key + ".legacy.json")
                write_json(archive_path, archive)
                v3.update(archive_sha256=file_digest(archive_path), checkpoint_count=count,
                          checkpoints_sha256=file_digest(audit_file))
                validate_state(v3)
                write_json(staging / (key + ".v3.json"), v3)
                items.append({"key": key, "sha256": digest(v3)})
            _require(used == set(policy), "unused or duplicate native job mappings")
            branch_table = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='branch_leases'").fetchone()
            indexed = {r[0] for r in con.execute("SELECT lease_id FROM branch_leases WHERE status='active'")} if branch_table else set()
            _require(expected_leases == indexed, "orphan or missing active source branch lease")
            scans = []
            for bundle in sorted(artifacts.glob("*.bundle")):
                report = scan_bundle(bundle,scratch=staging)
                scans.append({"artifact": bundle.stem, **report})
            mirror_scans=[{"mirror":key,**scan_history(mirror,"--all")} for key,mirror in sorted(mirrors.items())]
            report = {"clean": all(s["clean"] for s in scans+mirror_scans), "bundles": scans,
                      "mirrors": mirror_scans}
            write_report(scan_report, report)
            if not report["clean"]:
                raise HistoryBlocked(report)
            # Recheck immediately before retiring writes. All service managers
            # must remain disabled during cutover; SQLite fences DB writers.
            verify_quiescent(database, (json.loads(row[0]) for row in con.execute("SELECT state_json FROM managed_sprints")))
            manifest = {"format": "managed-v3-cutover", "sprints": items}
            package_digest = digest(manifest)
            write_json(staging / "manifest.json", manifest)
            _freeze(con, package_digest)
            con.commit()
            fenced = True
        # No import can begin before the durable source fence commits.
        write_json(staging / "READY.json", {"manifest_sha256": package_digest})
        staging.rename(output)
        if os.name == "posix":
            fd = os.open(output.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        return {"sprints": len(items), "manifest_sha256": package_digest}
    finally:
        if staging.exists() and not fenced:
            shutil.rmtree(staging)


class RuntimeStore:
    def __init__(self, root, artifacts, *, cluster=None, initialize_cluster=False):
        self.root, self.artifacts = Path(root), Path(artifacts)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.artifacts.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.scratch=self.root / ".scratch"
        self.scratch.mkdir(mode=0o700,exist_ok=True)
        _require(not self.scratch.is_symlink() and self.scratch.is_dir(),"invalid private Git scratch directory")
        self.path = self.root / DB_NAME
        from .managed_v3_cluster_db import Authority
        self.cluster = cluster if cluster is not None else Authority.configured()
        self.cluster_pins={}
        if self.cluster:
            _require(not self.path.exists(), "local v3 database present; offline cluster migration required")
            marker = self.artifacts / ".cluster-authority"
            if initialize_cluster:
                _require(not marker.exists() and not marker.is_symlink(), "artifact authority already configured")
                # Provision before opening the schema. An interrupted install
                # requires operator inspection; no automatic adoption/reset.
                with marker.open("x", encoding="ascii") as f:
                    f.write(self.cluster.identity+"\n")
                    f.flush()
                    os.fsync(f.fileno())
                with self.cluster.install() as c:
                    self._initialize(c)
                    from .managed_v3_cluster import init_tables
                    init_tables(c)
            else:
                _require(marker.is_file() and not marker.is_symlink() and
                         marker.read_text(encoding="ascii").strip()==self.cluster.identity,
                         "MANAGED_CLUSTER_ARTIFACT_AUTHORITY_MISMATCH")
                # Verify authority and schema; never recreate missing data.
                with self.connect() as c:
                    c.execute("SELECT generation FROM v3_cluster_runs LIMIT 0")
            from .managed_git_safety import SecretPolicy
            self.pin("secret-scan",SecretPolicy.configured().digest)
            return
        _require(not (self.artifacts/".cluster-authority").exists(), "cluster artifacts cannot be used by a local authority")
        with self.connect() as c:
            self._initialize(c)

    @staticmethod
    def _initialize(c):
        c.executescript("""
            CREATE TABLE IF NOT EXISTS packages (digest TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS sprints (
                project TEXT NOT NULL, sprint TEXT NOT NULL, state_json TEXT NOT NULL,
                archive_json TEXT NOT NULL, package_digest TEXT NOT NULL REFERENCES packages(digest),
                PRIMARY KEY(project,sprint));
            CREATE UNIQUE INDEX IF NOT EXISTS v3_one_active_sprint ON sprints(project)
                WHERE json_extract(state_json,'$.legacy_status')='active';
            CREATE TABLE IF NOT EXISTS branch_leases (
                lease_id TEXT PRIMARY KEY, mirror_key TEXT NOT NULL, branch_key TEXT NOT NULL,
                project TEXT NOT NULL, sprint TEXT NOT NULL, assignment TEXT NOT NULL, status TEXT NOT NULL,
                FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint));
            CREATE UNIQUE INDEX IF NOT EXISTS branch_active_writer ON branch_leases(mirror_key,branch_key)
                WHERE status='active';
            CREATE TABLE IF NOT EXISTS checkpoints (
                project TEXT NOT NULL, sprint TEXT NOT NULL, sequence INTEGER NOT NULL, record_json TEXT NOT NULL,
                PRIMARY KEY(project,sprint,sequence), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint));
            CREATE TABLE IF NOT EXISTS attempts (
                generation TEXT PRIMARY KEY, project TEXT NOT NULL, sprint TEXT NOT NULL, assignment TEXT NOT NULL,
                spec_json TEXT NOT NULL, phase TEXT NOT NULL, snapshot_json TEXT, next_at REAL NOT NULL DEFAULT 0,
                UNIQUE(project,sprint,assignment), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint));
            CREATE TABLE IF NOT EXISTS native_checkpoints (
                generation TEXT NOT NULL REFERENCES attempts(generation), sequence INTEGER NOT NULL,
                record_json TEXT NOT NULL, PRIMARY KEY(generation,sequence));
            CREATE INDEX IF NOT EXISTS attempts_due ON attempts(next_at,generation)
                WHERE phase NOT IN ('completed','failed','stopped');
        """)
        from .managed_v3_publication import init_tables as init_publication
        from .managed_v3_workflow import init_tables as init_workflow
        init_publication(c)
        init_workflow(c)
        from .managed_v3_agent import init_tables as init_agent
        init_agent(c)
        from .managed_v3_intake import init_tables as init_intake
        init_intake(c)

    def pin(self,name,value):
        if self.cluster:
            self.cluster.pin(name,value)
            self.cluster_pins[name]=value

    @contextmanager
    def connect(self):
        if self.cluster:
            with self.cluster.connect() as c:
                from .managed_git_safety import SecretPolicy
                for name,value in self.cluster_pins.items():
                    row=c.execute("SELECT digest FROM v3_cluster_policy WHERE name=?",(name,)).fetchone()
                    _require(row and row[0]==value and (name!="secret-scan" or SecretPolicy.configured().digest==value),
                             "MANAGED_CLUSTER_POLICY_MISMATCH")
                yield c
            return
        with closing(sqlite3.connect(self.path, timeout=30)) as c:
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA foreign_keys=ON")
            c.execute("PRAGMA synchronous=FULL")
            c.execute("PRAGMA journal_mode=WAL")
            try:
                yield c
                c.commit()
            except BaseException:
                c.rollback()
                raise

    def lock(self, purpose):
        if self.cluster:
            return self.cluster.lock(purpose)
        from .git_provider import ManagedFileLock
        return ManagedFileLock(self.root/("."+purpose+".lock"),timeout=30)

    def _install_artifact(self, source, sha):
        with self.lock("artifacts"):
            return self._install_artifact_locked(source,sha)

    def _install_artifact_locked(self, source, sha):
        _require(len(sha) == 64 and all(x in "0123456789abcdef" for x in sha), "invalid bundle digest")
        _require(not source.is_symlink() and source.is_dir(), "unsafe artifact package directory")
        src = _safe_file(source, sha + ".bundle")
        _require(0 < src.stat().st_size <= MAX_BUNDLE and file_digest(src) == sha, "package bundle corrupt")
        dest = self.artifacts / (sha + ".bundle")
        if dest.exists():
            _require(not dest.is_symlink() and file_digest(dest) == sha, "installed bundle corrupt")
            return
        from .managed_v3_storage import artifact_budget
        artifact_budget(self,src.stat().st_size)
        fd, name = tempfile.mkstemp(prefix=".bundle-", dir=self.artifacts)
        try:
            with os.fdopen(fd, "wb") as out, src.open("rb") as inp:
                shutil.copyfileobj(inp, out, 1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            temp = Path(name)
            _require(file_digest(temp) == sha, "bundle changed during import")
            # Parent is root:control 0770 (the executor verifies it). The
            # worker UID cannot traverse it; PID1 opens one specific file.
            temp.chmod(0o644)
            os.replace(temp, dest)
            if os.name == "posix":
                dirfd = os.open(self.artifacts, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(dirfd)
                finally:
                    os.close(dirfd)
        finally:
            Path(name).unlink(missing_ok=True)

    def import_package(self, source, *, connection=None):
        source = Path(source).absolute()
        manifest = read_json(_safe_file(source, "manifest.json"))
        sha = digest(manifest)
        _require(manifest.get("format") == "managed-v3-cutover" and
                 read_json(_safe_file(source, "READY.json")) == {"manifest_sha256": sha},
                 "package is incomplete or not fenced")
        with (self.connect() if connection is None else nullcontext(connection)) as c:
            c.execute("BEGIN IMMEDIATE")
            if c.execute("SELECT 1 FROM packages WHERE digest=?", (sha,)).fetchone():
                return {"imported": 0, "replay": True}
            c.execute("INSERT INTO packages VALUES(?)", (sha,))
            scanned = set()
            for item in manifest["sprints"]:
                key = item["key"]
                _require(len(key) == 64 and all(x in "0123456789abcdef" for x in key), "invalid sprint key")
                state = validate_state(read_json(_safe_file(source, key + ".v3.json")))
                project, sprint = state["project_id"], state["sprint_id"]
                _require(digest([project, sprint]) == key and digest(state) == item["sha256"], "sprint digest mismatch")
                archive = _safe_file(source, key + ".legacy.json")
                checkpoints = _safe_file(source, key + ".checkpoints.jsonl")
                _require(file_digest(archive) == state["archive_sha256"] and
                         file_digest(checkpoints) == state["checkpoints_sha256"], "historical archive corrupt")
                archived = read_json(archive)
                _require(archived.get("schema_version") == 2 and archived.get("sprint_id") == sprint and
                         archived.get("identity", {}).get("project_id") == project and
                         archived.get("status") == state["legacy_status"], "legacy archive identity mismatch")
                _require({a["assignment_id"] for a in archived["assignments"]} ==
                         {a["assignment_id"] for a in state["assignments"]} and
                         {w["workspace_id"] for w in archived["workspaces"]} ==
                         {w["workspace_id"] for w in state["workspaces"]} and
                         {l["lease_id"] for l in archived["branch_leases"]} ==
                         {l["lease_id"] for l in state["branch_leases"]}, "legacy archive lineage mismatch")
                c.execute("INSERT INTO sprints VALUES(?,?,?,?,?)", (project, sprint, canonical(state), canonical(archived), sha))
                if state["legacy_status"] == "active" or (state["legacy_status"]=="failed" and (
                    any(a.get("status")=="running" for a in archived.get("import_attempts",[]))
                    or any(r.get("status")=="pending" and r.get("action")=="RETRY_IMPORT" for r in archived.get("recovery_records",[])))):
                    c.execute("INSERT INTO v3_workflow_due(project,sprint) VALUES(?,?)",(project,sprint))
                for w in state["workspaces"]:
                    if w["artifact"]:
                        if (w["artifact"],w["head"]) not in scanned:
                            from .managed_git_safety import scan_bundle, HistoryBlocked
                            bundle = _safe_file(source / "artifacts", w["artifact"] + ".bundle")
                            _require(file_digest(bundle) == w["artifact"], "package bundle corrupt")
                            report = scan_bundle(bundle, expected_head=w["head"],scratch=self.scratch)
                            if not report["clean"]:
                                raise HistoryBlocked(report)
                            scanned.add((w["artifact"],w["head"]))
                        self._install_artifact(source / "artifacts", w["artifact"])
                for recovery_source in state.get("source_artifacts",[]):
                    from .managed_git_safety import scan_bundle, HistoryBlocked
                    sha,head=recovery_source["artifact"],recovery_source["head"]
                    bundle=_safe_file(source/"artifacts",sha+".bundle")
                    _require(file_digest(bundle)==sha,"legacy recovery source corrupt")
                    report=scan_bundle(bundle,expected_head=head,scratch=self.scratch)
                    if not report["clean"]:
                        raise HistoryBlocked(report)
                    self._install_artifact(source/"artifacts",sha)
                for result in state.get("result_artifacts",[]):
                    from .managed_git_safety import scan_bundle, HistoryBlocked
                    receipt = next((r for r in archived["result_receipts"] if r["result_key"]==result["result_key"]),None)
                    _require(receipt and receipt["result_commit"]==result["head"] and
                             receipt["assignment_id"]==result["assignment_id"],"legacy result lineage mismatch")
                    bundle = _safe_file(source / "artifacts",result["artifact"]+".bundle")
                    _require(file_digest(bundle)==result["artifact"],"legacy result artifact corrupt")
                    report=scan_bundle(bundle,expected_head=result["head"],scratch=self.scratch)
                    if not report["clean"]:
                        raise HistoryBlocked(report)
                    self._install_artifact(source / "artifacts",result["artifact"])
                    c.execute("INSERT INTO v3_results VALUES(?,?,?,?,?,NULL)",
                              (project,sprint,result["assignment_id"],result["artifact"],result["head"]))
                for lease in state["branch_leases"]:
                    c.execute("INSERT INTO branch_leases VALUES(?,?,?,?,?,?,?)",
                              (lease["lease_id"], lease["mirror_storage_key"], lease["branch"].casefold(),
                               project, sprint, lease["assignment_id"], lease["status"] if lease["mode"] == "write" else "read"))
                count = 0
                with checkpoints.open(encoding="utf-8") as f:
                    for count, line in enumerate(f, 1):
                        record = json.loads(line)
                        validate_record(record, count)
                        _require(record["snapshot"].get("project_id") == project and
                                 record["snapshot"].get("sprint_id") == sprint, "checkpoint belongs to another sprint")
                        c.execute("INSERT INTO checkpoints VALUES(?,?,?,?)", (project, sprint, count, canonical(record)))
                _require(count == state["checkpoint_count"], "checkpoint count mismatch")
                for spec in state["native_attempts"]:
                    c.execute("""INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase)
                                 VALUES(?,?,?,?,?,'ready')""",
                              (spec["generation"], project, sprint, spec["assignment"], canonical(spec)))
            return {"imported": len(manifest["sprints"]), "replay": False}

    def enqueue(self, project, sprint, assignment, policy, *, connection=None):
        """Approve a fresh isolated job for an imported waiting assignment."""
        fields = {"job", "cpu_percent", "memory_bytes", "process_count", "wall_time_seconds",
                  "max_attempts", "port", "health_path", "startup_seconds", "backoff_seconds"}
        _require(set(policy) == fields, "explicit native job policy required")
        with (self.connect() if connection is None else nullcontext(connection)) as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT state_json,archive_json FROM sprints WHERE project=? AND sprint=?",
                            (project, sprint)).fetchone()
            _require(row is not None, "unknown migrated sprint")
            state = validate_state(json.loads(row[0]))
            a = _records(state["assignments"], "assignment_id").get(assignment)
            _require(a is not None and a["migration_state"] == "awaiting_job" and a["status"] in ("active", "prepared"), "assignment is not awaiting a job")
            # A locally allocated port is a fresh capability, not an old
            # lease. Require a different numeric port as well for cutover.
            historic = json.loads(row[1])
            from .managed_v3_workflow import load as load_workflow, unresolved_for_assignment
            _,_,domain=load_workflow(c,project,sprint)
            _require(not unresolved_for_assignment(historic,domain,assignment),"legacy recovery must settle before native launch")
            _require(policy["port"] not in {p["port"] for p in historic["port_leases"]},
                     "native port must differ from legacy host ports")
            workspace = _records(state["workspaces"], "workspace_id")[a["workspace_id"]]
            generation = "v3-" + digest([project, sprint, assignment, state["legacy_state_sha256"]])[:48]
            spec = ManagedAttempt(generation=generation, project=project, sprint=sprint,
                                  assignment=assignment, process="native-" + digest(generation)[:40],
                                  artifact=workspace["artifact"], git_head=workspace["head"],
                                  git_branch=workspace["native_branch"], git_cwd=workspace["cwd"], **policy)
            spec.wire()
            state["native_attempts"].append(asdict(spec))
            a["migration_state"] = "native"
            validate_state(state)
            c.execute("UPDATE sprints SET state_json=? WHERE project=? AND sprint=?", (canonical(state), project, sprint))
            c.execute("""INSERT INTO attempts(generation,project,sprint,assignment,spec_json,phase)
                         VALUES(?,?,?,?,?,'ready')""", (generation, project, sprint, assignment, canonical(asdict(spec))))
            return {"generation": generation}

    def dispatch_once(self, adapter=None, *, limit=16):
        """Bounded reconciler. C++ generation CAS makes uncertain replies replay-safe."""
        if adapter is None and self.cluster:
            from .managed_v3_cluster import ClusterAdapter
            adapter=ClusterAdapter(self.cluster)
        with self.lock("dispatch"):
            return self._dispatch_locked(adapter or NativeManagedProcessAdapter(), limit=limit)

    def _dispatch_locked(self, adapter, *, limit):
        _require(type(limit) is int and 1 <= limit <= 128, "invalid dispatch batch")
        with self.connect() as c:
            rows = c.execute("""SELECT generation,spec_json,phase FROM attempts
                WHERE phase NOT IN ('completed','failed','stopped') AND next_at<=?
                ORDER BY next_at,generation LIMIT ?""", (time.time(), limit)).fetchall()
        for row in rows:
            gen, raw, phase = row
            snapshot = None
            next_at = time.time() + 3
            try:
                spec = ManagedAttempt(**json.loads(raw))
                # Scope-controlled instructions must be acknowledged before
                # a fixed native generation is prepared or launched. Never
                # mark a blocked ready intent as uncertain or consume it.
                if phase in ("ready","prepared"):
                    from .managed_v3_storage import admission_allowed
                    if not self.cluster and not admission_allowed():
                        with self.connect() as c:
                            c.execute("UPDATE attempts SET next_at=? WHERE generation=?",(next_at,gen))
                        continue
                    from .managed_v3_workflow import load,scope_binding
                    from .legacy_scope_control import acknowledgement_for_binding
                    with self.connect() as c:
                        _,_,domain=load(c,spec.project,spec.sprint)
                        binding=scope_binding(domain,spec.assignment)
                        if binding is not None and acknowledgement_for_binding(domain["scope_control"],binding) is None:
                            c.execute("UPDATE attempts SET next_at=? WHERE generation=?",(next_at,gen))
                            continue
                # A durable known generation is never silently recreated if
                # native state disappeared. Only a never-dispatched intent may prepare.
                if phase == "ready":
                    snapshot = adapter.prepare(spec)
                else:
                    snapshot = adapter.reconcile(gen)
                _require(snapshot["generation"] == gen and snapshot["project"] == spec.project and
                         snapshot["sprint"] == spec.sprint and snapshot["assignment"] == spec.assignment and
                         snapshot["process"] == spec.process and snapshot.get("artifact") == spec.artifact and
                         snapshot.get("git_head") == spec.git_head and snapshot.get("git_branch") == spec.git_branch and
                         snapshot.get("git_cwd") == spec.git_cwd, "native snapshot identity mismatch")
                phase = snapshot["phase"]
                # Persist prepared before dispatch, preventing replay of an
                # unknown generation after a controller or native volume loss.
                if phase == "prepared":
                    with self.connect() as c:
                        c.execute("UPDATE attempts SET phase='prepared' WHERE generation=? AND phase='ready'", (gen,))
                    from .managed_v3_storage import admission_allowed
                    if not self.cluster and not admission_allowed():
                        continue
                    snapshot = adapter.launch_prepared(gen)
                    _require(snapshot["generation"] == gen and snapshot["project"] == spec.project and
                         snapshot["sprint"] == spec.sprint and snapshot["assignment"] == spec.assignment and
                         snapshot["process"] == spec.process and snapshot.get("artifact") == spec.artifact and
                         snapshot.get("git_head") == spec.git_head and snapshot.get("git_branch") == spec.git_branch and
                         snapshot.get("git_cwd") == spec.git_cwd and snapshot["phase"] in
                         {"prepared", "dispatching", "pending", "running", "healthy", "stopping", "uncertain", *TERMINAL},
                         "native snapshot identity or phase mismatch")
                phase = snapshot["phase"]
            except (ValueError, KeyError, TypeError):
                snapshot = None
                phase = "uncertain"
            except SupervisorRejected as exc:
                if str(exc) not in ("no_capacity", "no_compatible_executor", "assignment_busy"):
                    phase = "uncertain"
            except SupervisorUnavailable:
                pass
            with self.connect() as c:
                # Never overwrite a terminal snapshot with stale nonterminal
                # observations if two reconcilers happen to overlap.
                if self.cluster:
                    # A controller that lost its session lock may have fetched
                    # an obsolete epoch. Read the current placement under the
                    # same transaction that commits workflow observations.
                    from .managed_v3_cluster import run as cluster_run, snapshot as cluster_snapshot
                    c.raw.execute("SELECT pg_advisory_xact_lock(%s)",(self.cluster.key("placement"),))
                    exists=c.execute("SELECT generation FROM v3_cluster_runs WHERE generation=?",(gen,)).fetchone()
                    if exists:
                        snapshot=cluster_snapshot(c,cluster_run(c,gen))
                        phase=snapshot["phase"]
                if snapshot:
                    for record in snapshot.get("checkpoints", []):
                        seq = record["seq"]
                        _require(type(seq) is int and 0 < seq <= snapshot["checkpoint_sequence"],
                                 "invalid native checkpoint sequence")
                        body = canonical(record)
                        c.execute("INSERT OR IGNORE INTO native_checkpoints VALUES(?,?,?)", (gen, seq, body))
                        existing = c.execute("SELECT record_json FROM native_checkpoints WHERE generation=? AND sequence=?",
                                             (gen, seq)).fetchone()
                        _require(existing[0] == body, "native checkpoint history changed")
                c.execute("""UPDATE attempts SET phase=?,snapshot_json=COALESCE(?,snapshot_json),next_at=?
                             WHERE generation=? AND phase NOT IN ('completed','failed','stopped')""",
                          (phase, canonical(snapshot) if snapshot else None, next_at, gen))
        return len(rows)

    def state(self, project, sprint):
        with self.connect() as c:
            row = c.execute("SELECT state_json FROM sprints WHERE project=? AND sprint=?", (project, sprint)).fetchone()
            if row is None:
                return None
            state = json.loads(row[0])
            # Live snapshots are from C++ only (namespace_pid is explicitly
            # native and never interpreted as a host PID).
            return {"state": state, "execution": [
                {"generation": r[0], "phase": r[1], "snapshot": json.loads(r[2]) if r[2] else None}
                for r in c.execute("SELECT generation,phase,snapshot_json FROM attempts WHERE project=? AND sprint=? ORDER BY generation",
                                   (project, sprint))]}

    def checkpoints(self, project, sprint, *, after=0, limit=100):
        """Operator-only paged historical audit access; not an executor API."""
        _require(type(after) is int and after >= 0 and type(limit) is int and 1 <= limit <= 1000,
                 "invalid checkpoint pagination")
        with self.connect() as c:
            return [{"sequence": row[0], "record": json.loads(row[1])} for row in c.execute(
                """SELECT sequence,record_json FROM checkpoints WHERE project=? AND sprint=? AND sequence>?
                   ORDER BY sequence LIMIT ?""", (project, sprint, after, limit))]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    stages = parser.add_subparsers(dest="command", required=True)
    export = stages.add_parser("export")
    export.add_argument("--database", type=Path, required=True)
    export.add_argument("--output", type=Path, required=True)
    export.add_argument("--job-map", type=Path, required=True)
    export.add_argument("--writers-stopped", action="store_true", required=True)
    export.add_argument("--git-history-reviewed", action="store_true", required=True)
    export.add_argument("--scan-report", type=Path, required=True)
    preflight = stages.add_parser("preflight")
    preflight.add_argument("--database", type=Path, required=True)
    preflight.add_argument("--stop-service", action="append", default=[])
    for name in ("cluster-init", "cluster-reconfigure", "cluster-import-snapshot", "cluster-export-snapshot", "import", "dispatch", "status", "enqueue", "checkpoints", "workflow-status", "submit-result", "submit-review", "publish", "retry-publication", "resolve-integration", "retry-integration", "stage-agent-result", "stage-source", "stage-import-plan"):
        cmd = stages.add_parser(name)
        cmd.add_argument("--root", type=Path, default=Path("/managed-v3"))
        cmd.add_argument("--artifacts", type=Path, default=Path("/managed-artifacts"))
        if name == "cluster-init":
            pass
        elif name=="cluster-reconfigure":
            cmd.add_argument("--policy",choices=("workflow","agent-auth","secret-scan","publication","native-jobs","intake"),required=True)
            cmd.add_argument("--expect",required=True)
            cmd.add_argument("--replace",required=True)
            cmd.add_argument("--writers-stopped",action="store_true",required=True)
        elif name in ("cluster-import-snapshot","cluster-export-snapshot"):
            cmd.add_argument("--snapshot",type=Path,required=True)
            cmd.add_argument("--writers-stopped",action="store_true",required=True)
        elif name == "import":
            cmd.add_argument("--source", type=Path, required=True)
        elif name == "retry-publication":
            cmd.add_argument("publication_id")
        elif name in ("dispatch", "publish"):
            cmd.add_argument("--loop", action="store_true")
            cmd.add_argument("--config", type=Path)
            if name == "dispatch":
                cmd.add_argument("--results", type=Path, default=Path("/managed-results"))
        else:
            cmd.add_argument("project")
            cmd.add_argument("sprint")
            if name == "enqueue":
                cmd.add_argument("assignment")
                cmd.add_argument("--policy", type=Path, required=True)
            elif name=="stage-import-plan":
                cmd.add_argument("attempt")
                cmd.add_argument("--heads",type=Path,required=True)
            elif name in ("stage-agent-result","stage-source"):
                if name=="stage-agent-result":
                    cmd.add_argument("assignment")
                cmd.add_argument("--bundle", type=Path, required=True)
            elif name == "submit-result":
                cmd.add_argument("assignment")
                cmd.add_argument("outcome")
                cmd.add_argument("--bundle", type=Path)
                cmd.add_argument("--results", type=Path, default=Path("/managed-results"))
            elif name in ("resolve-integration","retry-integration"):
                cmd.add_argument("target")
                if name == "resolve-integration":
                    cmd.add_argument("--bundle",type=Path,required=True)
                    cmd.add_argument("--config",type=Path)
            elif name == "submit-review":
                cmd.add_argument("review")
                cmd.add_argument("reviewer")
                cmd.add_argument("decision", choices=("APPROVE","REJECT"))
                cmd.add_argument("--feedback-file", type=Path)
                cmd.add_argument("--config", type=Path)
            elif name == "checkpoints":
                cmd.add_argument("--after", type=int, default=0)
                cmd.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    if args.command == "preflight":
        from .managed_cutover_preflight import preflight, stop_services
        stop_services(args.stop_service)
        print(json.dumps(preflight(args.database)))
        return
    if args.command == "export":
        print(json.dumps(export_legacy(args.database, args.output, read_json(args.job_map),
                                       writers_stopped=args.writers_stopped, git_history_reviewed=args.git_history_reviewed, scan_report=args.scan_report)))
        return
    if args.command=="cluster-init":
        from .managed_v3_cluster_db import Authority
        authority=Authority.configured()
        _require(authority is not None,"explicit PostgreSQL cluster configuration required")
        RuntimeStore(args.root,args.artifacts,cluster=authority,initialize_cluster=True)
        print(json.dumps({"authority":authority.identity,"initialized":True}))
        return
    if args.command=="cluster-reconfigure":
        from .managed_v3_cluster_db import Authority
        authority=Authority.configured()
        _require(authority is not None,"explicit cluster configuration required")
        authority.reconfigure(args.policy,args.expect,args.replace)
        print(json.dumps({"policy":args.policy,"reconfigured":True}))
        return
    store = RuntimeStore(args.root, args.artifacts)
    from . import managed_v3_workflow as workflow
    from .managed_v3_publication import publish_once, retry_publication
    if args.command in ("cluster-import-snapshot","cluster-export-snapshot"):
        from .managed_v3_cluster_transfer import import_snapshot, export_snapshot
        operation=import_snapshot if args.command=="cluster-import-snapshot" else export_snapshot
        result=operation(store,args.snapshot,writers_stopped=args.writers_stopped)
    elif args.command == "import":
        result = store.import_package(args.source)
    elif args.command == "status":
        result = store.state(args.project, args.sprint)
    elif args.command == "enqueue":
        result = store.enqueue(args.project, args.sprint, args.assignment, read_json(args.policy))
    elif args.command == "checkpoints":
        result = store.checkpoints(args.project, args.sprint, after=args.after, limit=args.limit)
    elif args.command == "retry-publication":
        retry_publication(store,args.publication_id)
        result = {"retry":True}
    elif args.command == "workflow-status":
        result = workflow.status(store,args.project,args.sprint)
    elif args.command == "stage-import-plan":
        from .managed_v3_import_recovery import stage_plan
        result=stage_plan(store,args.project,args.sprint,args.attempt,json.loads(args.heads.read_text(encoding="utf-8")))
    elif args.command == "stage-source":
        from .managed_v3_scope import stage_source
        result=stage_source(store,args.project,args.sprint,args.bundle)
    elif args.command == "stage-agent-result":
        from .managed_v3_agent import stage_agent_result
        result=stage_agent_result(store,args.project,args.sprint,args.assignment,args.bundle)
    elif args.command == "submit-result":
        result = workflow.submit_result(store,args.project,args.sprint,args.assignment,args.outcome,bundle=args.bundle,result_root=args.results)
    elif args.command == "resolve-integration":
        config = read_json(args.config) if args.config else {}
        result = workflow.resolve_integration(store,args.project,args.sprint,args.target,args.bundle,
                                               policy=config.get("nodes",{}).get(args.target))
    elif args.command == "retry-integration":
        workflow.retry_integration(store,args.project,args.sprint,args.target)
        result={"retry":True}
    elif args.command == "submit-review":
        config = read_json(args.config) if args.config else {}
        feedback = args.feedback_file.read_text(encoding="utf-8") if args.feedback_file else ""
        result = workflow.review(store,args.project,args.sprint,args.review,args.reviewer,args.decision,feedback,policies=config.get("nodes",{}))
    else:
        config = read_json(args.config) if args.config else {}
        if store.cluster:
            if args.command=="dispatch":
                _require("model" not in ((config.get("integration") or {}).get("ai") or {}),
                         "cluster mode requires phone-addressed AI resolver")
                store.pin("workflow",digest(config))
            else:
                store.pin("publication",digest(config))
        last_gc=0.0
        # In WAL mode SQLite unlinks -wal/-shm when the final connection
        # closes. A separate read-only mounted watchdog cannot recreate them.
        # Keep an idle connection (no open read/write transaction) while the
        # controller is live; GC still reads committed snapshots only.
        from contextlib import nullcontext
        with store.connect() if args.command=="dispatch" and args.loop and not store.cluster else nullcontext() as anchor:
            if anchor is not None:
                anchor.execute("SELECT 1 FROM attempts LIMIT 1").fetchall()
            while True:
                if args.command == "publish":
                    result = {"processed":publish_once(store,config)}
                else:
                    result = {"reconciled":store.dispatch_once(),
                              "workflow":workflow.reconcile(store,config,args.results)}
                    if time.monotonic()-last_gc>=60:
                        from .managed_v3_storage import collect_orphans
                        try:
                            result["orphan_artifacts_collected"]=collect_orphans(store)
                        except (OSError,ValueError,sqlite3.Error,RuntimeError):
                            result["artifact_gc_error"]="ARTIFACT_GC_DEFERRED"
                        last_gc=time.monotonic()
                if not args.loop:
                    break
                time.sleep(1)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
