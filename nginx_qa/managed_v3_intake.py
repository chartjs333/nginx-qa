"""Online, fenced admission of new Git-backed sprints to a v3 cluster.

The v2 importer is used only as a disposable, offline preparation/validation
engine. No legacy service, process supervisor, live queue or local authority
is exposed. A sealed v3 package and its activation receipt are committed in
one PostgreSQL transaction. The existing v2 and offline cutover contracts
remain unchanged.
"""
from dataclasses import asdict
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
from uuid import uuid4

from .git_provider import RepositorySpec, canonical_remote_from_address, ManagedFileLock, FileLockTimeout
from .managed_import import (ManagedImportError, ManagedStartResult, ManagedPortReservationRegistry,
                             TransactionalSprintImporter, validate_start_request)
from .managed_runtime_v3 import (canonical, digest, export_prepared_intake, _require)
from .managed_v3_cluster_db import ClusterUnavailable
from .managed_git_safety import HistoryBlocked, SecretPolicy, detect

PHONE = re.compile(r"[0-9]{4}\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")
REQUEST_ID = re.compile(r"intake-[0-9a-f]{64}\Z")


def init_tables(c):
    c.execute("""CREATE TABLE IF NOT EXISTS v3_intake_requests(
        project TEXT NOT NULL, id TEXT NOT NULL, fingerprint TEXT NOT NULL,
        request_json TEXT NOT NULL, source TEXT NOT NULL, mode TEXT, manifest_hash TEXT,
        status TEXT NOT NULL, fence INTEGER NOT NULL DEFAULT 0,
        binding TEXT, sprint TEXT, response TEXT, error TEXT,
        PRIMARY KEY(project,id), FOREIGN KEY(project,sprint) REFERENCES sprints(project,sprint))""")
    c.execute("""CREATE TABLE IF NOT EXISTS v3_intake_updates(
        source_key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, project TEXT NOT NULL,
        id TEXT NOT NULL, FOREIGN KEY(project,id) REFERENCES v3_intake_requests(project,id))""")


def error(code, status=409, phase="VALIDATE"):
    return ManagedImportError(code,status,"cluster-intake-"+uuid4().hex,phase=phase)


def safe_issues(exc):
    # Keep stable validation discriminators, never local paths, evidence or
    # user-provided strings. Return only codes already emitted by validation.
    return [{"code":issue["code"],"path":"validation","message":"Managed sprint validation failed"}
            for issue in exc.envelope["detail"].get("issues",[])
            if isinstance(issue,dict) and isinstance(issue.get("code"),str)
            and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}",issue["code"])][:32]


def _validate_policy(config, *, allow_local_transport=False):
    if not isinstance(config,dict) or set(config)-{"projects","telegram"} or not isinstance(config.get("projects"),dict):
        raise ValueError("invalid cluster intake policy")
    if not 1<=len(config["projects"])<=1024:
        raise ValueError("invalid cluster intake project count")
    for project,item in config["projects"].items():
        if not isinstance(project,str) or not PHONE.fullmatch(project) or not isinstance(item,dict) or set(item)-{"repositories","operator_sha256","telegram_senders"}:
            raise ValueError("invalid cluster intake project")
        if not isinstance(item.get("operator_sha256"),str) or not SHA.fullmatch(item["operator_sha256"]):
            raise ValueError("invalid cluster intake operator credential")
        if not isinstance(item.get("repositories"),dict) or not 1<=len(item["repositories"])<=64:
            raise ValueError("invalid cluster intake repository registry")
        for alias,spec in item["repositories"].items():
            if not isinstance(spec,dict) or set(spec)-{"canonical_remote","transport_url","credential_reference"} or not all(
                    isinstance(spec.get(key),str) and spec[key] for key in ("canonical_remote","transport_url")):
                raise ValueError("invalid cluster intake repository")
            url=spec["transport_url"]
            local=allow_local_transport and Path(url).is_absolute()
            secure=url.lower().startswith(("https://","ssh://")) or ("://" not in url and re.fullmatch(r"(?:[^@\s/:]+@)?[A-Za-z0-9.-]+:[^\s]+",url))
            if not local and (not secure or canonical_remote_from_address(url)!=spec["canonical_remote"]):
                raise ValueError("intake repository transport identity mismatch")
            if spec.get("credential_reference") is not None and (not isinstance(spec["credential_reference"],str) or not re.fullmatch(r"env:[A-Za-z_][A-Za-z0-9_]{0,127}",spec["credential_reference"])):
                raise ValueError("invalid intake credential reference")
            validate_start_request({"repository_id":alias,"ref":"refs/heads/main","manifest_path":"manifest.json","idempotency_key":"policy"},"intake-policy")
        senders=item.get("telegram_senders",[])
        if not isinstance(senders,list) or len(senders)>128 or any(not isinstance(s,dict) or set(s)!={"chat_id","user_id"}
                or any(type(s[k]) is not int or s[k]==0 for k in s) for s in senders):
            raise ValueError("invalid cluster intake Telegram allowlist")
    if "telegram" in config:
        t=config["telegram"]
        if not isinstance(t,dict) or set(t)!={"webhook_sha256","bot_token_file"} or not isinstance(t.get("webhook_sha256"),str) or not SHA.fullmatch(t["webhook_sha256"]) or not isinstance(t.get("bot_token_file"),str) or not Path(t["bot_token_file"]).is_absolute():
            raise ValueError("invalid cluster intake Telegram configuration")
    return config


def credential_resolver(reference):
    """Trusted operator's existing ephemeral Git credential-provider contract."""
    if not re.fullmatch(r"env:[A-Za-z_][A-Za-z0-9_]{0,127}",reference):
        raise LookupError("intake credential provider unavailable")
    value=json.loads(os.environ.get(reference[4:],"null"))
    if not isinstance(value,dict) or any(not isinstance(k,str) or not isinstance(v,str) for k,v in value.items()):
        raise LookupError("intake credential provider unavailable")
    return value


class Intake:
    def __init__(self,store,policy,work,workflow,protocol,*,allow_local_transport=False):
        _require(store.cluster is not None,"online intake requires a PostgreSQL cluster")
        self.store=store
        self.policy=_validate_policy(policy,allow_local_transport=allow_local_transport)
        self.work=Path(work).absolute()
        self.work.mkdir(mode=0o700,parents=True,exist_ok=True)
        _require(not self.work.is_symlink() and self.work.is_dir(),"invalid intake scratch directory")
        from .workspace_manager import ManagedWorkspaceManager
        ManagedWorkspaceManager._assert_no_parent_repository(self.work,include_candidate=True)
        self.workflow,self.protocol=workflow,protocol
        self.allow_local_transport=allow_local_transport
        self.store.pin("workflow",digest(workflow))
        self.store.pin("intake",digest(policy))
        # Additive schema upgrade on existing authorities; under the same
        # exclusive authority transaction, never adopt a different DB.
        with self.store.connect() as c:
            init_tables(c)

    def project(self,project):
        if project not in self.policy["projects"]:
            raise error("PROJECT_NOT_FOUND",404)
        return self.policy["projects"][project]

    def authorize(self,project,token):
        cfg=self.project(project)
        if not isinstance(token,str) or not 1<=len(token)<=4096 or not hmac.compare_digest(
                hashlib.sha256(token.encode()).hexdigest(),cfg["operator_sha256"]):
            raise error("CLUSTER_INTAKE_FORBIDDEN",403)

    def telegram_authorize(self,project,chat_id,user_id):
        cfg=self.project(project)
        if not any(x=={"chat_id":chat_id,"user_id":user_id} for x in cfg.get("telegram_senders",[])):
            raise error("CLUSTER_INTAKE_FORBIDDEN",403)

    @staticmethod
    def _row(c,project,ident):
        row=c.execute("SELECT * FROM v3_intake_requests WHERE project=? AND id=?",(project,ident)).fetchone()
        if not row:
            raise error("CLUSTER_INTAKE_NOT_FOUND",404)
        return row

    @staticmethod
    def _view(row):
        # No local preparation paths, receipt credentials or raw request keys.
        request=json.loads(row["request_json"])
        return {"id":row["id"],"project_id":row["project"],"status":row["status"],
                "source":row["source"],"mode":row["mode"],"sprint_id":row["sprint"],
                "repository_id":request["repository_id"],"ref":request["ref"],"manifest_path":request["manifest_path"],
                "error":json.loads(row["error"]) if row["error"] else None}

    def stage(self,project,payload,*,source="api",mode=None,source_key=None,manifest_hash=None):
        cfg=self.project(project)
        request=validate_start_request(payload,"cluster-intake")
        if request.repository_id not in cfg["repositories"]:
            raise error("REPOSITORY_NOT_FOUND",404)
        if mode not in (None,"sequential","parallel") or source not in ("web","api","telegram"):
            raise error("INVALID_MANAGED_SPRINT_REQUEST",400)
        if manifest_hash is not None and (not isinstance(manifest_hash,str) or not SHA.fullmatch(manifest_hash)):
            raise error("INVALID_MANAGED_SPRINT_REQUEST",400)
        try:
            for value in asdict(request).values():
                value.encode("utf-8",errors="strict")
            if any(ord(ch)<32 or ord(ch)==127 for ch in request.idempotency_key):
                raise ValueError
        except (UnicodeError,ValueError):
            raise error("INVALID_MANAGED_SPRINT_REQUEST",400) from None
        if any(hmac.compare_digest(hashlib.sha256(value.encode()).hexdigest(),cfg["operator_sha256"])
               for value in asdict(request).values()):
            raise error("CLUSTER_INTAKE_CREDENTIAL_IN_REQUEST",400)
        # A request descriptor is durable metadata, never a credential
        # transport. Use built-in explicit patterns even if the repository
        # scan policy allowlists the same credential.
        if any(rule not in ("high-entropy","env-credential") for value in asdict(request).values()
               for rule in detect(value.encode(),"blob",SecretPolicy())):
            raise error("CLUSTER_INTAKE_CREDENTIAL_IN_REQUEST",400)
        # Mode belongs to the transport contract and cannot be changed on a
        # Telegram replay. The Git request key has one identity across all paths.
        ident="intake-"+digest([project,request.idempotency_key])
        fingerprint=digest([request.request_fingerprint(project),manifest_hash])
        update_hash=digest([project,fingerprint,ident,mode])
        with self.store.connect() as c:
            if source_key:
                prior=c.execute("SELECT fingerprint,project,id FROM v3_intake_updates WHERE source_key=?",(source_key,)).fetchone()
                if prior:
                    if tuple(prior)!=(update_hash,project,ident):
                        raise error("CLUSTER_TELEGRAM_UPDATE_CONFLICT")
                    return {**self._view(self._row(c,project,ident)),"deduplicated":True}
            row=c.execute("SELECT * FROM v3_intake_requests WHERE project=? AND id=?",(project,ident)).fetchone()
            if row:
                if row["fingerprint"]!=fingerprint or (mode is not None and row["mode"]!=mode):
                    raise error("IDEMPOTENCY_KEY_CONFLICT")
            else:
                if c.execute("SELECT COUNT(*) FROM v3_intake_requests WHERE project=? AND status IN ('pending','activating')",(project,)).fetchone()[0]>=128:
                    raise error("CLUSTER_INTAKE_QUEUE_FULL",429)
                c.execute("""INSERT INTO v3_intake_requests(project,id,fingerprint,request_json,source,mode,manifest_hash,status)
                             VALUES(?,?,?,?,?,?,?,'pending')""",(project,ident,fingerprint,canonical(asdict(request)),source,mode,manifest_hash))
            if source_key:
                c.execute("INSERT INTO v3_intake_updates VALUES(?,?,?,?)",(source_key,update_hash,project,ident))
            return {**self._view(self._row(c,project,ident)),"deduplicated":bool(row)}

    def bind_telegram_start(self,project,ident,source_key):
        # Bind the update before any activation side effect. The same update
        # cannot be replayed as a different command or as an upload.
        fingerprint=digest(["telegram-start",project,ident])
        with self.store.connect() as c:
            self._row(c,project,ident)
            prior=c.execute("SELECT fingerprint,project,id FROM v3_intake_updates WHERE source_key=?",(source_key,)).fetchone()
            if prior:
                if tuple(prior)!=(fingerprint,project,ident):
                    raise error("CLUSTER_TELEGRAM_UPDATE_CONFLICT")
            else:
                c.execute("INSERT INTO v3_intake_updates VALUES(?,?,?,?)",(source_key,fingerprint,project,ident))

    def list(self,project):
        self.project(project)
        with self.store.connect() as c:
            return [self._view(r) for r in c.execute("SELECT * FROM v3_intake_requests WHERE project=? ORDER BY CASE WHEN status IN ('pending','activating') THEN 0 ELSE 1 END,id LIMIT 512",(project,))]

    def detail(self,project,ident):
        self.project(project)
        with self.store.connect() as c:
            return self._view(self._row(c,project,ident))

    @staticmethod
    def _active(c,project):
        return c.execute("SELECT sprint FROM sprints WHERE project=? AND json_extract(state_json,'$.legacy_status')='active'",(project,)).fetchone()

    @staticmethod
    def _fenced(row,fence):
        if row["fence"]!=fence or row["status"]!="activating":
            raise error("CLUSTER_INTAKE_LEASE_LOST",503,"ACTIVATE")

    def _guard(self,project,ident,fence,provenance,manifest,source):
        # Only the cluster's fixed native policy may launch processes. Never
        # reinterpret a manifest-supplied Windows/Linux host command.
        if manifest.get("process_policy") is not None or any(
                "process" in n.get("workspace",{}) for n in manifest["nodes"]):
            raise error("CLUSTER_NATIVE_JOB_POLICY_REQUIRED",409)
        for n in manifest["nodes"]:
            if "agent" in n and not self.protocol.role_configured(project,provenance.stable_sprint_id(),n["agent"]["phone"]):
                raise error("CLUSTER_AGENT_ROLE_NOT_CONFIGURED",409)
        for reviewer in manifest["execution"]["reviewers"]:
            if not self.protocol.role_configured(project,provenance.stable_sprint_id(),reviewer["phone"]):
                raise error("CLUSTER_AGENT_ROLE_NOT_CONFIGURED",409)
        from .managed_v3_ai import policy_for
        resolver=policy_for(self.workflow.get("integration"),{"repository":{
            "canonical_remote":self.project(project)["repositories"][provenance.repository_id]["canonical_remote"]}})
        if resolver:
            if "phone" not in resolver:
                raise error("CLUSTER_PHONE_AI_REQUIRED",409)
            if not self.protocol.role_configured(project,provenance.stable_sprint_id(),resolver["phone"]):
                raise error("CLUSTER_AGENT_ROLE_NOT_CONFIGURED",409)
        binding=canonical({"provenance":asdict(provenance),"source_commit":source,"mode":manifest["execution"]["mode"]})
        with self.store.connect() as c:
            row=self._row(c,project,ident)
            self._fenced(row,fence)
            if row["mode"] is not None and row["mode"]!=manifest["execution"]["mode"]:
                raise error("CLUSTER_SPRINT_MODE_CONFLICT",400)
            if row["manifest_hash"] is not None and row["manifest_hash"]!=digest(manifest):
                raise error("CLUSTER_UPLOADED_MANIFEST_MISMATCH",409)
            if row["binding"] and row["binding"]!=binding:
                raise error("CLUSTER_GIT_SOURCE_CHANGED",409)
            c.execute("UPDATE v3_intake_requests SET binding=? WHERE project=? AND id=?",(binding,project,ident))

    @staticmethod
    def _runtime_config(root):
        def path(name):
            return str(root/name)
        runtime=path("runtime")
        return {"http_host":"127.0.0.1","http_port":18025,"service_root":path("service"),
            "protected_roots":[path("protected")],"runtime_root":runtime,"process_runtime_root":runtime+"/processes",
            "log_root":runtime+"/logs","pid_root":runtime+"/pids","lease_root":runtime+"/leases",
            "prompt_root":path("prompts"),"managed_root":path("managed"),"git_fetch_timeout_seconds":120,
            "child_port_start":18100,"child_port_end":18109,"instance_id":"cluster-intake",
            "disable_telegram":True,"disable_tunnel":True}

    def _prepare(self,root,project,ident,row,fence):
        request=validate_start_request(json.loads(row["request_json"]),"cluster-intake")
        registry={alias:RepositorySpec(repository_id=alias,**spec) for alias,spec in self.project(project)["repositories"].items()}
        config=self._runtime_config(root)
        reservations=ManagedPortReservationRegistry()
        try:
            importer=TransactionalSprintImporter(config,registry,port_reservations=reservations,
                credential_resolver=credential_resolver,allow_local_transport=self.allow_local_transport,
                activation_guard=lambda provenance,manifest,source:self._guard(project,ident,fence,provenance,manifest,source))
            result=importer.start(project,request)
            package=root/"package"
            export_prepared_intake(importer.store.database_path,package,scan_report=root/"scan.json")
            return result,package
        finally:
            reservations.close_all()

    def activate(self,project,ident):
        self.project(project)
        if not REQUEST_ID.fullmatch(ident):
            raise error("CLUSTER_INTAKE_NOT_FOUND",404)
        # Durable fence survives loss of a PostgreSQL session advisory lock.
        # Local lock serializes disk-heavy preparation on one machine and
        # permits cleanup of *only* disposable directories from dead owners.
        with self.store.lock("intake-"+project):
            return self._activate_locked(project,ident)

    def recover_once(self):
        """Resume only orphaned, previously authorized starts, not uploads.

        The non-waiting database session lock skips live HTTP activations.
        Taking it after loss of a replica does not grant its old generation
        authority: _activate_locked issues a fresh durable fence.
        """
        with self.store.connect() as c:
            rows=c.execute("""SELECT project,id FROM v3_intake_requests r
                WHERE status='activating' AND NOT EXISTS(SELECT 1 FROM sprints s
                WHERE s.project=r.project AND json_extract(s.state_json,'$.legacy_status')='active')
                ORDER BY project,id LIMIT 128""").fetchall()
        recovered=0
        for project,ident in rows:
            if project not in self.policy["projects"]:
                continue
            try:
                with self.store.cluster.try_lock("intake-"+project) as acquired:
                    if not acquired:
                        continue
                    with self.store.connect() as c:
                        # A request may have failed/reverted between the scan
                        # and the lock acquisition. Never auto-start pending.
                        if self._row(c,project,ident)["status"]!="activating":
                            continue
                    self._activate_locked(project,ident)
                    recovered+=1
            except (ManagedImportError,ClusterUnavailable,FileLockTimeout):
                # The original receipt independently records terminal /
                # retryable failures. A healthy next iteration can resume
                # an unknown-commit outcome without making a second sprint.
                continue
        return recovered

    def _activate_locked(self,project,ident):
        with ManagedFileLock(self.work/".prepare.lock",timeout=15):
            with self.store.connect() as c:
                row=self._row(c,project,ident)
                if row["status"]=="activated":
                    return ManagedStartResult({**json.loads(row["response"]),"deduplicated":True},200)
                if row["status"]=="failed":
                    prior=json.loads(row["error"])
                    raise ManagedImportError.from_stored(prior["body"],prior["status"])
                if self._active(c,project):
                    raise error("PROJECT_ACTIVE_SPRINT_CONFLICT")
                fence=row["fence"]+1
                c.execute("UPDATE v3_intake_requests SET status='activating',fence=?,error=NULL WHERE project=? AND id=?",(fence,project,ident))
            try:
                for candidate in self.work.iterdir():
                    if re.fullmatch(r"prepare-[a-z0-9_]{8}",candidate.name) and candidate.is_dir() and not candidate.is_symlink():
                        shutil.rmtree(candidate)
                reserve=max(64*1024*1024,int(os.environ.get("NGINX_QA_STORAGE_RESERVE_BYTES","268435456")))
                if shutil.disk_usage(self.work).free<reserve:
                    raise error("CLUSTER_INTAKE_STORAGE_EXHAUSTED",503,"ACTIVATE")
                with tempfile.TemporaryDirectory(prefix="prepare-",dir=self.work) as directory:
                    result,package=self._prepare(Path(directory),project,ident,row,fence)
                    response=dict(result.response)
                    sprint=response["sprint_id"]
                    with self.store.connect() as c:
                        current=self._row(c,project,ident)
                        self._fenced(current,fence)
                        if self._active(c,project):
                            raise error("PROJECT_ACTIVE_SPRINT_CONFLICT",409,"ACTIVATE")
                        if c.execute("SELECT 1 FROM sprints WHERE project=? AND sprint=?",(project,sprint)).fetchone():
                            raise error("CLUSTER_SPRINT_ID_ALREADY_IMPORTED",409,"ACTIVATE")
                        # Package, exact initial intents and original receipt
                        # are one revocable transaction, no visible half start.
                        self.store.import_package(package,connection=c)
                        embedded=c.execute("SELECT state_json FROM sprints WHERE project=? AND sprint=?",(project,sprint)).fetchone()
                        _require(embedded is not None,"intake package did not activate requested sprint")
                        state=json.loads(embedded[0])
                        for assignment in state["assignments"]:
                            policy=self.workflow.get("nodes",{}).get(assignment["node_id"])
                            if policy and assignment["assignment_id"] in state["active_assignment_ids"]:
                                _require(policy["job"] in self.workflow.get("outcomes",{}),"native entry job has no configured outcome")
                                self.store.enqueue(project,sprint,assignment["assignment_id"],policy,connection=c)
                        # Keep the exact existing start-from-git response
                        # schema, with no host paths and verified lineage.
                        binding=json.loads(current["binding"])
                        expected={"sprint_id":sprint,"status":"active","phase":"ACTIVATE","deduplicated":False,
                            "execution_mode":binding["mode"],"identity":binding["provenance"],
                            "workspace_source_commit":binding["source_commit"],
                            "initial_assignment_ids":state["active_assignment_ids"]}
                        _require(response==expected,"prepared public receipt identity mismatch")
                        c.execute("UPDATE v3_intake_requests SET status='activated',sprint=?,response=?,error=NULL WHERE project=? AND id=?",
                                  (sprint,canonical(response),project,ident))
                    return ManagedStartResult(response,201)
            except ClusterUnavailable:
                # Unknown commit outcome: replay the exact receipt by key.
                raise
            except HistoryBlocked:
                exc=error("CLUSTER_GIT_HISTORY_SECRET_BLOCKED",409)
                self._fail(project,ident,fence,exc,terminal=True)
                raise exc from None
            except sqlite3.IntegrityError:
                exc=error("CLUSTER_BRANCH_OR_SPRINT_LEASE_CONFLICT",409,"ACTIVATE")
                self._fail(project,ident,fence,exc,terminal=False)
                raise exc from None
            except ManagedImportError as exc:
                terminal=exc.http_status<500 and exc.code not in ("PROJECT_ACTIVE_SPRINT_CONFLICT","PROJECT_ACTIVATION_IN_PROGRESS")
                self._fail(project,ident,fence,exc,terminal=terminal)
                raise
            except (ValueError,OSError,RuntimeError):
                exc=error("CLUSTER_INTAKE_PREPARATION_FAILED",503,"ACTIVATE")
                self._fail(project,ident,fence,exc,terminal=False)
                raise exc from None

    def _fail(self,project,ident,fence,exc,*,terminal):
        # Never echo Git stderr, local paths, credentials or complete manifests.
        sanitized=ManagedImportError(exc.code,exc.http_status,"cluster-intake",phase=exc.envelope["detail"].get("phase","VALIDATE"),issues=safe_issues(exc))
        with self.store.connect() as c:
            current=self._row(c,project,ident)
            self._fenced(current,fence)
            body={"body":sanitized.envelope,"status":sanitized.http_status}
            c.execute("UPDATE v3_intake_requests SET status=?,error=? WHERE project=? AND id=?",
                      ("failed" if terminal else "pending",canonical(body),project,ident))
