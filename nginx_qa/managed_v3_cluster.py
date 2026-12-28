"""Distributed native placement over the PostgreSQL v3 authority.

Trusted node daemons pull fixed native intents, never worker commands or
credentials. Native jobs remain isolated and offline. A lease can be lost
without proving the old process died: only an exact current epoch can
commit a receipt. A replacement always starts from the immutable input in a
new physical generation; stale attempts cannot update the graph or publish.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict, replace
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
import time
import uuid

from .managed_runtime_v3 import _require, canonical, file_digest, MAX_BUNDLE
from .native_managed_pool import ManagedAttempt, NativeManagedProcessAdapter, _id
from .native_supervisor import SupervisorRejected, SupervisorUnavailable
from .managed_v3_cluster_db import Authority, ClusterUnavailable

LEASE_SECONDS = 45
MAX_PLACEMENTS = 3
TERMINAL = {"completed", "failed", "stopped"}
PHASES = {"prepared", "dispatching", "pending", "running", "healthy", "stopping", "uncertain", *TERMINAL}


def init_tables(c):
    c.executescript("""
        CREATE TABLE v3_cluster_nodes (
          node TEXT PRIMARY KEY, incarnation TEXT NOT NULL, expires DOUBLE PRECISION NOT NULL,
          slots_json TEXT NOT NULL, jobs_json TEXT NOT NULL, ready INTEGER NOT NULL);
        CREATE TABLE v3_cluster_runs (
          generation TEXT PRIMARY KEY REFERENCES attempts(generation), spec TEXT NOT NULL,
          desired TEXT NOT NULL, phase TEXT NOT NULL, epoch INTEGER NOT NULL,
          node TEXT, incarnation TEXT, physical TEXT UNIQUE, lease_until DOUBLE PRECISION,
          hard_deadline DOUBLE PRECISION, snapshot TEXT, created DOUBLE PRECISION NOT NULL);
        CREATE INDEX v3_cluster_due ON v3_cluster_runs(phase,desired,created,generation);
        CREATE INDEX v3_cluster_lease_due ON v3_cluster_runs(lease_until,hard_deadline)
            WHERE phase NOT IN ('completed','failed','stopped') AND node IS NOT NULL;
        CREATE TABLE v3_cluster_placements(
          generation TEXT NOT NULL REFERENCES v3_cluster_runs(generation), epoch INTEGER NOT NULL,
          node TEXT NOT NULL, incarnation TEXT NOT NULL, physical TEXT NOT NULL UNIQUE,
          started DOUBLE PRECISION NOT NULL, ended DOUBLE PRECISION, disposition TEXT NOT NULL,
          snapshot TEXT, reaped_at DOUBLE PRECISION, PRIMARY KEY(generation,epoch));
        CREATE TABLE v3_cluster_events (
          generation TEXT NOT NULL REFERENCES v3_cluster_runs(generation), seq INTEGER NOT NULL,
          body TEXT NOT NULL, PRIMARY KEY(generation,seq));
        CREATE TABLE v3_cluster_native_records (
          physical TEXT NOT NULL REFERENCES v3_cluster_placements(physical), seq INTEGER NOT NULL,
          body TEXT NOT NULL, PRIMARY KEY(physical,seq));
    """)


def db_now(c):
    return c.execute("SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision").fetchone()[0]


def event(c, gen, kind, **fields):
    seq=c.execute("SELECT COALESCE(MAX(seq),0)+1 FROM v3_cluster_events WHERE generation=?", (gen,)).fetchone()[0]
    body={"seq":seq,"kind":kind,"at":db_now(c),**fields}
    c.execute("INSERT INTO v3_cluster_events VALUES(?,?,?)", (gen,seq,canonical(body)))


def run(c, gen):
    row=c.execute("SELECT * FROM v3_cluster_runs WHERE generation=?", (_id(gen),)).fetchone()
    if row is None:
        raise SupervisorRejected("unknown_run")
    return row


def physical_spec(spec, epoch):
    salt=hashlib.sha256(f"{spec.generation}:{epoch}".encode()).hexdigest()
    return replace(spec,generation="cluster-"+salt,process="cluster-p-"+salt)


def snapshot(c, row):
    spec=ManagedAttempt(**json.loads(row["spec"]))
    out=json.loads(row["snapshot"]) if row["snapshot"] else {}
    out.update(ok=True, generation=spec.generation, process=spec.process,
               project=spec.project,sprint=spec.sprint,assignment=spec.assignment,
               artifact=spec.artifact,git_head=spec.git_head,git_branch=spec.git_branch,
               git_cwd=spec.git_cwd,phase=row["phase"])
    out["cluster"]={"node":row["node"],"epoch":row["epoch"],"physical":row["physical"]}
    if row["phase"]=="pending" and row["node"] is None:
        out["reason"]="CLUSTER_WAITING_FOR_COMPATIBLE_NODE"
    records=[json.loads(r[0]) for r in c.execute("SELECT body FROM v3_cluster_events WHERE generation=? ORDER BY seq",(spec.generation,))]
    out.update(checkpoints=records,checkpoint_sequence=len(records))
    return out


def expire(c, current):
    """Revoke the old epoch before any replacement becomes claimable."""
    rows=c.execute("""SELECT * FROM v3_cluster_runs WHERE node IS NOT NULL
        AND phase NOT IN ('completed','failed','stopped')
        AND (lease_until<=? OR hard_deadline<=?)""",(current,current)).fetchall()
    for row in rows:
        gen=row["generation"]
        c.execute("UPDATE v3_cluster_placements SET ended=?,disposition='lost' WHERE physical=?",(current,row["physical"]))
        used=c.execute("SELECT COUNT(*) FROM v3_cluster_placements WHERE generation=? AND disposition!='scope_blocked'",(gen,)).fetchone()[0]
        terminal = "stopped" if row["desired"]=="stop" else ("failed" if used>=MAX_PLACEMENTS else None)
        event(c,gen,"LEASE_FENCED",epoch=row["epoch"],node=row["node"],physical=row["physical"])
        if terminal:
            c.execute("""UPDATE v3_cluster_runs SET phase=?,snapshot=?,lease_until=NULL WHERE generation=?""",
                      (terminal,canonical({"reason":"CLUSTER_EXECUTION_LEASE_LOST"}),gen))
        else:
            c.execute("""UPDATE v3_cluster_runs SET phase='pending',node=NULL,incarnation=NULL,
                      physical=NULL,lease_until=NULL,snapshot=NULL WHERE generation=?""",(gen,))


class ClusterAdapter:
    """Same interface as NativeManagedProcessAdapter; the current epoch is
    resolved by PostgreSQL. prepare/launch are durable and replay-safe."""
    def __init__(self, authority):
        self.authority=authority

    def prepare(self, attempt):
        attempt.wire()
        _require(attempt.artifact is not None, "cluster attempts require immutable Git input")
        # Controller DB owns the spec. Even a bug in the caller cannot
        # introduce a second spec for an already recorded generation.
        with self.authority.connect(placement=True) as c:
            source=c.execute("SELECT spec_json FROM attempts WHERE generation=?",(attempt.generation,)).fetchone()
            body=canonical(asdict(attempt))
            _require(source is not None and json.loads(source[0])==asdict(attempt),"cluster intent mismatch")
            old=c.execute("SELECT spec FROM v3_cluster_runs WHERE generation=?",(attempt.generation,)).fetchone()
            if old and old[0]!=body:
                raise SupervisorRejected("generation_conflict")
            if not old:
                c.execute("""INSERT INTO v3_cluster_runs(generation,spec,desired,phase,epoch,created)
                             VALUES(?,?,'prepare','prepared',0,?)""",(attempt.generation,body,db_now(c)))
                event(c,attempt.generation,"PREPARED")
            return snapshot(c,run(c,attempt.generation))

    def launch_prepared(self,generation):
        with self.authority.connect(placement=True) as c:
            row=run(c,generation)
            if row["desired"]=="prepare" and row["phase"]=="prepared":
                c.execute("UPDATE v3_cluster_runs SET desired='run',phase='pending' WHERE generation=?",(generation,))
                event(c,generation,"QUEUED")
            return snapshot(c,run(c,generation))

    def reconcile(self,generation):
        with self.authority.connect(placement=True) as c:
            expire(c,db_now(c))
            return snapshot(c,run(c,generation))

    def stop(self,generation):
        with self.authority.connect(placement=True) as c:
            row=run(c,generation)
            if row["phase"] not in TERMINAL:
                c.execute("UPDATE v3_cluster_runs SET desired='stop',phase=? WHERE generation=?",
                          ("stopping" if row["node"] else "stopped",generation))
                event(c,generation,"STOP_REQUESTED")
            return snapshot(c,run(c,generation))

    def pool_status(self):
        with self.authority.connect(placement=True) as c:
            current=db_now(c)
            expire(c,current)
            nodes=[{"node":r[0],"reachable":r[1]>current,"ready":bool(r[2]) and r[1]>current,
                    "slots":json.loads(r[3])} for r in c.execute(
                        "SELECT node,expires,ready,slots_json FROM v3_cluster_nodes ORDER BY node")]
            return {"ok":True,"nodes":nodes}


def fits(spec, slot):
    try:
        return (slot["available"] is True and slot["reachable"] is True and
                # Match the C++ Spec::fits contract: requested values are
                # ceilings, not demands. Never use a larger cgroup than the
                # assignment authorized even if it has spare capacity.
                0<slot["cpu_quota_us"]*100<=spec.cpu_percent*slot["cpu_period_us"] and
                0<slot["memory_limit_bytes"]<=spec.memory_bytes and 0<slot["pids_limit"]<=spec.process_count)
    except (KeyError,TypeError):
        return False


class Node:
    """Trusted host-side pull agent. Never run this inside the untrusted job."""
    def __init__(self,authority,node,artifacts,results,jobs,*,adapter=None,incarnation=None,quota_check=None,inventory_hash=None):
        self.authority,self.node=authority,_id(node)
        self.incarnation=_id(incarnation or uuid.uuid4().hex)
        self.artifacts,self.results=Path(artifacts),Path(results)
        self.jobs=tuple(sorted(set(_id(job) for job in jobs)))
        _require(bool(self.jobs) and len(self.jobs)<=128,"explicit node job allowlist required")
        self.adapter=adapter or NativeManagedProcessAdapter()
        self.known=set()
        self.quota_check=quota_check
        self.inventory_hash=inventory_hash
        marker=self.artifacts/".cluster-authority"
        _require(marker.is_file() and not marker.is_symlink() and
                 marker.read_text(encoding="ascii").strip()==authority.identity,"cluster artifact authority mismatch")
        self.exchange=self.artifacts/"cluster-results"
        self.exchange.mkdir(mode=0o770,exist_ok=True)
        _require(self.exchange.is_dir() and not self.exchange.is_symlink(),"unsafe cluster result exchange")

    def heartbeat(self,slots,ready):
        with self.authority.connect(placement=True) as c:
            current=db_now(c)
            expire(c,current)
            if self.inventory_hash:
                pinned=c.execute("SELECT digest FROM v3_cluster_policy WHERE name='native-jobs'").fetchone()
                _require(pinned and pinned[0]==self.inventory_hash,"cluster native job policy changed")
            old=c.execute("SELECT incarnation,expires FROM v3_cluster_nodes WHERE node=?",(self.node,)).fetchone()
            if old and old[0]!=self.incarnation and old[1]>current:
                raise ValueError("CLUSTER_NODE_ID_ALREADY_LIVE")
            c.execute("""INSERT INTO v3_cluster_nodes VALUES(?,?,?,?,?,?)
                ON CONFLICT(node) DO UPDATE SET incarnation=excluded.incarnation,expires=excluded.expires,
                slots_json=excluded.slots_json,jobs_json=excluded.jobs_json,ready=excluded.ready""",
                (self.node,self.incarnation,current+LEASE_SECONDS,canonical(slots),canonical(self.jobs),int(ready)))
            # Only still-current, leased epochs may be renewed. Expired ones
            # were fenced above, even if the same host returns immediately.
            c.execute("""UPDATE v3_cluster_runs SET lease_until=? WHERE node=? AND incarnation=?
                AND phase NOT IN ('completed','failed','stopped') AND lease_until>?""",
                (current+LEASE_SECONDS,self.node,self.incarnation,current))
            mine=c.execute("""SELECT * FROM v3_cluster_runs WHERE node=? AND incarnation=?
                AND phase NOT IN ('completed','failed','stopped') ORDER BY created,generation""",
                (self.node,self.incarnation)).fetchall()
            stale=c.execute("""SELECT p.physical FROM v3_cluster_placements p
                WHERE p.node=? AND p.disposition='lost' AND p.reaped_at IS NULL""",(self.node,)).fetchall()
            # A node may have only the native pool's actual number of slots.
            # If any active placement is not scheduled into a visible slot,
            # avoid overbooking even when the pool temporarily reports free.
            free=[slot for slot in slots if slot.get("available") is True]
            if ready and free:
                # Reserve capacity for leased intents still awaiting placement
                # in their native pool; do not count a free slot twice.
                visible={slot.get("generation") for slot in slots}
                pending=sum(r["physical"] not in visible for r in mine)
                free=free[pending:]
            if ready and free:
                due=c.execute("""SELECT * FROM v3_cluster_runs x WHERE desired='run' AND phase='pending'
                                AND node IS NULL AND json_extract(spec,'$.job') IN (SELECT value FROM json_each(?))
                                AND NOT EXISTS(SELECT 1 FROM v3_cluster_placements p WHERE p.generation=x.generation
                                    AND p.node=? AND p.disposition='incompatible')
                                AND EXISTS(SELECT 1 FROM json_each(?) slot
                                   WHERE CAST(json_extract(x.spec,'$.cpu_percent') AS BIGINT)*CAST(json_extract(slot.value,'$.cpu_period_us') AS BIGINT)
                                         >=CAST(json_extract(slot.value,'$.cpu_quota_us') AS BIGINT)*100
                                     AND CAST(json_extract(x.spec,'$.memory_bytes') AS BIGINT)>=CAST(json_extract(slot.value,'$.memory_limit_bytes') AS BIGINT)
                                     AND CAST(json_extract(x.spec,'$.process_count') AS BIGINT)>=CAST(json_extract(slot.value,'$.pids_limit') AS BIGINT))
                                ORDER BY created,generation LIMIT 64""",(canonical(self.jobs),self.node,canonical(free))).fetchall()
                for row in due:
                    spec=ManagedAttempt(**json.loads(row["spec"]))
                    candidate=next((s for s in free if fits(spec,s)),None)
                    if spec.job not in self.jobs or candidate is None:
                        continue
                    free.remove(candidate)
                    epoch=row["epoch"]+1
                    physical=physical_spec(spec,epoch).generation
                    c.execute("""UPDATE v3_cluster_runs SET epoch=?,node=?,incarnation=?,physical=?,
                                 lease_until=?,hard_deadline=?,phase='pending' WHERE generation=?""",
                              (epoch,self.node,self.incarnation,physical,current+LEASE_SECONDS,
                               current+spec.max_attempts*(spec.wall_time_seconds+spec.startup_seconds+spec.backoff_seconds)+LEASE_SECONDS,
                               row["generation"]))
                    c.execute("INSERT INTO v3_cluster_placements VALUES(?,?,?,?,?,?,NULL,'active',NULL,NULL)",
                              (row["generation"],epoch,self.node,self.incarnation,physical,current))
                    event(c,row["generation"],"PLACED",node=self.node,epoch=epoch,physical=physical)
                    mine.append(run(c,row["generation"]))
                    if not free:
                        break
            return mine,{r[0] for r in stale}

    def current(self,row):
        with self.authority.connect(placement=True) as c:
            current=db_now(c)
            value=run(c,row["generation"])
            if (value["node"],value["incarnation"],value["physical"],value["epoch"]) != (
                    self.node,self.incarnation,row["physical"],row["epoch"]) or value["phase"] in TERMINAL or value["lease_until"]<=current:
                return None
            return value

    def launch_authorized(self,row,spec):
        """Recheck exact live scope under the graph+placement transaction
        immediately before the actual native launch. A queued intent may
        have waited across a scope amendment or Coordinator suspension."""
        from .managed_v3_workflow import load,scope_binding,unresolved_for_assignment
        from .legacy_scope_control import acknowledgement_for_binding
        with self.authority.connect() as c:
            c.raw.execute("SELECT pg_advisory_xact_lock(%s)",(self.authority.key("placement"),))
            live=run(c,row["generation"])
            if (live["physical"]!=spec.generation or live["node"]!=self.node or live["incarnation"]!=self.incarnation
                    or live["desired"]!="run" or live["phase"] in TERMINAL or live["lease_until"]<=db_now(c)):
                return None
            state,archive,domain=load(c,spec.project,spec.sprint)
            assignment=next((a for a in state["assignments"] if a["assignment_id"]==spec.assignment),None)
            active=(state["legacy_status"]=="active" and assignment is not None and
                    assignment["status"] in ("active","prepared") and assignment["migration_state"]=="native")
            binding=scope_binding(domain,spec.assignment)
            allowed=(active and not unresolved_for_assignment(archive,domain,spec.assignment) and
                     (binding is None or acknowledgement_for_binding(domain["scope_control"],binding) is not None))
            if not allowed:
                c.execute("UPDATE v3_cluster_placements SET disposition='scope_blocked',ended=? WHERE physical=?",
                          (db_now(c),spec.generation))
                # No child was launched. Wait for the controller to reauthorize
                # the exact scope; the previous prepared native ID is never reused.
                c.execute("""UPDATE v3_cluster_runs SET phase=?,desired=?,node=NULL,incarnation=NULL,
                    physical=NULL,lease_until=NULL,hard_deadline=NULL,snapshot=NULL WHERE generation=?""",
                          ("prepared" if active else "stopped","prepare" if active else "stop",row["generation"]))
                event(c,row["generation"],"SCOPE_OR_ASSIGNMENT_NOT_AUTHORIZED",epoch=row["epoch"])
                return None
            return self.adapter.launch_prepared(spec.generation)

    def seal_result(self, physical, slot):
        _require(slot in ("slot-a","slot-b"),"invalid cluster result slot")
        source=self.results/slot/(physical+".bundle")
        st=source.lstat()
        _require(stat.S_ISREG(st.st_mode) and st.st_nlink==1 and 0<st.st_size<=MAX_BUNDLE,"invalid cluster result bundle")
        dest=self.exchange/(physical+".bundle")
        sha=file_digest(source)
        if dest.exists() or dest.is_symlink():
            _require(not dest.is_symlink() and dest.is_file() and file_digest(dest)==sha,"cluster result conflict")
            return sha
        from .managed_v3_storage import artifact_budget
        from types import SimpleNamespace
        artifact_budget(SimpleNamespace(artifacts=self.artifacts),st.st_size)
        fd,name=tempfile.mkstemp(prefix=".result-",dir=self.exchange)
        try:
            with os.fdopen(fd,"wb") as out, source.open("rb") as incoming:
                shutil.copyfileobj(incoming,out,1024*1024)
                out.flush()
                os.fsync(out.fileno())
            _require(file_digest(Path(name))==sha,"cluster result changed during transfer")
            # Non-overwriting publication -- old epochs have different names.
            try:
                os.link(name,dest)
            except FileExistsError:
                _require(not dest.is_symlink() and file_digest(dest)==sha,"cluster result conflict")
            dirfd=os.open(self.exchange,os.O_RDONLY|os.O_DIRECTORY)
            try:
                os.fsync(dirfd)
            finally:
                os.close(dirfd)
        finally:
            Path(name).unlink(missing_ok=True)
        return sha

    def report(self,row,native):
        spec=physical_spec(ManagedAttempt(**json.loads(row["spec"])),row["epoch"])
        for key in ("generation","project","sprint","assignment","process","artifact","git_head","git_branch","git_cwd"):
            _require(native.get(key)==getattr(spec,key),"cluster native receipt identity mismatch")
        phase=native["phase"]
        _require(phase in PHASES,"invalid cluster native receipt phase")
        if phase=="prepared":
            phase="pending"
        clean={k:v for k,v in native.items() if k not in ("checkpoints","checkpoint_sequence")}
        # Terminal publication is always after durable sealed bytes.
        if phase=="completed":
            # The same shared quota lock is used by controller artifact
            # installers; a lost epoch may leave a sealed orphan, never a
            # replacement's file.
            with self.authority.lock("artifacts"):
                clean["result_sha256"]=self.seal_result(spec.generation,native.get("slot"))
        with self.authority.connect(placement=True) as c:
            current=db_now(c)
            expire(c,current)
            live=run(c,row["generation"])
            if (live["physical"],live["node"],live["incarnation"],live["epoch"])!=(
                    spec.generation,self.node,self.incarnation,row["epoch"]) or live["phase"] in TERMINAL:
                return False
            if live["desired"]=="stop" and phase not in TERMINAL:
                phase="stopping"
            if live["desired"]=="stop" and phase=="completed":
                # A completion racing explicit cancellation is never accepted.
                phase="stopped"
                clean["reason"]="CLUSTER_CANCELLED"
                clean.pop("result_sha256",None)
            for record in native.get("checkpoints",[]):
                seq=record["seq"]
                _require(type(seq) is int and 0<seq<=native["checkpoint_sequence"],"invalid cluster native sequence")
                body=canonical(record)
                previous=c.execute("SELECT body FROM v3_cluster_native_records WHERE physical=? AND seq=?",(spec.generation,seq)).fetchone()
                if previous:
                    _require(previous[0]==body,"native checkpoint history changed")
                else:
                    c.execute("INSERT INTO v3_cluster_native_records VALUES(?,?,?)",(spec.generation,seq,body))
                    event(c,row["generation"],"NATIVE_CHECKPOINT",epoch=row["epoch"],physical=spec.generation,record=record)
            if live["phase"]!=phase:
                event(c,row["generation"],"NATIVE_PHASE",epoch=row["epoch"],phase=phase)
            clean["phase"]=phase
            c.execute("UPDATE v3_cluster_placements SET snapshot=?,ended=?,disposition=? WHERE physical=?",
                      (canonical(clean),current if phase in TERMINAL else None,phase if phase in TERMINAL else "active",spec.generation))
            c.execute("UPDATE v3_cluster_runs SET phase=?,snapshot=? WHERE generation=?",
                      (phase,canonical(clean),row["generation"]))
            return True

    def stop_known(self, physicals):
        for gen in sorted(physicals):
            stopped=False
            try:
                result=self.adapter.stop(gen)
                if result.get("phase") in TERMINAL:
                    self.known.discard(gen)
                    stopped=True
            except SupervisorRejected as exc:
                if str(exc)=="unknown_run":
                    self.known.discard(gen)
                    stopped=True
            except SupervisorUnavailable:
                pass
            if stopped:
                try:
                    with self.authority.connect(placement=True) as c:
                        c.execute("UPDATE v3_cluster_placements SET reaped_at=? WHERE physical=? AND node=? AND disposition='lost'",
                                  (db_now(c),gen,self.node))
                except ClusterUnavailable:
                    pass

    def tick(self):
        try:
            status=self.adapter.pool_status()
            slots=status.get("slots",[])
            _require(isinstance(slots,list) and len(slots)<=2,"invalid native slot inventory")
            ready=bool(self.quota_check and self.quota_check())
            rows,stale=self.heartbeat(slots,ready)
            active={r["physical"] for r in rows}
            self.stop_known((self.known|stale)-active)
            for row in rows:
                live=self.current(row)
                if not live:
                    self.stop_known({row["physical"]})
                    continue
                spec=physical_spec(ManagedAttempt(**json.loads(row["spec"])),row["epoch"])
                self.known.add(spec.generation)
                try:
                    if live["desired"]=="stop" or not ready:
                        try:
                            snap=self.adapter.stop(spec.generation)
                        except SupervisorRejected as exc:
                            if str(exc)!="unknown_run":
                                raise
                            # Never manufacture a native job/receipt for a
                            # cancelled placement which never reached the pool.
                            snap=self.adapter.prepare(spec)
                            snap=self.adapter.stop(spec.generation)
                    else:
                        snap=self.adapter.prepare(spec)
                        if snap["phase"]=="prepared":
                            if not self.current(row):
                                self.stop_known({spec.generation})
                                continue
                            snap=self.launch_authorized(row,spec)
                            if snap is None:
                                self.stop_known({spec.generation})
                                continue
                    if not self.report(row,snap):
                        self.stop_known({spec.generation})
                    elif snap["phase"] in TERMINAL:
                        self.known.discard(spec.generation)
                except SupervisorRejected as exc:
                    if str(exc)=="no_compatible_executor":
                        self.stop_known({spec.generation})
                        with self.authority.connect(placement=True) as c:
                            value=run(c,row["generation"])
                            if value["physical"]==spec.generation and value["phase"] not in TERMINAL:
                                c.execute("UPDATE v3_cluster_placements SET disposition='incompatible',ended=? WHERE physical=?",
                                          (db_now(c),spec.generation))
                                event(c,row["generation"],"NODE_INCOMPATIBLE",epoch=row["epoch"],node=self.node)
                                used=c.execute("SELECT COUNT(*) FROM v3_cluster_placements WHERE generation=? AND disposition!='scope_blocked'",(row["generation"],)).fetchone()[0]
                                if used>=MAX_PLACEMENTS:
                                    c.execute("UPDATE v3_cluster_runs SET phase='failed',snapshot=? WHERE generation=?",
                                              (canonical({"reason":"CLUSTER_NO_COMPATIBLE_EXECUTOR"}),row["generation"]))
                                else:
                                    c.execute("""UPDATE v3_cluster_runs SET phase='pending',node=NULL,incarnation=NULL,
                                        physical=NULL,lease_until=NULL,snapshot=NULL WHERE generation=?""",(row["generation"],))
                    elif str(exc) not in ("no_capacity","assignment_busy"):
                        raise
            return len(rows)
        except (ClusterUnavailable,SupervisorUnavailable):
            self.stop_known(self.known.copy())
            return 0


def result_bundle(store,c,snapshot):
    """Controller accepts only a registered current physical receipt."""
    meta=snapshot.get("cluster") or {}
    physical=_id(meta.get("physical"))
    current=run(c,snapshot["generation"])
    receipt=json.loads(current["snapshot"] or "{}")
    _require(current["phase"]=="completed" and current["physical"]==physical and
             current["epoch"]==meta.get("epoch") and current["node"]==meta.get("node") and
             receipt.get("result_sha256")==snapshot.get("result_sha256"),"stale cluster result")
    p=store.artifacts/"cluster-results"/(physical+".bundle")
    digest=snapshot.get("result_sha256")
    _require(p.is_file() and not p.is_symlink() and isinstance(digest,str) and file_digest(p)==digest,
             "missing or corrupt cluster result receipt")
    return p


def job_digest(manifest,root):
    manifest,root=Path(manifest),Path(root)
    _require(manifest.is_file() and not manifest.is_symlink() and root.is_dir() and not root.is_symlink(),
             "invalid trusted job inventory")
    values=[("manifest",file_digest(manifest),0)]
    total=manifest.stat().st_size
    _require(total<=1024**2,"cluster job manifest exceeds limits")
    for path in sorted(root.rglob("*")):
        st=path.lstat()
        _require(not path.is_symlink(),"cluster job inventory must be immutable regular files")
        if path.is_dir():
            continue
        _require(stat.S_ISREG(st.st_mode) and len(values)<4096 and total+st.st_size<=512*1024**2,
                 "cluster job inventory exceeds limits")
        total+=st.st_size
        values.append((path.relative_to(root).as_posix(),file_digest(path),stat.S_IMODE(st.st_mode)&0o111))
    return hashlib.sha256(canonical(values).encode()).hexdigest()


def main():
    from .managed_v3_storage import admission_allowed
    from .git_provider import ManagedFileLock
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node",required=True)
    jobs=parser.add_mutually_exclusive_group(required=True)
    jobs.add_argument("--job",action="append")
    jobs.add_argument("--jobs",help="Comma-separated exact allowed native job names")
    parser.add_argument("--artifacts",type=Path,default=Path("/managed-artifacts"))
    parser.add_argument("--results",type=Path,default=Path("/managed-results"))
    parser.add_argument("--state",type=Path,default=Path("/cluster-node"))
    parser.add_argument("--job-manifest",type=Path,default=Path("/config/jobs.tsv"))
    parser.add_argument("--job-root",type=Path,default=Path("/jobs"))
    args=parser.parse_args()
    authority=Authority.configured()
    _require(authority is not None,"explicit PostgreSQL cluster config required")
    _require(bool(os.environ.get("NGINX_QA_MANAGED_QUOTA_STATUS")),"cluster node requires live quota watchdog")
    args.state.mkdir(mode=0o700,parents=True,exist_ok=True)
    with ManagedFileLock(args.state/".node.lock",timeout=2):
        pinned=job_digest(args.job_manifest,args.job_root)
        authority.pin("native-jobs",pinned)
        node=Node(authority,args.node,args.artifacts,args.results,args.job or args.jobs.split(","),quota_check=admission_allowed,inventory_hash=pinned)
        try:
            last_check=0.0
            while True:
                if time.monotonic()-last_check>=30:
                    _require(job_digest(args.job_manifest,args.job_root)==pinned,"native job inventory changed")
                    last_check=time.monotonic()
                node.tick()
                time.sleep(1)
        finally:
            node.stop_known(node.known.copy())


if __name__=="__main__":
    main()
