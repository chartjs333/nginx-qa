"""P0 storage retention and admission. No deletion of live/unarchived work.

The isolated GC owns only executor work/result volumes, reads the committed
controller database, and proves a matching immutable artifact before
discarding a terminal, settled workspace. Quota watchdog limits are sampled;
a host/filesystem hard quota is still required to bound adversarial bursts.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import time

from .git_provider import ManagedFileLock
from .managed_runtime_v3 import DB_NAME, file_digest, _require
from .native_managed_pool import NativeManagedProcessAdapter
from .native_supervisor import SupervisorRejected, SupervisorUnavailable

SHA = re.compile(r"[a-f0-9]{64}\Z")
GEN = re.compile(r"[A-Za-z0-9_-]{1,96}\Z")
TERMINAL = {"completed","failed","blocked"}
SLOTS = ("slot-a","slot-b")
MIB=1024**2
GIB=1024**3


def setting(name, default, minimum, maximum=1024**4):
    raw=os.environ.get(name,str(default))
    _require(raw.isascii() and raw.isdigit() and minimum<=int(raw)<=maximum,"invalid storage limit")
    return int(raw)


def artifact_budget(store, incoming):
    """Caller holds the shared artifact install/GC lock; size is logical bytes."""
    budget=setting("NGINX_QA_ARTIFACT_QUOTA_BYTES",32*GIB,16*MIB)
    reserve=setting("NGINX_QA_STORAGE_RESERVE_BYTES",256*MIB,0)
    total=0
    for p in store.artifacts.iterdir():
        st=p.lstat()
        if stat.S_ISREG(st.st_mode):
            total+=st.st_size
        elif p.name=="cluster-results" and stat.S_ISDIR(st.st_mode):
            for result in p.iterdir():
                entry=result.lstat()
                _require(stat.S_ISREG(entry.st_mode),"unsafe cluster result exchange entry")
                total+=entry.st_size
    _require(total+incoming<=budget,"MANAGED_ARTIFACT_QUOTA_EXCEEDED")
    _require(shutil.disk_usage(store.artifacts).free>=incoming+reserve,"MANAGED_STORAGE_RESERVE_EXCEEDED")


def mentioned_artifacts(c):
    """Conservatively keep all exact digests in persisted authoritative JSON.

    Includes unresolved integration candidates, historical results, active
    inputs, staged artifacts, publications and backup-visible metadata.
    """
    refs=set()
    for table,column in (("sprints","state_json"),("sprints","archive_json"),
                         ("v3_workflows","body"),("attempts","spec_json"),
                         ("attempts","snapshot_json")):
        for row in c.execute(f"SELECT {column} FROM {table}"):
            if row[0]:
                refs.update(re.findall(r'(?<![a-f0-9])[a-f0-9]{64}(?![a-f0-9])',row[0]))
    for table in ("v3_results","v3_publications","v3_agent_staged"):
        refs.update(r[0] for r in c.execute(f"SELECT artifact FROM {table}"))
    return refs


def collect_orphans(store, *, now=None, grace=None, limit=16):
    """Only unreferenced exact bundles and stale reserved installer temp files,
    under SQLite writer + artifact lock.

    A grace period covers in-flight non-authoritative scratch copies and
    forensic inspection. Never touch arbitrary files, symlinks or references.
    """
    now=time.time() if now is None else now
    grace=setting("NGINX_QA_ARTIFACT_ORPHAN_GRACE_SECONDS",86400,3600,30*86400) if grace is None else grace
    _require(grace>=3600 and 1<=limit<=128,"invalid garbage collection policy")
    deleted=0
    with store.connect() as c:
        c.execute("BEGIN IMMEDIATE")
        with store.lock("artifacts"):
            refs=mentioned_artifacts(c)
            for path in store.artifacts.iterdir():
                if deleted>=limit:
                    break
                sha=path.name.removesuffix(".bundle")
                partial=bool(re.fullmatch(r"\.bundle-[a-z0-9_]{8}",path.name))
                if not partial and (not path.name.endswith(".bundle") or not SHA.fullmatch(sha) or sha in refs):
                    continue
                info=path.lstat()
                if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or now-info.st_mtime<grace:
                    continue
                # A corrupt orphan may be evidence, never silently delete it.
                if not partial and file_digest(path)!=sha:
                    continue
                path.unlink()
                deleted+=1
            if store.cluster and deleted<limit:
                exchange=store.artifacts/"cluster-results"
                if exchange.is_dir() and not exchange.is_symlink():
                    for path in exchange.iterdir():
                        if deleted>=limit:
                            break
                        if not re.fullmatch(r"cluster-[0-9a-f]{64}\.bundle",path.name):
                            continue
                        st=path.lstat()
                        if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1 or now-st.st_mtime<grace:
                            continue
                        receipt=c.execute("""SELECT p.disposition,p.reaped_at,r.artifact
                            FROM v3_cluster_placements p
                            JOIN v3_cluster_runs x ON p.generation=x.generation
                            LEFT JOIN v3_results r ON r.generation=p.generation AND x.physical=p.physical
                            WHERE p.physical=?""",(path.stem,)).fetchone()
                        if not receipt:
                            continue
                        if receipt["artifact"]:
                            sha=receipt["artifact"]
                            archive=store.artifacts/(sha+".bundle")
                            if not archive.is_file() or archive.is_symlink() or file_digest(archive)!=sha or file_digest(path)!=sha:
                                continue
                        elif receipt["disposition"]!="lost" or receipt["reaped_at"] is None:
                            continue
                        path.unlink()
                        deleted+=1
    return deleted


def usage(root, *, entry_limit=200000):
    """No symlink traversal; count bytes conservatively (logical or allocated).

    Open subdirectories relative to a trusted FD to resist an executing
    worker swapping a directory with a symlink during sampling.
    """
    if not hasattr(os,"O_NOFOLLOW") or os.scandir not in os.supports_fd:
        raise RuntimeError("workspace watchdog requires Linux FD traversal")
    root=Path(root)
    flags=os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW
    fd=os.open(root,flags)
    total=0
    count=0
    def walk(directory,depth):
        nonlocal total,count
        if depth>128:
            raise ValueError("workspace nesting limit")
        with os.scandir(directory) as entries:
            for entry in entries:
                try:
                    s=entry.stat(follow_symlinks=False)
                    count+=1
                    if count>entry_limit:
                        raise ValueError("workspace inode limit")
                    total+=max(s.st_size,getattr(s,"st_blocks",0)*512)
                    if stat.S_ISDIR(s.st_mode):
                        child=os.open(entry.name,flags,dir_fd=directory)
                        try:
                            walk(child,depth+1)
                        finally:
                            os.close(child)
                except FileNotFoundError:
                    continue  # active worker may delete a file while sampled
    try:
        walk(fd,0)
    finally:
        os.close(fd)
    return total,count


def _regular(path):
    st=path.lstat()
    _require(stat.S_ISREG(st.st_mode) and st.st_nlink==1,"unsafe result file")
    return st


def _marker(path, receipt):
    """Atomic durable tombstone prevents a supervisor re-export after GC."""
    if path.exists() or path.is_symlink():
        st=_regular(path)
        _require(st.st_uid==0 and st.st_gid==10001 and stat.S_IMODE(st.st_mode)==0o640 and
                 json.loads(path.read_text())==receipt,"invalid GC tombstone")
        return
    temporary=path.with_suffix(".collected.tmp")
    if temporary.exists() or temporary.is_symlink():
        old=_regular(temporary)
        _require(old.st_uid==0,"unsafe temporary GC marker")
        temporary.unlink()
    with temporary.open("x",encoding="utf-8") as f:
        json.dump(receipt,f,sort_keys=True)
        f.flush()
        os.fchown(f.fileno(),0,10001)
        os.fchmod(f.fileno(),0o640)
        os.fsync(f.fileno())
    os.replace(temporary,path)
    fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def collect_one(row, artifacts, work, results, *, delay=0):
    """Only a committed completed generation and exact saved bytes authorize GC."""
    gen,sha=row["generation"],row["artifact"]
    _require(GEN.fullmatch(gen) and SHA.fullmatch(sha),"invalid GC identity")
    snapshot=json.loads(row["snapshot_json"] or "{}")
    _require(snapshot.get("generation")==gen and snapshot.get("phase")=="completed" and
             snapshot.get("slot") in SLOTS and snapshot.get("assignment")==row["assignment"] and
             snapshot.get("project")==row["project"] and snapshot.get("sprint")==row["sprint"],
             "unverified terminal native receipt")
    state=json.loads(row["state_json"])
    a=next((x for x in state["assignments"] if x["assignment_id"]==row["assignment"]),None)
    if not a or a["status"] not in TERMINAL or row["assignment"] in state["active_assignment_ids"]:
        return False
    slot=snapshot["slot"]
    directory=work[slot]/gen
    source=results[slot]/(gen+".bundle")
    marker=results[slot]/(gen+".collected")
    if not directory.exists() and not directory.is_symlink() and not source.exists() and marker.exists():
        return False
    archive=artifacts/(sha+".bundle")
    _regular(archive)
    _require(file_digest(archive)==sha,"GC archive digest mismatch")
    receipt={"generation":gen,"artifact":sha,"slot":slot}
    if not marker.exists():
        st=_regular(source)
        _require(st.st_uid==0 and st.st_gid==10001 and stat.S_IMODE(st.st_mode)==0o640 and
                 file_digest(source)==sha,"GC source digest/authority mismatch")
        if time.time()-st.st_mtime<delay:
            return False
    else:
        if source.exists() or source.is_symlink():
            st=_regular(source)
            _require(st.st_uid==0 and st.st_gid==10001 and file_digest(source)==sha,"GC source changed")
    if directory.exists() or directory.is_symlink():
        st=directory.lstat()
        _require(stat.S_ISDIR(st.st_mode) and st.st_uid==st.st_gid and
                 11000<=st.st_uid<=59999 and stat.S_IMODE(st.st_mode)==0o700,
                 "unsafe generation directory")
        _require(shutil.rmtree.avoids_symlink_attacks,"symlink-safe GC required")
    _marker(marker,receipt)
    if directory.exists():
        fd=os.open(work[slot],os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:
            shutil.rmtree(gen,dir_fd=fd)
            os.fsync(fd)
        finally:
            os.close(fd)
    source.unlink(missing_ok=True)
    fd=os.open(results[slot],os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return True


def collect_failed_ai(row, artifacts, work, results, *, delay=0):
    """Reclaim only an explicitly settled failed *read-only* AI verifier.

    Unlike failed authoring jobs, this verifier has no accepted result to
    preserve. Its exact input candidate and authoritative rejection record
    are retained. Unexpected result bytes are never discarded.
    """
    gen,sha=row["generation"],row["artifact"]
    _require(GEN.fullmatch(gen) and SHA.fullmatch(sha),"invalid AI verifier GC identity")
    snap=json.loads(row["snapshot_json"] or "{}")
    _require(snap.get("generation")==gen and snap.get("phase")=="failed" and snap.get("slot") in SLOTS
             and snap.get("assignment")==row["assignment"] and snap.get("project")==row["project"]
             and snap.get("sprint")==row["sprint"] and snap.get("artifact")==sha,
             "unverified failed AI verifier receipt")
    state=json.loads(row["state_json"])
    assignment=next((a for a in state["assignments"] if a["assignment_id"]==row["assignment"]),None)
    if not assignment or assignment["status"]!="blocked" or row["assignment"] in state["active_assignment_ids"]:
        return False
    workspace=next((w for w in state["workspaces"] if w["workspace_id"]==assignment["workspace_id"]),None)
    _require(workspace and workspace["artifact"]==sha and workspace["head"]==snap.get("git_head")
             and workspace["legacy_branch"] is None and assignment["branch_lease_id"] is None,
             "failed AI verifier was not read-only")
    archive=artifacts/(sha+".bundle")
    _regular(archive)
    _require(file_digest(archive)==sha,"failed AI verifier input archive mismatch")
    slot=snap["slot"]; directory=work[slot]/gen
    marker=results[slot]/(gen+".collected")
    for suffix in (".bundle",".pending"):
        source=results[slot]/(gen+suffix)
        _require(not source.exists() and not source.is_symlink(),"unexpected failed verifier result")
    if not directory.exists() and not directory.is_symlink():
        return False
    st=directory.lstat()
    _require(stat.S_ISDIR(st.st_mode) and st.st_uid==st.st_gid and 11000<=st.st_uid<=59999
             and stat.S_IMODE(st.st_mode)==0o700 and shutil.rmtree.avoids_symlink_attacks,
             "unsafe failed verifier directory")
    if time.time()-st.st_mtime<delay:
        return False
    _marker(marker,{"generation":gen,"artifact":sha,"slot":slot,"kind":"failed_read_only_ai_verifier"})
    fd=os.open(work[slot],os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        shutil.rmtree(gen,dir_fd=fd);os.fsync(fd)
    finally:
        os.close(fd)
    return True


from contextlib import contextmanager

def database(root):
    return sqlite3.connect((Path(root)/DB_NAME).absolute().as_uri()+"?mode=ro",uri=True,timeout=10)

@contextmanager
def database_context(root):
    from .managed_v3_cluster_db import Authority
    authority=Authority.configured()
    if authority:
        with authority.connect() as c:
            yield c
        return
    with closing(database(root)) as c:
        c.row_factory=sqlite3.Row
        yield c


def collect_batch(root,artifacts,work,results,cursor,*,delay=0,limit=32):
    with database_context(root) as c:
        rows=c.execute("""SELECT * FROM (
            SELECT a.generation,a.project,a.sprint,a.assignment,a.snapshot_json,r.artifact,s.state_json,0 failed_ai
            FROM attempts a JOIN v3_results r ON r.generation=a.generation AND r.project=a.project
              AND r.sprint=a.sprint AND r.assignment=a.assignment
            JOIN sprints s ON s.project=a.project AND s.sprint=a.sprint WHERE a.phase='completed'
            UNION ALL
            SELECT a.generation,a.project,a.sprint,a.assignment,a.snapshot_json,
                   json_extract(h.value,'$.artifact') artifact,s.state_json,1 failed_ai
            FROM attempts a JOIN sprints s ON s.project=a.project AND s.sprint=a.sprint
              JOIN v3_workflows w ON w.project=a.project AND w.sprint=a.sprint,
              json_each(w.body,'$.merge_gates') g,json_each(g.value,'$.repair_history') h
            WHERE a.phase='failed' AND json_extract(h.value,'$.failed_generation')=a.generation
              AND json_extract(h.value,'$.failed_assignment')=a.assignment
              AND json_extract(h.value,'$.reason')='INTEGRATION_VERIFIER_FAILED'
            ) WHERE generation>? ORDER BY generation LIMIT ?""",(cursor,limit)).fetchall()
        if getattr(c,"postgres",False):
            node=os.environ["NGINX_QA_CLUSTER_NODE"]
            native_rows=[]
            for row in rows:
                gen=row["generation"]
                placement=c.execute("""SELECT physical FROM v3_cluster_placements
                    WHERE generation=? AND node=? AND disposition IN ('completed','failed')
                      AND physical=(SELECT physical FROM v3_cluster_runs WHERE generation=?)""",(gen,node,gen)).fetchone()
                if placement:
                    data=dict(row)
                    snap=json.loads(data["snapshot_json"])
                    snap["generation"]=data["generation"]=placement[0]
                    data["snapshot_json"]=json.dumps(snap)
                    native_rows.append(data)
            work_rows=native_rows
        else:
            work_rows=rows
    count=0
    for row in work_rows:
        try:
            count+=int((collect_failed_ai if row["failed_ai"] else collect_one)(row,artifacts,work,results,delay=delay))
        except (OSError,ValueError,RuntimeError):
            print("GC deferred: verified retained data left intact",flush=True)
    return (rows[-1]["generation"] if len(rows)==limit else ""),count


def quota_snapshot(root,work,results, *, stop=None):
    """Sample bounded logical/allocated bytes and enforce stop on overbudget."""
    per_job=setting("NGINX_QA_WORKSPACE_QUOTA_BYTES",2*GIB,16*MIB)
    per_slot=setting("NGINX_QA_EXECUTOR_QUOTA_BYTES",8*GIB,per_job)
    reserve=setting("NGINX_QA_STORAGE_RESERVE_BYTES",256*MIB,0)
    entry_cap=setting("NGINX_QA_WORKSPACE_ENTRY_LIMIT",100000,1000,1000000)
    with database_context(root) as c:
        if getattr(c,"postgres",False):
            active={g for (g,) in c.execute("""SELECT physical FROM v3_cluster_placements
                WHERE node=? AND disposition IN ('active','lost') AND reaped_at IS NULL""",
                (os.environ["NGINX_QA_CLUSTER_NODE"],))}
        else:
            active={g for (g,) in c.execute("SELECT generation FROM attempts WHERE phase NOT IN ('completed','failed','stopped')")}
    info={}
    stop_ids=set()
    strict=setting("NGINX_QA_REQUIRE_BOUNDED_FILESYSTEM",0,0,1)
    devices={slot:(work[slot].stat().st_dev,results[slot].stat().st_dev) for slot in SLOTS}
    bounded_layout=(all(a==b for a,b in devices.values()) and
                    len({a for a,_ in devices.values()})==len(SLOTS))
    for slot in SLOTS:
        used=0
        generations={}
        healthy=True
        for child in work[slot].iterdir():
            if child.name==".executor-id" or child.name==".executor-id.tmp":
                continue
            try:
                _require(GEN.fullmatch(child.name) and not child.is_symlink() and child.is_dir(),"invalid generation directory")
                size,count=usage(child,entry_limit=entry_cap)
                used+=size
                generations[child.name]=size
                if size>per_job:
                    if child.name in active:
                        stop_ids.add(child.name)
                    healthy=False
            except (OSError,ValueError):
                healthy=False
                if child.name in active:
                    stop_ids.add(child.name)
        try:
            results_size,_=usage(results[slot],entry_limit=entry_cap)
            used+=results_size
        except (OSError,ValueError):
            healthy=False
        disks=[shutil.disk_usage(work[slot]),shutil.disk_usage(results[slot])]
        free=min(d.free for d in disks)
        # Opt-in strict admission requires a filesystem that actually reports
        # a bounded capacity. This is conservative; it does not configure host
        # project quotas or assert hard per-generation isolation.
        if strict and (not bounded_layout or any(d.total>per_slot for d in disks)):
            healthy=False
            stop_ids.update(g for g in generations if g in active)
        if used>=per_slot or free<reserve:
            healthy=False
            stop_ids.update(g for g in generations if g in active)
        info[slot]={"ready":healthy,"used":used,"limit":per_slot,"free":free}
    if stop:
        for generation in sorted(stop_ids):
            try:
                stop(generation)
            except (SupervisorRejected,SupervisorUnavailable):
                pass  # next sample retries; no fake acknowledgement
    return {"at":time.time(),"ready":all(x["ready"] for x in info.values()),
            "slots":info,"stop_requested":len(stop_ids)}


def admission_allowed():
    status=os.environ.get("NGINX_QA_MANAGED_QUOTA_STATUS")
    if not status:
        return True  # compatibility Rust/Python test harnesses; Server sets path
    try:
        p=Path(status)
        if p.is_symlink():
            return False
        data=json.loads(p.read_text())
        return data["ready"] is True and 0<=time.time()-data["at"]<=15
    except (OSError,ValueError,KeyError,TypeError):
        return False


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loop",action="store_true")
    args=parser.parse_args()
    _require(os.name=="posix" and os.geteuid()==0,"GC requires dedicated Linux service")
    root=Path("/managed-v3")
    artifacts=Path("/managed-artifacts")
    work={s:Path("/gc-work")/s for s in SLOTS}
    results={s:Path("/gc-results")/s for s in SLOTS}
    out=Path("/gc-state/quota.json")
    cursor=""
    adapter=NativeManagedProcessAdapter()
    delay=setting("NGINX_QA_WORKSPACE_GC_DELAY_SECONDS",600,0,30*86400)
    while True:
        try:
            cursor,count=collect_batch(root,artifacts,work,results,cursor,delay=delay)
            snapshot=quota_snapshot(root,work,results,stop=adapter.stop)
            snapshot["collected"]=count
        except (OSError,sqlite3.Error,ValueError,RuntimeError,KeyError) as exc:
            # Log only the exception class / SQLite error name, never paths,
            # repository data or potential credentials.
            name=getattr(exc,"sqlite_errorname",type(exc).__name__)
            snapshot={"at":time.time(),"ready":False,"error":"GC_OR_QUOTA_STATE_UNAVAILABLE","kind":name}
            print("GC admission suspended:",name,flush=True)
        temporary=out.with_suffix(".tmp")
        with temporary.open("w",encoding="utf-8") as f:
            json.dump(snapshot,f)
            f.flush()
            os.fchmod(f.fileno(),0o644)
            os.fsync(f.fileno())
        os.replace(temporary,out)
        if not args.loop:
            print(json.dumps(snapshot))
            return
        time.sleep(2)


if __name__=="__main__":
    main()
