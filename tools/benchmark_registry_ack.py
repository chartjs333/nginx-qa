"""Synthetic 434,000,000-byte registry and real ASGI queue ACK load.

No production paths, network calls, or credentials are used. Git lookup is
stubbed; registry projection, API parsing, SQLite, and ACK are real.
Run: python -m tools.benchmark_registry_ack --tasks 1000 --workers 1 4 8
"""
from __future__ import annotations
import argparse
import asyncio
import hashlib
import json
import multiprocessing as mp
import os
from pathlib import Path
import tempfile
import threading
import time
import traceback

from nginx_qa.transactional_registry import RegistryStore, REGISTRY_ENV, POSTGRES_ENV, MARKER, configured_registry
from nginx_qa.runtime_sqlite import RuntimeStore
from tools.migrate_registry_sqlite import migrate
from tools.benchmark_memory import (
    SAMPLE_INTERVAL_SECONDS, WorkerRssSampler, collect_with_memory_sampling,
    current_rss_bytes, mib, peak_rss_bytes,
)

SOURCE_BYTES=434_000_000
PROJECTS=100


def make_registry(path, total):
    def dump(value):
        return json.dumps(value,separators=(",",":"),ensure_ascii=True).encode("ascii")
    projects=[]; phones={}
    for i in range(PROJECTS):
        context=f"github.com/example/benchmark-{i:03d}"
        phone=str(9000+i)
        mapping={"project_phone":phone,"git_address":f"https://{context}.git",
                 "git_context_key":context,"project_name":f"benchmark-{i:03d}"}
        phones[phone]=mapping
        project={**mapping,"agent_assignment":{"mode":"parallel","revision":1,"status":"active",
                    "payload":""}}
        key=dump(context)+b":"
        row=dump(project)
        marker=b'"payload":""'
        assert row.count(marker)==1
        start,end=row.split(marker)
        projects.append((key+start+b'"payload":"',b'"'+end))
    prefix=b'{"phone_git_contexts":'+dump(phones)+b',"projects":{'
    suffix=b'}}'
    overhead=len(prefix)+len(suffix)+PROJECTS-1+sum(len(a)+len(b) for a,b in projects)
    each,remainder=divmod(total-overhead,PROJECTS)
    assert each>0
    with path.open("xb") as file:
        file.write(prefix)
        for i,(a,b) in enumerate(projects):
            if i: file.write(b",")
            file.write(a)
            # Unique content per project, not one deduplicated project blob.
            size=each+(i<remainder)
            head=f"project-{i:03d}:".encode()
            file.write(head);file.write(b"x"*(size-len(head)));file.write(b)
        file.write(suffix)
    assert path.stat().st_size==total


def setup_worker(root):
    import main
    root=Path(root)
    main.git_config_path=root/"port_git_map.json"
    main.history_path=root/"conversation_log.jsonl"
    main.sprint_history_path=root/"project_sprints.json"
    main.pending_sprints_path=root/"pending_project_sprints.json"
    main.agents_path=root/"agents.json"
    if json.loads((root / MARKER).read_text())["format"] == "registry-v1":
        os.environ[REGISTRY_ENV]=str(root/"registry.sqlite")
    else:
        os.environ.pop(REGISTRY_ENV, None)
    main.resolve_git_reference=lambda _:{"git_branch":"synthetic","git_commit":"0"*40}
    return main


def benchmark_store(root):
    root = Path(root)
    if json.loads((root / MARKER).read_text())["format"] == "registry-v1":
        return RegistryStore(root / "registry.sqlite")
    return configured_registry(root / "port_git_map.json", root / "project_sprints.json")


def worker(root,index,n,count,payload_size,ready,go,out,release):
    try:
        import httpx
        main=setup_worker(root)
        baseline=current_rss_bytes()
        registry=benchmark_store(root)
        start=time.perf_counter()
        metadata=registry.read_view("config")
        assert len(metadata["projects"])==PROJECTS
        projection_ms=(time.perf_counter()-start)*1000
        # Verify one real scoped body can be fetched without loading the other 99.
        start=time.perf_counter()
        selected=registry.read_project("config",f"github.com/example/benchmark-{index:03d}")
        scoped_bytes=len(selected["agent_assignment"]["payload"])
        scoped_ms=(time.perf_counter()-start)*1000
        del selected,metadata
        latencies=[]
        async def run():
            await main.restore_runtime_state()
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                              base_url="http://synthetic:8025") as client:
                    route=f"/work/{9000+index}"
                    assert (await client.get(route)).status_code==428
                    ready.put(index)
                    if not await asyncio.to_thread(go.wait,60):
                        raise TimeoutError("benchmark start")
                    for i in range(index,count,n):
                        start=time.perf_counter()
                        message=f"{n}:{i}:"+"y"*payload_size
                        posted=await client.post(route,json=message)
                        assert posted.status_code==201,posted.text
                        task_id=posted.json()["id"]
                        fetched=await client.get(route+"?lease_seconds=120")
                        assert fetched.status_code==200,fetched.text
                        task=fetched.json()
                        assert task["id"]==task_id and task["message"]==message and task["delivery"]["attempt"]==1
                        ack=await client.post("/api/v1/queue-deliveries/ack",
                            json={"id":task_id,"receipt":task["delivery"]["receipt"]})
                        assert ack.status_code==200 and ack.json()["status"]=="acked",ack.text
                        latencies.append((time.perf_counter()-start)*1000)
            finally:
                await main.shutdown_runtime_state()
        asyncio.run(run())
        out.put({"latencies":latencies,"peak_rss_bytes":peak_rss_bytes(),"baseline_rss_bytes":baseline,
                 "projection_ms":round(projection_ms,3),"scoped_read_ms":round(scoped_ms,3),
                 "scoped_payload_bytes":scoped_bytes})
        # Keep every service worker resident until the parent has collected
        # all results and its final sample. Normal process teardown can
        # otherwise race a cross-process RSS query (especially on Windows).
        if not release.wait(300):
            raise TimeoutError("benchmark finish barrier")
    except BaseException:
        out.put({"error":traceback.format_exc()});raise


def run_phase(root,n,count,payload_size):
    ctx=mp.get_context("spawn")
    ready,out,go,release=ctx.Queue(),ctx.Queue(),ctx.Event(),ctx.Event()
    children=[ctx.Process(target=worker,args=(root,i,n,count,payload_size,ready,go,out,release)) for i in range(n)]
    registry=benchmark_store(root)
    with registry.transaction() as con:
        before=con.execute("SELECT count(*) FROM runtime_delivery_receipts WHERE status='acked'").fetchone()[0]
    try:
        for child in children: child.start()
        sampler = WorkerRssSampler([child.pid for child in children])
        collect_with_memory_sampling(ready,n,90,sampler)
        aggregate_ready = sampler.sample()
        start=time.perf_counter();go.set()
        results=collect_with_memory_sampling(out,n,240,sampler,result_queue=True)
        elapsed=time.perf_counter()-start
        release.set()
        for child in children:
            child.join(20);assert child.exitcode==0,results
        numbers=sorted(x for result in results for x in result["latencies"])
        assert len(numbers)==count
        with registry.transaction() as con:
            total,unique,acked=con.execute("""SELECT count(*),count(DISTINCT item_id),
                                    sum(CASE WHEN status='acked' THEN 1 ELSE 0 END) FROM runtime_delivery_receipts""").fetchone()
            remaining=RuntimeStore.queue_count_in(con,("work",))
        assert (total,unique,acked,remaining)==(before+count,before+count,before+count,0)
        return {"workers":n,"tasks":count,"elapsed_s":round(elapsed,3),"tasks_per_s":round(count/elapsed,1),
                **{f"p{p}_ms":round(numbers[min(len(numbers)-1,int(p/100*len(numbers)))],3) for p in (50,95,99)},
                "max_worker_peak_rss_mib":mib(max(r["peak_rss_bytes"] for r in results)),
                "max_worker_baseline_rss_mib":mib(max(r["baseline_rss_bytes"] for r in results)),
                "sum_worker_peak_rss_mib":mib(sum(r["peak_rss_bytes"] for r in results)),
                "peak_aggregate_worker_rss_mib":mib(sampler.peak_bytes),
                "max_worker_sampled_rss_mib":mib(sampler.peak_worker_bytes),
                "aggregate_ready_worker_rss_mib":mib(aggregate_ready),
                "rss_sample_count":sampler.samples,
                "rss_sample_interval_ms":SAMPLE_INTERVAL_SECONDS*1000,
                "max_projection_ms":max(r["projection_ms"] for r in results),
                "max_scoped_read_ms":max(r["scoped_read_ms"] for r in results),
                "scoped_payload_bytes":results[0]["scoped_payload_bytes"],
                "acked":count,"duplicates":total-unique,"remaining":remaining}
    finally:
        release.set()
        for child in children:
            if child.is_alive(): child.kill();child.join()


def crash_worker(root,out,crash):
    import httpx
    main=setup_worker(root)
    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                      base_url="http://synthetic:8025") as client:
            route="/work/9000"
            if crash:
                posted=await client.post(route,json="kill-after-claim")
                assert posted.status_code==201,posted.text
            fetched=await client.get(route+"?lease_seconds=1" if crash else route+"?lease_seconds=60")
            assert fetched.status_code==200,fetched.text
            value=fetched.json()
            if crash:
                # Synchronous pipe sends before abrupt exit (Queue feeder may lose data).
                out.send({"id":value["id"],"attempt":value["delivery"]["attempt"]})
                os._exit(17)
            response=await client.post("/api/v1/queue-deliveries/ack",
                json={"id":value["id"],"receipt":value["delivery"]["receipt"]})
            assert response.status_code==200,response.text
            out.send({"id":value["id"],"attempt":value["delivery"]["attempt"]})
    asyncio.run(run())


def crash_test(root):
    ctx=mp.get_context("spawn"); results=[]
    for crash in (True,False):
        read,write=ctx.Pipe(duplex=False)
        child=ctx.Process(target=crash_worker,args=(root,write,crash));child.start();write.close()
        try:
            assert read.poll(30),"worker timed out"
            results.append(read.recv())
            child.join(20);assert child.exitcode==(17 if crash else 0)
        finally:
            read.close()
            if child.is_alive(): child.kill();child.join()
        if crash: time.sleep(1.1)
    assert results[0]["id"]==results[1]["id"] and results[0]["attempt"]==1 and results[1]["attempt"]==2
    return {"crashed_attempt":1,"redelivered_attempt":2,"same_task":True}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks",type=int,default=1000)
    parser.add_argument("--workers",type=int,nargs="+",default=[1,4,8])
    parser.add_argument("--payload-bytes",type=int,default=4096)
    parser.add_argument("--source-bytes",type=int,default=SOURCE_BYTES)
    parser.add_argument("--postgres", action="store_true", help="migrate to a fresh test PostgreSQL schema")
    parser.add_argument("--redis-wakeup", action="store_true", help="run a real Redis Streams relay during PostgreSQL load")
    args=parser.parse_args()
    if args.redis_wakeup and not args.postgres:
        parser.error("Redis wakeup requires --postgres")
    if args.postgres:
        from nginx_qa.postgres_registry import SCHEMA_ENV
        if not os.environ.get(POSTGRES_ENV) or not os.environ.get(SCHEMA_ENV):
            parser.error("configure dedicated PostgreSQL test DSN and schema")
        os.environ.pop(REGISTRY_ENV, None)
    if args.tasks<1 or min(args.workers)<1 or max(args.workers)>PROJECTS or args.payload_bytes<1:
        parser.error("invalid work size")
    with tempfile.TemporaryDirectory(prefix="nginx-qa-434mb-") as directory:
        root=Path(directory); source=root/"port_git_map.json"; db=root/"registry.sqlite"
        make_registry(source,args.source_bytes)
        start=time.perf_counter();migration=migrate(root,db,activate=True)
        if args.postgres:
            from tools.migrate_registry_postgres import migrate as migrate_pg
            copied=migrate_pg(root, db, os.environ[POSTGRES_ENV], os.environ[SCHEMA_ENV])
            assert copied["activated"]
        info = {"backend":"postgres+redis" if args.redis_wakeup else "postgres" if args.postgres else "sqlite",
                "source_bytes":source.stat().st_size,"projects":PROJECTS,
                "migration_s":round(time.perf_counter()-start,3),"sqlite_bytes":db.stat().st_size}
        registry = benchmark_store(root)
        if args.postgres:
            with registry.transaction() as con:
                info["postgres_relation_bytes"] = int(con.execute("""SELECT COALESCE(SUM(pg_total_relation_size(c.oid)),0)
                    FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
                    WHERE n.nspname=? AND c.relkind='r'""", (registry.schema,)).fetchone()[0])
        print(json.dumps(info),flush=True)
        stop, errors, sent = threading.Event(), [], [0]
        relay = None
        if args.redis_wakeup:
            from nginx_qa.redis_wakeup import URL_ENV, client, relay_once, stream_key
            redis = client(os.environ[URL_ENV])
            def publish():
                try:
                    while not stop.is_set():
                        sent[0] += relay_once(registry, redis)
                        stop.wait(0.1)
                except Exception as exc:
                    errors.append(type(exc).__name__)
            relay = threading.Thread(target=publish, daemon=True)
            relay.start()
        try:
            for n in args.workers:
                print(json.dumps(run_phase(root,n,args.tasks,args.payload_bytes)),flush=True)
            print(json.dumps(crash_test(root)),flush=True)
        finally:
            if relay:
                stop.set()
                relay.join(10)
                assert not relay.is_alive() and not errors, errors
                sent[0] += relay_once(registry, redis)
                assert sent[0]>0 and redis.xlen(stream_key(registry,"work"))>0
                print(json.dumps({"redis_wake_signals":sent[0],"redis_stream_entries":redis.xlen(stream_key(registry,"work"))}),flush=True)
                redis.close()
        with source.open("rb") as f:
            digest=hashlib.file_digest(f,"sha256").hexdigest()
        assert digest==migration["source_sha256"][0]
        with benchmark_store(root).transaction() as con:
            integrity="verified_row_copy_and_queue_invariants" if args.postgres else con.execute("PRAGMA integrity_check").fetchone()[0]
            queue_count=RuntimeStore.queue_count_in(con,("work",))
        assert integrity in {"ok","verified_row_copy_and_queue_invariants"} and queue_count==0
        print(json.dumps({"integrity":integrity,"source_unchanged":True,"remaining":queue_count}),flush=True)


if __name__=="__main__":
    main()
