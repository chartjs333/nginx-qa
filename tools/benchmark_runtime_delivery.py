"""Reproducible, synthetic SQLite v3 load test; never opens a deployment DB.

Run: python -m tools.benchmark_runtime_delivery --tasks 4000 --workers 1 4 8
Rates measure the storage transaction path, not HTTP, Git, or external effects.
"""
from __future__ import annotations
import argparse
import json
import multiprocessing as mp
from pathlib import Path
import tempfile
import time
import traceback

from nginx_qa.runtime_sqlite import RuntimeStore
from nginx_qa.transactional_registry import RegistryStore
from tools.migrate_registry_sqlite import migrate
from tools.benchmark_memory import (
    SAMPLE_INTERVAL_SECONDS, WorkerRssSampler, collect_with_memory_sampling, mib, peak_rss_bytes,
)
import main


def make_event(queue, item, kind="get_event"):
    return main.runtime_event(main.QUEUE_DEFINITIONS[queue][kind], queue, item["message"],
                              {"queue_item_id":item["id"]}, {})


def worker(db, index, workers, count, size, mode, ready, go, out, release):
    try:
        store=RuntimeStore(RegistryStore(db))
        ready.put(index)
        if not go.wait(60):
            raise TimeoutError("benchmark start")
        latencies=[]
        if mode=="produce":
            for i in range(index,count,workers):
                start=time.perf_counter()
                item={"id":f"task-{i}", "queued_at":"2026-01-01T00:00:00+00:00",
                      "message":"x"*size, "metadata":{}}
                store.enqueue_event("work",item,make_event("work",item,"post_event"))
                latencies.append((time.perf_counter()-start)*1000)
        else:
            while True:
                start=time.perf_counter()
                result=store.take_event(("work",),{},make_event,lease_seconds=120)
                if result is None:
                    break
                _,item,_,_,delivery=result
                assert delivery["attempt"]==1
                assert store.settle_delivery(item["id"],delivery["receipt"],"ack")["status"]=="acked"
                latencies.append((time.perf_counter()-start)*1000)
        out.put({"n":len(latencies),"latencies":latencies,"peak_rss_bytes":peak_rss_bytes()})
        if not release.wait(240):
            raise TimeoutError("benchmark finish barrier")
    except BaseException:
        out.put({"error":traceback.format_exc()})
        raise


def run_phase(db, workers, count, size, mode):
    ctx=mp.get_context("spawn")
    ready,out,go,release=ctx.Queue(),ctx.Queue(),ctx.Event(),ctx.Event()
    children=[ctx.Process(target=worker,args=(db,i,workers,count,size,mode,ready,go,out,release)) for i in range(workers)]
    try:
        for child in children: child.start()
        sampler = WorkerRssSampler([child.pid for child in children])
        collect_with_memory_sampling(ready, workers, 60, sampler)
        aggregate_ready = sampler.sample()
        start=time.perf_counter()
        go.set()
        results=collect_with_memory_sampling(out, workers, 180, sampler, result_queue=True)
        elapsed=time.perf_counter()-start
        release.set()
        for child in children:
            child.join(10)
            assert child.exitcode==0, results
        numbers=sorted(x for r in results for x in r["latencies"])
        def percentile(p):
            return round(numbers[min(len(numbers)-1,int(p*len(numbers)))],3)
        assert len(numbers)==count, results
        return {"tasks":len(numbers),"elapsed_s":round(elapsed,3),"tasks_per_s":round(count/elapsed,1),
                "p50_ms":percentile(.50),"p95_ms":percentile(.95),"p99_ms":percentile(.99),
                "max_worker_peak_rss_mib":mib(max(r["peak_rss_bytes"] for r in results)),
                "sum_worker_peak_rss_mib":mib(sum(r["peak_rss_bytes"] for r in results)),
                "peak_aggregate_worker_rss_mib":mib(sampler.peak_bytes),
                "aggregate_ready_worker_rss_mib":mib(aggregate_ready),
                "rss_sample_count":sampler.samples,
                "rss_sample_interval_ms":SAMPLE_INTERVAL_SECONDS*1000}
    finally:
        release.set()
        for child in children:
            if child.is_alive(): child.kill();child.join()


def run(workers, count, size):
    with tempfile.TemporaryDirectory(prefix="nginx-qa-delivery-bench-") as directory:
        root=Path(directory); db=root/"registry.sqlite"
        (root/"port_git_map.json").write_text('{"projects":{}}',encoding="utf-8")
        migrate(root,db,activate=True)
        produce=run_phase(db,workers,count,size,"produce")
        store=RegistryStore(db)
        assert RuntimeStore(store).queue_count(("work",))==count
        consume=run_phase(db,workers,count,size,"consume")
        with store.transaction() as con:
            total,unique,acked=con.execute("""SELECT count(*),count(DISTINCT item_id),
                                                sum(status='acked') FROM runtime_delivery_receipts""").fetchone()
            remaining=RuntimeStore.queue_count_in(con,("work",))
            integrity=con.execute("PRAGMA integrity_check").fetchone()[0]
        assert (total,unique,acked,remaining,integrity)==(count,count,count,0,"ok")
        return {"workers":workers,"payload_bytes":size,"produce":produce,"claim_and_ack":consume,
                "acked":acked,"unique":unique,"remaining":remaining,"integrity":integrity}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks",type=int,default=4000)
    parser.add_argument("--workers",type=int,nargs="+",default=[1,4,8])
    parser.add_argument("--payload-bytes",type=int,default=4096)
    args=parser.parse_args()
    if args.tasks<1 or args.payload_bytes<1 or min(args.workers)<1:
        parser.error("positive values required")
    for n in args.workers:
        print(json.dumps(run(n,args.tasks,args.payload_bytes)),flush=True)
