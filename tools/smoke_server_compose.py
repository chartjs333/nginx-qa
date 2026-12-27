"""Actual HTTP qualification through NGINX, not an in-process ASGI mock."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import statistics
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ACK = "/api/v1/queue-deliveries/ack"


def request(base, path, expected=200, payload=None, decode=True):
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(base + path, data=data, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=45) as response:
            status, raw = response.status, response.read()
    except HTTPError as error:
        status, raw = error.code, error.read()
    if status != expected:
        raise AssertionError(f"{path}: expected {expected}, got {status}: {raw[:400]!r}")
    return json.loads(raw) if decode else raw


def claim(base, phone, receiver="9995"):
    return request(base, f"/worker/all/{phone}?to_phone={receiver}&lease_seconds=120")


def ack(base, task):
    return request(base, ACK, payload={"id": task["id"], "receipt": task["delivery"]["receipt"]})


def enqueue(base, phone, message, receiver="9995"):
    return request(base, f"/worker/all/{phone}", 201,
                   {"message": message, "from_phone": "9994", "to_phone": receiver})


def check_import(base):
    imported = claim(base, "9996")
    assert imported["id"] == "imported-task" and imported["message"] == "legacy task"
    assert imported["delivery"]["attempt"] == 1
    ack(base, imported)
    tasks = request(base, "/scheduled-tasks?limit=10")
    assert any(item["id"] == "imported-scheduled" for item in tasks["tasks"])
    history = request(base, "/history?limit=100&date_from=2025-01-01&date_to=2025-01-02")
    assert "imported-history" in json.dumps(history)
    request(base, "/internal/metrics", 404, decode=False)
    print("Imported legacy queue, scheduled task and history verified through HTTP")


def load(base, tasks, concurrency):
    started = time.perf_counter()

    def worker(index):
        # Separate unmapped conversations; no real external Git calls.
        phone = str(9100 + index % 800)
        receiver = str(1000 + index)
        message = f"server-load-{index}:" + "x" * 4096
        begin = time.perf_counter()
        posted = enqueue(base, phone, message, receiver)
        task = claim(base, phone, receiver)
        assert task["id"] == posted["id"] and task["message"] == message
        assert task["delivery"]["attempt"] == 1
        settled = ack(base, task)
        assert settled["status"] == "acked"
        return task["id"], (time.perf_counter() - begin) * 1000

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        results = list(executor.map(worker, range(tasks)))
    elapsed = time.perf_counter() - started
    ids, latencies = zip(*results)
    assert len(set(ids)) == tasks
    assert request(base, "/queues?queue=worker-all&limit=1")["queues"]["worker-all"] == 0
    p95 = sorted(latencies)[max(0, (95 * len(latencies) + 99)//100 - 1)]
    print(json.dumps({"tasks": tasks, "concurrency": concurrency,
                      "tasks_per_second": round(tasks/elapsed, 2),
                      "p50_ms": round(statistics.median(latencies), 2),
                      "p95_ms": round(p95, 2), "duplicates": 0, "unacknowledged": 0}))


def backup_seed(base, state):
    result = enqueue(base, "9993", "survives backup and restore")
    state.write_text(json.dumps({"id": result["id"]}), encoding="utf-8")


def backup_verify(base, state):
    expected = json.loads(state.read_text(encoding="utf-8"))
    task = claim(base, "9993")
    assert task["id"] == expected["id"] and task["message"] == "survives backup and restore"
    ack(base, task)
    request(base, "/worker/all/9993?to_phone=9995&lease_seconds=1", 404)
    assert request(base, "/queues?queue=worker-all&limit=1")["queues"]["worker-all"] == 0
    tasks = request(base, "/scheduled-tasks?limit=10")
    assert any(item["id"] == "imported-scheduled" for item in tasks["tasks"])
    print("PostgreSQL backup restored to a fresh volume; pending task, schedule and ACK verified")


def make_fixture(root):
    from tools.benchmark_registry_ack import make_registry, SOURCE_BYTES
    root.mkdir(parents=True, exist_ok=False)
    make_registry(root / "port_git_map.json", SOURCE_BYTES)
    runtime = root / "runtime_state"
    (runtime / "queues").mkdir(parents=True)
    (runtime / "queues" / "worker-all.json").write_text(json.dumps({
        "schema_version": 1, "queue": "worker-all", "items": [{
            "id": "imported-task", "queued_at": "2025-01-01T00:00:00Z", "message": "legacy task",
            "metadata": {"conversation_phone": "9996", "from_phone": "9994", "to_phone": "9995"},
        }],
    }))
    (runtime / "scheduled_tasks.json").write_text(json.dumps({
        "schema_version": 1, "tasks": [{"id": "imported-scheduled", "queue": "work",
            "schedule_mode": "delay", "message": "not due", "metadata": {},
            "created_at": "2025-01-01T00:00:00Z", "due_at": "2099-01-01T00:00:00Z"}],
    }))
    (root / "conversation_log.jsonl").write_text(json.dumps({
        "id": "imported-history", "timestamp": "2025-01-01T00:00:00Z",
        "event": "queued_to_worker_all", "queue": "worker-all",
        "message": "legacy history", "metadata": {},
    }) + "\n")
    print(f"Generated {SOURCE_BYTES} bytes and independent runtime sources")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["fixture", "import", "load", "backup-seed", "backup-verify"])
    parser.add_argument("--url", default="http://127.0.0.1:8025")
    parser.add_argument("--state", type=Path)
    parser.add_argument("--tasks", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=8)
    args = parser.parse_args()
    if args.phase == "fixture":
        make_fixture(args.state)
    elif args.phase == "import":
        check_import(args.url)
    elif args.phase == "load":
        load(args.url, args.tasks, args.concurrency)
    elif args.phase == "backup-seed":
        backup_seed(args.url, args.state)
    else:
        backup_verify(args.url, args.state)
