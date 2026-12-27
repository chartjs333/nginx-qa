"""Bounded service/domain metrics, without host Docker socket or task bodies."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import re
import time
from urllib.request import urlopen

from nginx_qa.redis_wakeup import URL_ENV, client
from nginx_qa.runtime_sqlite import QUEUE_NAMES
from nginx_qa.transactional_registry import POSTGRES_ENV
from server_admin import SCHEMA


def collect():
    """Each probe reports its own availability; Redis failure is not SQL failure."""
    lines = []
    authority = None

    def emit(name, value, label=""):
        lines.append(f"nginxqa_{name}{label} {value}")

    try:
        import psycopg
        with psycopg.connect(os.environ[POSTGRES_ENV], connect_timeout=2,
                             options="-c statement_timeout=2000 -c lock_timeout=1000") as con:
            con.execute("SET TRANSACTION READ ONLY")
            con.execute(f'SET LOCAL search_path TO "{SCHEMA}", pg_catalog')
            authority = con.execute("SELECT value FROM authority WHERE key='postgres_authority_id'").fetchone()[0]
            size, connections = con.execute(
                "SELECT pg_database_size(current_database()), numbackends FROM pg_stat_database WHERE datname=current_database()"
            ).fetchone()
            counters = dict(con.execute("SELECT queue,item_count FROM runtime_queue_counters"))
            pending = con.execute("SELECT count(*) FROM runtime_wake_outbox").fetchone()[0]
            emit("postgres_database_bytes", size)
            emit("postgres_connections", connections)
            emit("wakeup_pending", pending)
            for name in QUEUE_NAMES:
                emit("queue_items", counters.get(name, 0), '{queue="' + name + '"}')
        emit("postgres_up", 1)
    except Exception:
        emit("postgres_up", 0)

    try:
        r = client(os.environ[URL_ENV])
        try:
            r.ping()
            emit("redis_memory_bytes", r.info("memory")["used_memory"])
            if authority:
                # The stream keys contain only the public authority UUID and queue name.
                pipe = r.pipeline(transaction=False)
                for queue in QUEUE_NAMES:
                    pipe.xlen(f"nginx-qa:{authority}:wake:{queue}")
                emit("redis_wakeup_entries", sum(pipe.execute()))
        finally:
            r.close()
        emit("redis_up", 1)
    except Exception:
        emit("redis_up", 0)

    start = time.monotonic()
    try:
        with urlopen("http://nginx:8025/queues?limit=1", timeout=2) as response:
            if response.status != 200:
                raise RuntimeError("API unhealthy")
        emit("http_up", 1)
    except Exception:
        emit("http_up", 0)
    emit("http_probe_seconds", round(time.monotonic() - start, 4))

    try:
        with urlopen("http://nginx:8081/nginx-status", timeout=2) as response:
            data = response.read(2048).decode("ascii")
        active = int(re.search(r"Active connections:\s+(\d+)", data).group(1))
        requests = int(re.search(r"server accepts handled requests\s+\d+\s+\d+\s+(\d+)", data).group(1))
        emit("nginx_connections", active)
        emit("nginx_requests_total", requests)
        emit("nginx_up", 1)
    except Exception:
        emit("nginx_up", 0)
    try:
        from nginx_qa.native_supervisor import request
        supervisor = request("status")
        emit("supervisor_up", 1)
        emit("supervisor_job_active", int(supervisor["phase"] in ("pending", "running")))
        emit("supervisor_job_failed", int(supervisor["phase"] == "failed"))
        for field in ("attempts", "memory_limit_bytes", "memory_current_bytes",
                      "cpu_quota_us", "cpu_period_us", "pids_limit"):
            value = supervisor.get(field)
            if isinstance(value, int) and value >= 0:
                emit("supervisor_" + field, value)
    except Exception:
        emit("supervisor_up", 0)
    try:
        from nginx_qa.native_managed_pool import NativeManagedProcessAdapter
        pool = NativeManagedProcessAdapter(timeout=2).pool_status()
        emit("pool_up", 1)
        for slot in pool["slots"]:
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", slot["slot"]):
                continue
            label = '{slot="' + slot["slot"] + '"}'
            emit("pool_executor_up", int(slot["reachable"]), label)
            emit("pool_executor_available", int(slot["available"]), label)
            for field in ("memory_limit_bytes", "cpu_quota_us", "cpu_period_us", "pids_limit"):
                if isinstance(slot.get(field), int):
                    emit("pool_executor_" + field, slot[field], label)
    except Exception:
        emit("pool_up", 0)
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        content = collect().encode("ascii")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def log_message(self, format, *args):
        pass


def serve(_root):
    ThreadingHTTPServer(("0.0.0.0", 9100), Handler).serve_forever()
