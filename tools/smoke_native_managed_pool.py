"""Real Server Edition CI: isolated pool, health/deadline, crash and resource caps."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:8025/api/v1/managed-supervisor/pool"
TOKEN = dict(line.split("=", 1) for line in Path(".env.server").read_text().splitlines()
             if "=" in line)["NGINX_QA_SUPERVISOR_TOKEN"]


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=150).strip()


def compose(*args):
    return docker("compose", *args)


def http(route, data=None, expected=200, authorized=True):
    headers = {"Authorization": "Bearer " + TOKEN} if authorized else {}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + "/" + route, headers=headers,
                                 data=None if data is None else json.dumps(data).encode())
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            code, raw = response.status, response.read()
    except urllib.error.HTTPError as exc:
        code, raw = exc.code, exc.read()
    assert code == expected, (route, code, expected, raw[:500])
    return json.loads(raw)


def status(gen):
    return http("runs/" + gen)


def wait(gen, predicate, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = status(gen)
            if predicate(last):
                return last
        except (urllib.error.URLError, AssertionError, TimeoutError):
            pass
        time.sleep(.25)
    raise AssertionError(f"run {gen} did not converge: {last}")


def idle(slot, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            state = http("status")
            if any(s["slot"] == slot and s["available"] for s in state["slots"]):
                return
        except (urllib.error.URLError, AssertionError, TimeoutError):
            pass
        time.sleep(.25)
    raise AssertionError(f"slot {slot} not available")


def spec(gen, job="pool-escape", *, small=True, assignment=None, wall=120, tries=3, startup=8):
    return {"generation": gen, "project": "project-a" if small else "project-b",
            "sprint": "sprint-1", "assignment": assignment or gen, "process": "process-" + gen,
            "job": job, "cpu_percent": 50 if small else 100,
            "memory_bytes": 268435456 if small else 536870912, "process_count": 32 if small else 64,
            "wall_time_seconds": wall, "max_attempts": tries, "port": 18080,
            "health_path": "/health", "startup_seconds": startup, "backoff_seconds": 1}


def prepare(s):
    return http("prepare", s, 202)


def launch(gen):
    return http("launch", {"generation": gen}, 202)


def healthy(gen, slot=None, attempts=None):
    return wait(gen, lambda r: r["phase"] == "healthy" and
                (slot is None or r["slot"] == slot) and (attempts is None or r["attempts"] == attempts))


def stop(gen, slot):
    http("stop", {"generation": gen}, 202)
    result = wait(gen, lambda r: r["phase"] == "stopped" and r["namespace_pid"] == 0)
    idle(slot)
    return result


def start(s, slot=None, attempts=None):
    prepare(s)
    launch(s["generation"])
    return healthy(s["generation"], slot, attempts)


def cg(service, file):
    return compose("exec", "-T", service, "cat", "/sys/fs/cgroup/" + file)


def counters(service, file):
    return {key: int(value) for key, value in (row.split() for row in cg(service, file).splitlines())}


def force_restart(service):
    container = compose("ps", "-q", service)
    docker("kill", "--signal", "KILL", container)
    compose("up", "-d", "--wait", "--wait-timeout", "120", service)


def main():
    assert os.environ.get("COMPOSE_PROJECT_NAME") == "nginxqa-server-ci", "isolated CI project required"
    http("status", expected=401, authorized=False)
    idle("slot-a")
    idle("slot-b")
    pool = http("status")
    by = {s["slot"]: s for s in pool["slots"]}
    assert by["slot-a"]["memory_limit_bytes"] == 268435456
    assert by["slot-b"]["memory_limit_bytes"] == 536870912
    assert by["slot-a"]["cpu_quota_us"] / by["slot-a"]["cpu_period_us"] == .5
    assert by["slot-b"]["cpu_quota_us"] / by["slot-b"]["cpu_period_us"] == 1
    confs = [json.loads(docker("inspect", compose("ps", "-q", service)))[0]
             for service in ("executor-a", "executor-b")]
    for conf in confs:
        assert conf["HostConfig"]["NetworkMode"] == "none" and not conf["HostConfig"]["Privileged"]
        assert conf["HostConfig"]["Memory"] == conf["HostConfig"]["MemorySwap"]
    mount_names = [{m["Name"] for m in conf["Mounts"] if m["Type"] == "volume"} for conf in confs]
    # Only the immutable, root-gated v3 input volume may be shared. It is
    # read-only in both executors; each process UID cannot traverse the gate.
    shared = mount_names[0] & mount_names[1]
    gates = [{m["Name"] for m in conf["Mounts"] if m["Type"] == "volume" and
              m["Destination"] == "/managed-artifacts" and not m["RW"]} for conf in confs]
    assert len(shared) == 1 and shared == gates[0] == gates[1], (mount_names, gates)

    a, b = spec("pool-a-1"), spec("pool-b-1", small=False)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda _: prepare(a), range(8)))
    assert all(r["generation"] == a["generation"] for r in replies)
    prepare(b)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda _: launch(a["generation"]), range(8)))
    assert all(r["slot"] == "slot-a" for r in replies)
    launch(b["generation"])
    one = healthy(a["generation"], "slot-a", 1)
    two = healthy(b["generation"], "slot-b", 1)
    assert one["port"] == two["port"] == 18080  # same port, separate network namespaces
    assert one["namespace_pid"] > 0 and two["namespace_pid"] > 0

    c = spec("pool-a-2", "pool-isolate")
    prepare(c)
    http("launch", {"generation": c["generation"]}, 429)
    http("prepare", {**a, "generation": "pool-conflict"}, 409)
    http("prepare", {**a, "job": "different"}, 409)
    http("prepare", {**a, "generation": "invalid", "health_path": "//bad"}, 422)

    # Coordinator is not the process parent. Its unclean restart preserves
    # placements and must not cause either job to run twice.
    force_restart("supervisor-pool")
    again_a = healthy(a["generation"], "slot-a", 1)
    again_b = healthy(b["generation"], "slot-b", 1)
    assert again_a["namespace_pid"] == one["namespace_pid"]
    assert again_b["namespace_pid"] == two["namespace_pid"]
    force_restart("executor-a")
    recovered = healthy(a["generation"], "slot-a", 2)
    assert recovered["attempts"] == 2
    assert healthy(b["generation"], "slot-b", 1)["namespace_pid"] == two["namespace_pid"]
    # Worker-owned workspace survives crash, but the next generation gets a
    # different UID and cannot read the old checkpoint.
    old_uid = compose("exec", "-T", "executor-a", "stat", "-c", "%u", "/poolwork/pool-a-1")
    assert int(old_uid) >= 11000
    count = compose("exec", "-T", "--user", f"{old_uid}:{old_uid}", "executor-a",
                    "cat", "/poolwork/pool-a-1/checkpoint")
    assert count == "2", count
    result = stop(a["generation"], "slot-a")
    assert result["checkpoint_sequence"] >= 4
    assert http("runs/" + a["generation"] + "/checkpoints")["sequence"] == result["checkpoint_sequence"]
    assert launch(a["generation"])["phase"] == "stopped"  # replay after terminal
    launch(c["generation"])
    healthy(c["generation"], "slot-a", 1)
    new_uid = compose("exec", "-T", "executor-a", "stat", "-c", "%u", "/poolwork/pool-a-2")
    assert old_uid != new_uid
    assert healthy(b["generation"], "slot-b", 1)["namespace_pid"] == two["namespace_pid"]
    stop(c["generation"], "slot-a")
    stop(b["generation"], "slot-b")
    print("pool: 8 concurrent dispatches, two isolated slots, same port, coordinator/executor crash, "
          "checkpoint resume and UID isolation verified", flush=True)

    # Fail closed for requests smaller than any actual slot.
    low = {**spec("pool-low"), "cpu_percent": 10}
    prepare(low)
    http("launch", {"generation": low["generation"]}, 409)
    http("stop", {"generation": low["generation"]}, 202)
    assert status(low["generation"])["phase"] == "stopped"

    # Native health failure, retry, and wall deadline are not Python timers.
    start(spec("pool-retry", "pool-fail-once", tries=3), "slot-a", 2)
    stop("pool-retry", "slot-a")
    bad = spec("pool-unhealthy", "pool-unhealthy", tries=1, startup=2)
    prepare(bad)
    launch(bad["generation"])
    failed = wait(bad["generation"], lambda r: r["phase"] == "failed")
    assert failed["reason"] == "health_timeout" and failed["attempts"] == 1, failed
    idle("slot-a")
    timed = spec("pool-timeout", wall=6, tries=3, startup=3)
    start(timed, "slot-a", 1)
    timed_out = wait(timed["generation"], lambda r: r["phase"] == "failed")
    assert timed_out["reason"] == "wall_timeout" and timed_out["attempts"] == 1, timed_out
    idle("slot-a")
    print("native health failure, retry from workspace and wall-time fence verified", flush=True)

    ca, cb = spec("pool-cpu-a", "pool-cpu"), spec("pool-cpu-b", "pool-cpu", small=False)
    start(ca, "slot-a", 1)
    start(cb, "slot-b", 1)
    services = ("executor-a", "executor-b")
    t0 = time.monotonic()
    initial = {s: counters(s, "cpu.stat") for s in services}
    time.sleep(6)
    final = {s: counters(s, "cpu.stat") for s in services}
    elapsed = time.monotonic() - t0
    cores = {s: (final[s]["usage_usec"] - initial[s]["usage_usec"]) / (elapsed * 1_000_000)
             for s in services}
    assert .10 <= cores["executor-a"] <= .65, cores
    assert .2 <= cores["executor-b"] <= 1.2, cores
    assert all(final[s]["nr_throttled"] > initial[s]["nr_throttled"] for s in services), (initial, final)
    stop(ca["generation"], "slot-a")
    stop(cb["generation"], "slot-b")
    print(f"pool concurrent CPU usage: {cores}", flush=True)

    ma, mb = spec("pool-ram-a", "pool-ram"), spec("pool-ram-b", "pool-ram", small=False)
    start(ma, "slot-a", 1)
    start(mb, "slot-b", 1)
    deadline = time.monotonic() + 30
    oom_a = oom_b = mem_b = 0
    while time.monotonic() < deadline:
        oom_a = counters("executor-a", "memory.events")["oom_kill"]
        oom_b = counters("executor-b", "memory.events")["oom_kill"]
        mem_b = int(cg("executor-b", "memory.current"))
        if oom_a > 0 and mem_b > 268435456:
            break
        time.sleep(.25)
    assert oom_a > 0 and oom_b == 0 and mem_b > 268435456, (oom_a, oom_b, mem_b)
    healthy(ma["generation"], "slot-a", 1)
    healthy(mb["generation"], "slot-b", 1)
    stop(ma["generation"], "slot-a")
    stop(mb["generation"], "slot-b")
    print(f"independent RAM: A OOM kills={oom_a}, B OOM kills={oom_b}, B current={mem_b}", flush=True)

    report = {"slots": by, "concurrent_start_requests": 8, "same_port_isolation": True,
              "coordinator_crash_recovery": True, "executor_crash_recovery": True,
              "workspace_uid_isolation": True, "native_health_retry_wall_timeout": True,
              "cpu_cores": cores, "ram_oom_a": oom_a, "ram_oom_b": oom_b,
              "ram_b_current_bytes": mem_b}
    Path("managed-pool-qualification.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
