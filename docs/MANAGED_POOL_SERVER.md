# Server Edition: native managed executor pool

For migrating old managed Git worktrees and historical checkpoints, see
[Managed Runtime Schema v3 cutover](MANAGED_RUNTIME_V3.md).

Server Edition includes a dedicated C++ placement and lifecycle authority
(`supervisor-pool`) and two separate Linux executor containers. The old
`supervisor` instance and its single-job API remain as a **compatibility
executor**; it is not a member of the new pool. No Docker socket, host PID
namespace, privileged container, network access, Git credentials or database
credentials are available to pool jobs.

| Slot | CPU default | Memory default | PID default |
|---|---:|---:|---:|
| slot-a / executor-a | 0.5 core | 256 MiB | 32 |
| slot-b / executor-b | 1 core | 512 MiB | 64 |

Configure each independently in `.env.server` using
`NGINX_QA_POOL_A_CPUS`, `NGINX_QA_POOL_A_MEMORY_BYTES`,
`NGINX_QA_POOL_A_PIDS`, and the corresponding `POOL_B` variables.
The requested policy is a **ceiling**: the selected executor's actual
cgroup CPU/RAM/PID limits must be no greater than the request. An unavailable
compatible slot produces HTTP 429; a request with no reachable compatible
executor produces HTTP 409. Smaller quotas than both slots require an
operator to configure a smaller slot. Only one assignment tree per slot runs
at a time. These are static resource classes, not dynamically resized cgroups.

Each slot has an independent cgroup, PID and network namespace, control
socket, durable state volume and workspace volume. A root-owned work-volume marker is bound to the executor-state identity;
an old work volume with a missing/replaced state volume, or a rolled-back UID
counter, fails closed instead of reusing a prior project's UID. The native pool persists
a placement before dispatch; an unconfirmed command is retried **only
against the original executor identity and previous generation**. A failed
executor is not silently replaced by another slot while the old tree's
termination is unproven. An executor-state volume replacement changes its
persistent identity and quarantines the ambiguous placement. This is a
deliberate fail-closed availability tradeoff. Do not scale or duplicate these
services with shared volume names.

## New managed process lifecycle

The Python Server Edition adapter (`nginx_qa/native_managed_pool.py`) only
validates the typed managed descriptor and sends a bounded Unix-socket
command. **C++** owns:

- preparation and immutable project/sprint/assignment/process/generation
  binding, duplicate process-execution rejection;
- placement, capacity checking, generation CAS, retry of a lost dispatch ACK;
- isolated process creation, local port preflight and local HTTP health
  check, startup timeout and continuous health monitoring;
- persistent launch attempt count, bounded backoff and wall-time deadline;
- stop/cancel, process-tree fencing via PID1 namespace exit, and recovery;
- durable per-run lifecycle checkpoints and status reconciliation.

A port belongs to the selected executor's private namespace. It is possible
to use port 18080 simultaneously on slot-a and slot-b. It is **not** published
on the host and must not be looked up in the legacy host PID/port registry.
The worker receives only its managed IDs, local port and generation-specific
working directory in addition to a minimal environment. Health checks accept
a successful HTTP status on the exact loopback path, with no redirects.
A child that terminates before achieving health is a failed attempt. A
previously healthy child's exit code zero completes it. A health failure or
wall-time limit terminates the namespace, and exhausted attempts remain
terminal.

The executor stores its generation-specific workspace in its own work
volume, under a fresh numerical UID/GID (11000–59999; no reuse within that
volume). A subsequent generation cannot read an earlier generation's files,
even if it knows the path. This retains application-created files across
restarts of the same generation. Exhaustion of the finite UID range fails
closed until an operator performs an offline maintenance/reset operation.
Workspace disk usage is not bounded by the RAM cap; impose separate storage
quotas and retention. Only operator-reviewed, preinstalled allowlisted
executables may run. There is no general arbitrary-code or secret transport.

A durable local `supervisor-pool-state` volume stores one compact run file
per generation, an immutable process index, and a **bounded** active slot
index. The coordinator does not load historical runs or the PostgreSQL
registry into RAM. Each run keeps its 64 most recent transition checkpoints
with a monotonic sequence number. These are lifecycle checkpoints, not a
replacement for application execution audit/branch checkpoints. Work volumes
and the native placement state are intentionally excluded from the portable
PostgreSQL backup; restoring a registry must not resurrect host jobs. Back up
local execution data separately with the pool and executors offline, and
never attach the same state volume to multiple authorities.

## Run a job

As before, register the reviewed Linux executable/args in the operator
`deploy/server/supervisor/jobs.tsv` allowlist (literal tab separators).
The pool uses the same read-only job manifest as the compatibility executor.
For example, an entry might use job ID `qa-service`, maximum attempts 3,
and executable `/jobs/qa-service`. The executable must listen on the
`NGINX_QA_MANAGED_PORT` loopback port and serve its health endpoint.

The administrator token from `.env.server` is required for every request:
`Authorization: Bearer <token>`. Use TLS and a reviewed access gateway
before remote operation. The new namespace-aware API is under
`/api/v1/managed-supervisor/pool`.

### Prepare

POST `/prepare` (202 acknowledges the durable intent; it does not spawn):

```json
{
  "generation": "run-123",
  "project": "project-a",
  "sprint": "sprint-1",
  "assignment": "assignment-1",
  "process": "attempt-1",
  "job": "qa-service",
  "cpu_percent": 50,
  "memory_bytes": 268435456,
  "process_count": 32,
  "wall_time_seconds": 600,
  "max_attempts": 3,
  "port": 18080,
  "health_path": "/health",
  "startup_seconds": 15,
  "backoff_seconds": 5
}
```

IDs are stable 1–96 ASCII letters, digits, underscore or hyphen; use distinct
immutable process and generation IDs for a new attempt. Retries of the
identical prepare/launch descriptor are idempotent. Operator job manifests
determine the actual argv; request-supplied argv, paths, environment and
secrets are forbidden. The executor uses the lower of the requested and
manifest maximum attempt counts.

### Launch, inspect and stop

| Method | Path | Body |
|---|---|---|
| GET | /status | none |
| POST | /launch | `{"generation":"run-123"}` |
| GET | /runs/run-123 | none |
| GET | /runs/run-123/checkpoints | none |
| POST | /stop | `{"generation":"run-123"}` |

If the pool is full, the run remains prepared; retry the same launch after a
slot is free. Neither a repeated prepare nor a stopped terminal run relaunches
automatically; use a new explicitly authorized process/generation. If an
executor or response is unavailable, query status and retry the same
generation. The pool reports `uncertain` rather than freeing an ambiguous
slot. HTTP 202 for stop acknowledges intent, not completed process-tree
termination. Verify terminal status and zero namespace PID before
releasing external resources. Do not pass the namespace PID to host OS tools.

The pool's singleton Unix-socket client is also available to authorized Docker
operators: `docker compose ... exec supervisor-pool managed-pool --ctl pool`.

## Existing managed Python workflow migration

The host-oriented `ManagedProcessSupervisor` still owns its Windows Job
Object runtime and v2 host receipts. The new native adapter is a **separate
execution backend**, not a reinterpretation of those host PIDs.

The legacy supervisor now exposes `export_native_attempt(...)`. It loads
the actual frozen process/lease under its existing process action guard,
requires a terminal attempt and released lease, refuses an assignment with
a live process, and requires an explicit approved legacy-command-to-native-job
mapping and approval of an independent workspace. It returns a typed
`ManagedAttempt` with the original project/sprint/assignment, new
process/generation identity and frozen resource/health policy. This can be
fed to the native adapter's `prepare` / `launch_prepared`. No live host
process is adopted, host lease copied, secret resolved, or old worktree
mounted. Fence further legacy scheduling before exporting and starting an
explicit replacement. This is an operator migration path for compatible
**isolated** jobs, not an automatic transition of a live managed sprint.

Remaining compatibility work for full native managed sprint execution:
introduce a versioned backend-aware managed runtime/lease schema and
continuity projection, qualify actual Git-worktree staging/publication and
branch lease handling with isolated workspace volumes, and provision an
authorized managed secret provider if needed. Existing workflow-level
checkpoint history stays in its existing store. Server Edition does not
enable the old host-only managed runtime environment automatically. There
is no multi-host cluster claim.

## Qualification

`tests/test_native_managed_pool.py` checks the actual compiled C++ placement
journal with a test-only simulated worker transport: sticky placement,
crashed coordinator replay, changed executor identity, no-capacity and
different-process/assignment fencing, cancellation and API/legacy export
validation. Linux Compose CI also exercises real sockets/cgroups, both
executors running the same port, independent CPU/RAM pressure, one executor
and coordinator SIGKILL recovery, native health/retry/wall-time enforcement,
persisted workspace data, isolation between generations, and existing
434 MB registry/import/ACK/backup/restore tests. See workflow
`Server Edition Compose qualification`.
