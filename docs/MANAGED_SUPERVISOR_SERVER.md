# Native Managed Process Supervisor — Server Edition

For independent concurrent project/assignment execution, see the new
[native managed executor pool](MANAGED_POOL_SERVER.md). This page describes
the backward-compatible single executor with its original API.

The dedicated C++17 Linux service is an **execution authority for explicitly
registered, trusted local programs**. The Python API replicas do not fork these
programs or keep their state in memory. PostgreSQL remains the application
registry/queue authority; Redis remains a wake-up optimization. The native
service has its own small durable desired-state journal.

## Deployment

Use a Linux Docker Engine, or Docker Desktop running Linux containers, with
cgroup **v2**, CPU/memory/PID controllers and swap accounting. The service refuses
to accept commands unless the kernel exposes finite limits no larger than the
configured budgets and zero additional swap. Other registry services can still
operate if the native service fails; the full Compose health check reports it.

Default budgets (change in `.env.server`, then recreate the supervisor):

| Variable | Default | Meaning |
|---|---:|---|
| `NGINX_QA_SUPERVISOR_CPUS` | 0.5 | Half of one CPU core in aggregate |
| `NGINX_QA_SUPERVISOR_MEMORY_BYTES` | 268435456 | 256 MiB combined daemon/job memory |
| `NGINX_QA_SUPERVISOR_PIDS` | 64 | Maximum tasks/threads in the cgroup |

Docker sets `cpus`, `mem_limit`, `memswap_limit` (equal to RAM), and `pids_limit`.
Unlike RLIMIT_CPU (total CPU time) and RLIMIT_AS (per-process address space),
the limits cover **all descendants**. A CPU-intensive job is throttled; exceeding
the hard memory limit can trigger the kernel OOM killer. The cap includes the
supervisor, filesystem cache charged to the cgroup, and other processes in
the container, so it is not a guarantee of that much heap memory for the job.

One managed job tree runs at a time. This is intentional: no shared workspace
or PID namespace across independent jobs, no Docker socket, no privileged
container, no host PID namespace, no network, and no database/Redis credentials
in the executor. Do not use `--scale supervisor=2` with the same volumes.
Independent quota classes and placement are now available in the separate
[native executor pool](MANAGED_POOL_SERVER.md). Multi-host placement is not implemented.

## Register a trusted program

Place a Linux executable (or a trusted executable script with a shebang) and
its read-only dependencies under `deploy/server/supervisor/jobs/`. This
directory and `jobs.tsv` are mounted read-only. Deployment executables are
ignored by Git. The manifest is empty by default.

Add one line to `deploy/server/supervisor/jobs.tsv`, using **literal TAB**
separators, not spaces:

```text
qa-worker    3    /jobs/my-worker    --mode    check
```

Fields: job ID (letters, numbers, underscore, hyphen); maximum launch attempts
(1–10, **including** the initial launch); absolute executable within `/jobs`;
zero or more literal arguments. The supervisor never expands a shell command
and rejects executable paths escaping the trusted mount. Only IDs registered
in this manifest can be started. Do not put secrets in manifest arguments.
The executor image contains Debian's basic runtime; if an application needs a
language runtime or libraries, extend the supervisor image deliberately.

Stop the active job and verify that its status is terminal **and PID is zero**
before changing the manifest/program/limits. Then recreate the supervisor:

```sh
docker compose --env-file .env.server -f compose.server.yaml up -d --build --force-recreate supervisor
```

Treat the job mount as immutable while a generation is active. A changed or
removed manifest row fails closed on recovery; executable bytes are not
content-addressed. The C++ service runs as container PID 1, as root with only
SETUID, SETGID, KILL and CHOWN capabilities; workers run as UID/GID 10002 with
no inherited credentials, no extra capabilities and no-new-privileges. They
have a dedicated persistent `/work` and bounded `/tmp`, and cannot access the
root-owned state or control socket. Output goes to rotated Docker logs.
This is not a general hostile-code sandbox: provision only reviewed
executables, and separately bound the work volume's disk usage.

## Operator control

Docker operators can always use the local CLI:

```sh
docker compose --env-file .env.server -f compose.server.yaml exec supervisor managed-supervisor --ctl status
docker compose --env-file .env.server -f compose.server.yaml exec supervisor managed-supervisor --ctl start qa-worker run-001 -
docker compose --env-file .env.server -f compose.server.yaml exec supervisor managed-supervisor --ctl stop run-001
```

`start JOB GENERATION PREVIOUS` is a compare-and-set operation. Use a **new
unique generation ID** (e.g. UUID) for every new logical run, and the current
status's generation as PREVIOUS (`-` only on a fresh volume). Retrying the
same generation is idempotent even after completion; stale requests cannot
replace the newer generation. A different active generation returns busy.
`stop GENERATION` never stops a newer run.

The Server Edition API exposes the same operations through both app replicas
and NGINX. The API is disabled without a separate
`NGINX_QA_SUPERVISOR_TOKEN` of at least 32 characters. New environment files
generate one. Existing installations may add one and recreate the app.
Do not expose the raw server to the Internet; a reviewed TLS gateway is required
for remote operation. Never include the token in logs or job arguments.

| Method/path | JSON body |
|---|---|
| GET /api/v1/managed-supervisor/status | none |
| POST /api/v1/managed-supervisor/start | `{"job":"qa-worker","generation":"run-001","previous":"-"}` |
| POST /api/v1/managed-supervisor/stop | `{"generation":"run-001"}` |

Supply `Authorization: Bearer <token>`. HTTP 202 acknowledges the durable
desired state, not successful execution or quiescence. After an uncertain
response (503/timeout), query status and retry **the same** request rather
than generate a new ID. Use status to distinguish pending, running, stopped,
completed or failed; a PID is namespace-local and must not be used externally.

## Crash/restart semantics

1. The C++ service holds a singleton lock and writes desired state with file
   fsync, atomic rename and directory fsync before acknowledging a start/stop.
2. It durably increments the attempt counter before fork/exec.
3. A failed exit or an interrupted run is retried with bounded backoff.
   A successful exit completes the generation. Exhausted attempts remain
   failed until a new explicitly authorized generation is requested.
4. After every job exit or explicit stop the supervisor exits its PID
   namespace; its `unless-stopped` Docker policy restarts it. The kernel
   destroys **all** previous processes, including descendants that created a
   separate session. No old saved PID is ever signalled in a fresh namespace.
5. A killed/OOM-restarted supervisor recovers desired state from the named
   `supervisor-state` volume. A manual `docker compose stop supervisor`
   pauses the service; the next `up` resumes an outstanding intent. For a
   permanent stop, issue the job stop command first. Maximum attempts are
   consumed by interrupted launches too (including planned container restarts).

This is at-least-once **execution**, not exactly-once external effects: programs
must safely resume or deduplicate their own work. A lost container response
does not mean a command was rejected. An unrecoverable state/manifest or
unavailable kernel controller makes the native service unhealthy rather than
silently removing limits.

## Monitoring and backup

The singleton metrics exporter collects `nginxqa_supervisor_up`,
`nginxqa_supervisor_job_active`, `nginxqa_supervisor_job_failed`,
`nginxqa_supervisor_attempts`, CPU quota/period, PID cap, RAM limit/current.
The memory figure is cgroup-wide accounting, not the daemon's RSS. In Grafana
use the service-health and native supervisor resource panels. Read stdout and
stderr with `docker compose ... logs supervisor`.

The PostgreSQL 434 MB registry import, queue ACKs, SQL backup and restoration
are unchanged. The supervisor's job manifest, `supervisor-state` and
`supervisor-work` are **not** included in that registry backup: their contents
are local to the execution host. A restored registry must not automatically
launch old host jobs. Back up reviewed deployment files and work data offline
separately, after stopping the active generation and supervisor. Do not
indiscriminately copy active process state to another live executor.

## Scope and qualification

The new C++ service is the native execution path for allowlisted Server Edition
jobs. The existing Python `ManagedProcessSupervisor` and its managed sprint
manifests, Git worktree preparation, port reservations, checkpoint/health
contracts, and Windows Job Object implementation remain unchanged. They are
**not** transparently redirected to this service. This avoids claiming a
compatible migration without qualifying those workflow-level contracts. No
managed workspace or Git credentials are exposed to the new service by default.

Linux CI runs the C++/IPC tests and actual Compose qualification with a
synthetic 434,000,000-byte registry: authorized/unauthorized requests,
concurrent starts, stale generations, PID1 hard kill and restart, descendant
cleanup, persisted retry exhaustion, normal completion, aggregate CPU
throttling and aggregate cgroup memory OOM. It also reruns the existing
import, queue/ACK load, monitoring and backup/restore qualification. The
native executable is Linux-specific; Docker Desktop/Windows host and the
legacy managed sprint integration are not qualified by this Linux test.
