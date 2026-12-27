# Managed Runtime Schema v3: native cutover

This is a **single-host Server Edition** cutover for validated v2 managed
sprints. It is not an in-place reinterpretation of the Python host runtime.
The old v2 schema, host endpoints and supervisor are not made to understand
native container PIDs. The v3 controller is a separate service that owns
migration metadata and dispatches fixed typed intents to the C++ pool.

## Durable data and execution boundaries

| Data | Location | Authority |
|---|---|---|
| v3 sprint/assignment/workspace identities and branch leases | managed-v3-state (SQLite WAL, FULL sync) | v3 controller |
| Exact frozen v2 snapshot and original checkpoint records | same private control-plane volume | immutable source audit; not executable |
| Reviewed committed Git objects | managed-artifacts (SHA-256-addressed bundle) | import controller |
| Per-slot placement, incarnation, process receipts | supervisor-pool-state and executor state volumes | C++ |
| Native repository checkout and in-progress edits | executor-a-work or executor-b-work, generation/unique UID | C++ executor |
| Registry, queues, ACK | PostgreSQL; Redis wakeup only | existing Server Edition |

The JSON schema is `schemas/managed-runtime-state-v3.schema.json`. In
addition to JSON Schema, cross-record validation enforces assignment /
workspace / branch lease and native attempt linkage. Old IDs remain stable
for the project, sprint, assignment, workspace and branch lease. A **new**
generation ID, process ID and isolated loopback port are used for every
migrated attempt. Active write-branch leases are unique in SQLite by mirror
identity and case-folded branch. Lifecycle checkpoints from C++ are copied
to the controller by sequence as observed, separately from the intact
legacy ledger (the coordinator retains its bounded latest-64 window).

The C++ executor opens only the requested bundle by SHA-256 through a
root-owned `0770 root:10001` gate mounted read-only in both slots. The
controller has group write permission. Worker UID/GID (11000+) cannot
traverse that directory, the private control DB, or other generations.
The child receives one open file descriptor, verifies the bundle hash,
clones offline as its unprivileged UID, checks out the exact branch and
commit, removes the clone's remote, then launches the allowlisted job.
Git staging and job execution count toward the same cgroup budget and
startup/wall deadline. Existing descendant Git commits and dirty work in
the isolated repo survive retries; the branch and initial commit ancestry
must still match. No remote credentials, old Git config, hooks, .git
worktree admin directory, host PIDs, host port leases, or old environment
are passed to the worker. No Docker socket or host network is added.

## Prepare the legacy source (mandatory)

1. Back up the legacy SQLite database and all managed Git worktrees. Stop
   **all** legacy service processes, background agents and Git writers.
   Drain/stop legacy managed processes with the old supervisor and ensure
   all its port leases are released. Do not restart the old installation.
2. Review the tracked repository content **and history** for embedded
   secrets. A Git bundle contains reachable committed objects, not just
   the current tree; this is not a universal secret scanner. Remove or
   rotate any committed credentials before export. Dirty, ignored or
   untracked files and submodules are refused: commit reviewed content
   or move it safely out first. Missing historical released worktrees
   retain archive references; missing active worktrees fail the cutover.
3. Provision reviewed Linux jobs in the destination's existing
   `deploy/server/supervisor/jobs.tsv`. An optional explicit mapping JSON
   associates old process IDs with allowlisted jobs. Example (use the real
   process ID and exact **redacted** old command from the source):

   ```json
   {
     "old-process-id": {
       "legacy_command": ["C:/reviewed/worker.exe", "run"],
       "job": "reviewed-linux-job",
       "port": 18080,
       "health_path": "/health",
       "startup_seconds": 60
     }
   }
   ```

   The new port must differ from the legacy host lease ports. Native CPU,
   RAM, PID, wall-time and retry ceilings for mapped attempts are taken
   from their frozen policy (subject to the existing allowlist). If both
   slots exceed those ceilings, configure a smaller compatible slot.
   A mapping for a secret-bearing environment is rejected; use an
   unmapped import and explicitly provision a new job afterward.
   The file may be `{}` if no running job should be recreated.

Run **on the legacy machine** with the new code and dependencies:

```sh
python -m nginx_qa.managed_runtime_v3 export \
  --database /absolute/path/to/managed-import.sqlite3 \
  --output /absolute/path/to/migration-package \
  --job-map /absolute/path/to/reviewed-jobs.json \
  --writers-stopped --git-history-reviewed
```

The exporter validates project control/activation fences, the v2 runtime
schema, normalized process/port/branch ownership, actual Git roots, clean
worktrees and commit ancestry. It streams historical checkpoint records
from their ledger, verifies sequence and original digest, and creates a
manifest of hashed records. It atomically fences the source database with
persistent SQLite triggers blocking old control/process/branch/checkpoint
mutations **before** publishing the package READY marker. Old binaries
cannot bypass these database triggers; they can still mutate the filesystem
outside SQLite, which is why stopping all old writers is mandatory. If
export fails before the fence, there is no cutover. If a crash occurs
after fencing, keep the private staging directory and source backup;
do not remove the fence blindly or restart the old installation. Recover
the exact fenced manifest/package offline before importing. Pre-v2 states
must first be upgraded using the legacy v2 upgrade path.

The package is **private**: historical snapshots may include historical
PID/port receipts and redacted references or sensitive application data.
Only Git bundles move into the executor artifact gate. Do not commit
migration packages to Git, expose them via HTTP, or give them to a worker.

## Import into one Server Edition destination

Build/start Server Edition as usual. Allow the controller UID 10001 to
read the transferred package privately (e.g. appropriate ACLs); never
mount the package directly into executor-a/b.

```sh
docker compose --env-file .env.server -f compose.server.yaml \
  run --rm --no-deps -v /absolute/path/to/migration-package:/import:ro \
  managed-v3 import --source /import
```

Repeated imports of the exact package are no-ops. Duplicate active project
or branch writers, corrupt records, invalid schemas or missing bundles
abort the entire SQLite transaction. Unreferenced staged bundles left by
an aborted import are not executable and can be cleaned offline after
checking all references. Independent installations must not both import
the same source cutover: the branch lease and placement guarantees are
single-host, not distributed.

The singleton controller automatically dispatches the approved mapped
attempts in batches. If the two slots are busy, the attempt remains
prepared, and a lost reply is reconciled against the same generation.
A known generation missing from native durable state becomes uncertain;
it is not silently recreated. The controller never creates extra
containers.

Agent-only/unmapped active assignments remain `awaiting_job`; completed
assignments remain historical. They preserve their identity/worktree/lease
without starting a process. To provision a fresh reviewed job later,
create a JSON policy (same fields as the previous pool's resource
policy, but no project/process IDs or artifact paths):

```json
{
  "job": "reviewed-linux-job",
  "cpu_percent": 50,
  "memory_bytes": 268435456,
  "process_count": 32,
  "wall_time_seconds": 600,
  "max_attempts": 3,
  "port": 18080,
  "health_path": "/health",
  "startup_seconds": 60,
  "backoff_seconds": 5
}
```

```sh
docker compose --env-file .env.server -f compose.server.yaml \
  run --rm --no-deps -v /absolute/path/to/policy.json:/policy.json:ro \
  managed-v3 enqueue PROJECT SPRINT ASSIGNMENT --policy /policy.json

docker compose --env-file .env.server -f compose.server.yaml \
  exec managed-v3 python -m nginx_qa.managed_runtime_v3 status PROJECT SPRINT

docker compose --env-file .env.server -f compose.server.yaml \
  exec managed-v3 python -m nginx_qa.managed_runtime_v3 checkpoints PROJECT SPRINT --after 0 --limit 100
```

Use the existing authenticated native pool API to inspect/stop a
generation. Only the cutover controller may supply Git artifacts; public
pool prepare requests cannot specify one. The migrated lease is retained
rather than released just because a native process exited.

## Qualification and current scope

The regression checks exact Git branch/commit, source fencing,
idempotent import, original checkpoint content, tamper rejection,
host capability exclusion, and Git stage/retry through the actual C++
implementation. The Docker CI qualification adds two genuine legacy
prepared-then-terminal host attempts, migrates them to independently
limited slots, verifies health, and kills/restarts an executor.

The v3 packages and local runtime volumes are **not** covered by the
portable PostgreSQL registry backup. Back up the v3 control state, input
artifacts and all paired native placement/executor state/work volumes
offline together; never restore one of those volumes independently and
resume a possibly live generation. Preserve the original archived source
until migration is verified.

This cutover migrates **execution** and the domain lineage. It does not
retrofit the old Python v2 review/rework/integration HTTP state machine to
v3. Its historical domain records/integration workspace references remain
in the private archive; automatically accepting Git results, publishing
branches to external remotes, running new review/rework transitions, and
migrating live host processes remain outside this release. In particular,
a healthy or completed native process is not proof that a sprint's
business result is accepted. Multi-host failover is not qualified.
