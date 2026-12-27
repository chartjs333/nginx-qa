# Variant C — transactional registry and execution checkpoints

This phase builds on [the native read-index phase](NATIVE_REGISTRY_INDEX.md)
and the transactional checkpoint phase. The opt-in authoritative SQLite
database now also stores legacy runtime queues, scheduled tasks and the
conversation journal. Managed runtime checkpoints remain in their existing
database. This is not a change of production configuration.

## Storage and invariants

- Legacy configuration (`port_git_map.json`), sprint archive
  (`project_sprints.json`) and pending registry (`pending_project_sprints.json`)
  become partitioned SQLite documents. The archive additionally has individual
  sprint rows. Their existing reader/writer entry points retain the same JSON
  interface. Normal application operations read a metadata projection and
  explicitly select the project they need. Full-document readers remain only
  for explicit compatibility/export operations and legacy-mode fallback.
  Scoped writes update selected/new partitions, reject stale document versions
  and refuse to modify an unselected project's metadata as if it were the
  complete project. Archive downloads select a single sprint by ID; archive
  summaries stream compact records without hydrating checkpoint ledgers.
- Checkpoint bodies are canonical content-addressed objects. The active
  representation contains empty checkpoint anchors; ordered references and
  ledger manifests restore the exact logical JSON. Identical records shared
  between active and archived sprints occupy a single object in this database.
  Checkpoint objects and occurrence records cannot be updated/deleted through
  the normal SQL schema. Old references may leave the active document, but
  their immutable occurrence records remain. Missing/inconsistent checkpoint
  objects or manifests raise errors, not a reconstructed or silently empty ledger.
- The legacy checkpoint-on-write rule is preserved; the new checkpoint and
  the corresponding registry document are written together. A failed
  transaction does not publish a new state or checkpoint. Existing application
  locks continue to serialize legacy read-modify-write callers; separate
  legacy API calls that write multiple documents are not one transaction.
  Receipt-only scope mutations can append a checkpoint against the ledger tip
  without loading previous checkpoint bodies. Other selected-project mutations
  needing complete history use the existing complete-project path.
- Managed continuity writes its current sprint and corresponding new
  checkpoint in the same existing SQLite transaction. Existing inline
  checkpoints are transferred lazily on the first opted-in mutation.
  Subsequent mutations compare against the ledger tip rather than copying all
  history. Internal continuity reads and discarded mutation results request
  compact state; public readers default to the complete historical shape.
  The external ledger remains authoritative after removing the feature flag.
- The seven runtime queues are individually hashed ordered rows, with
  indexed routing projections (project, phone, group/agent, request, cycle).
  Runtime schema **v2** makes SQLite the live authority, not a mirror of
  process-local deques. Enqueue allocates a stable monotonic position; FIFO
  rank permits promotion without rewriting subsequent items. Unfiltered
  queue counts are maintained transactionally. Dequeue selects one matching
  row, validates its payload/routing projection, removes it and records its
  delivery event in one `BEGIN IMMEDIATE` transaction. Multi-queue cancellation
  evaluates matching rows individually and publishes all removals and history
  together. Lists select only page keys before reading message payloads.
- Scheduled tasks remain individual indexed rows. No per-task timer or
  dictionary is restored in SQLite mode. Each process has one scheduler loop
  which selects up to 64 eligible task IDs at a time. Delay tasks use UTC
  due-time indexes. A PASS event durably marks matching waiting tasks in the
  same history transaction; tasks scheduled after that event are not eligible
  for that trigger. A competing process rechecks the task inside the writer
  transaction before enqueuing, recording its receipt and journal event, and
  deleting the scheduled row atomically. Cancellation races are serialized.
- Group and sequential identity deliveries join registry/checkpoint writes,
  queue removal, and journal append in the same SQLite transaction. Scope and
  routing validation happens before the row is consumed. A database-adjacent
  dispatch file lock extends the existing group submission barrier to the
  other local processes, including request-ID retries and scope mutations;
  lock ordering is dispatch, config, agents, then SQLite writer. Each process
  owns its own SQLite connections; WAL allows concurrent readers and SQLite
  serializes writers. No distributed lock service is required.
- The conversation JSONL becomes an ordered, indexed history table. Appends,
  exact ID/request lookups, date/context/cycle queries and bounded agent tails
  use SQLite. Existing protected-event deletion rules remain. Complete history
  exports can still return large responses.
- Legacy authority requires both the marker and exact database setting;
  modified legacy source identities, absent database or mismatched marker
  fail closed. No process may write to the legacy registry, queue, scheduled
  task or conversation history files after cutover.

SQLite is a native C storage engine accessed through Python's sqlite3; the
previous C++ scanner is still available for the non-migrated read-index
workflow. This is not a rewrite of the entire runtime in C++ or a multi-host
database.

## Offline migration (copied data only)

1. Stop **all** service processes and other writers. Create and verify separate
   backups of the legacy JSON documents, the runtime state directory,
   conversation_log.jsonl, and any existing registry/managed SQLite databases.
   Perform a rehearsal against an offline copy in its final filesystem
   location. Do not mix old and new binaries on the same authority.
2. Run from the repository root (choose a new absolute SQLite path):

   ```sh
   python -m tools.migrate_registry_sqlite --root /offline/nginx-qa \
     --database /offline/nginx-qa/registry.sqlite --confirm-offline --activate
   ```

   The root must contain `port_git_map.json`. Missing optional history/pending
   registries are initialized with the existing empty semantic documents.
   A new DB is required; the migration will not overwrite one. It strictly
   parses the registry a project at a time, verifies each partition's
   logical round trip, streams and validates each queue and scheduled-task
   record separately, verifies its round trip, and streams JSONL line by line. Malformed nonblank journal
   lines abort the migration rather than silently losing records. Source
   hashes and file identities are checked before/after the transaction.
   The authority marker is created only after verification. Original files remain untouched. Failure leaves an
   unqualified or unactivated DB for diagnosis; never activate it manually.
   Without `--activate`, this is strictly a migration rehearsal with no marker.
   If the transactional registry was already activated by the previous
   phase, use the existing SQLite path and marker instead:

   ```sh
   python -m tools.migrate_registry_sqlite --root /offline/nginx-qa \
     --database /offline/nginx-qa/registry.sqlite --confirm-offline --upgrade-runtime
   ```

   This upgrades the existing database in a transaction, builds metadata
   from its current authoritative partitions and imports only the remaining
   runtime sources. Do not use fresh migration or re-import the now-stale
   legacy registry. Upgrade requires the stopped, backed-up existing deployment
   at its original paths; do not pass `--activate` again.

   **If runtime SQLite was already activated in the immediately preceding
   phase** (authority `runtime_ready=1`, including commit `a7d9e5d`), upgrade
   the existing authoritative DB rather than re-importing the original queue
   JSON, task JSON or JSONL:

   ```sh
   python -m tools.migrate_registry_sqlite --root /offline/nginx-qa \
     --database /offline/nginx-qa/registry.sqlite --confirm-offline --upgrade-paged
   ```

   This builds routing/due-time indexes and stable positions from live SQLite
   rows, preserves committed queue order, task/journal bodies, registry and
   checkpoints, removes obsolete scheduled rows that already have release
   receipts, then installs the reliable delivery schema (`runtime_ready=3`).
   It never reads stale legacy runtime payloads as authoritative data.

   **If the paged runtime is already activated** (authority `runtime_ready=2`,
   including commit `55616e8`), stop ALL processes, back up the current DB,
   and upgrade in place without importing the stale files:

   ```sh
   python -m tools.migrate_registry_sqlite --root /offline/nginx-qa \
     --database /offline/nginx-qa/registry.sqlite --confirm-offline --upgrade-deliveries
   ```

   Fresh migration and `--upgrade-runtime` now produce v3 directly.
   Old workers reject readiness 3; never mix runtime schema versions.
3. Only on the authorized service using those exact paths, set
   `NGINX_QA_REGISTRY_SQLITE=/offline/nginx-qa/registry.sqlite`.
   The marker binds the database to the original source paths and identities.
   Do not copy/move the qualified root afterwards without planning a new
   migration. Enable `NGINX_QA_SQLITE_CHECKPOINTS=1` for the managed DB only
   after a backup and rehearsal. This latter setting affects subsequent
   mutations; it does not eagerly compact all historical managed sprints.
4. Verify catalog, project reads, archived sprint reads, representative
   mutations, SQLite integrity/foreign-key checks, and recovery after process
   interruption. Protect the DB, WAL and SHM files as confidential service data.
   Use SQLite's backup API for live backups, or stop writers and close
   connections. Simply copying the main DB file with active WAL is unsafe.
5. Rollback is a data migration/restore procedure, **not** deleting the marker
   or disabling a flag. Restoring from the pre-cutover backup discards writes
   made since cutover; plan reconciliation/export before attempting rollback.
   Older binaries cannot interpret externalized managed checkpoint history.

## Runtime pages and worker deployment

The existing APIs remain compatible for small queues. Lists now return an
explicit page and **total** count; the default page size is 100 and the maximum
is 1,000. Offset pagination is a snapshot of a live, changing queue (concurrent
deletes can shift offsets; clients should refresh). The UI provides previous
and next page controls.

- `GET /queues?queue=worker-all&limit=100&offset=0` returns counts and
  page snapshots with `next_offsets` by queue. Omitting the queue returns
  one page per queue. The optional phone still filters by Git routing context.
- `GET /scheduled-tasks?limit=100&offset=0` returns `count`, `tasks` and
  `next_offset`. Delay/pass order is due time, creation time, ID.
- `GET /api/v1/groups/{group_id}?limit=100&offset=0` returns total
  `queue_size` and page `queue_tasks`.
- Project state accepts `pending_limit` and `pending_offset`; the response
  includes `pending_work_counts` and `pending_work_page`. Archived state
  snapshots retain these totals/page descriptors; they do not pretend the
  bounded list contains every pending task.

The queue/scheduler storage supports multiple local server processes sharing
the **same absolute authority path**, local filesystem, source paths and
dispatch lock. Ordinary legacy GET delivery remains destructive (at-most-once
database consumption): a committed delivery is not replayed if its HTTP
response is lost. This API does not implement client ACKs, visibility leases
or exactly-once execution of external side effects. Journal/queue/registry
mutations are transactional; Telegram forwarding remains best-effort after
commit. The dispatch lock is intentionally coarse to preserve group and scope
semantics, not a claim of linear write throughput. Do not place WAL/lock files
on unsupported shared network filesystems. Managed process supervisors,
prompt archives, notification workers and other non-queue components have
separate ownership requirements; multi-process tests here cover the runtime
storage/dispatch, not every ASGI lifespan service. Rehearse full application
deployment before increasing the Uvicorn worker count.

## Remaining scaling work and rollout gate

The normal opted-in request path no longer deserializes every project's full
registry payload. Memory for a metadata view still grows with the number of
projects, their projected metadata and root-level fields. A complete selected
project, or imports/exports that intentionally require its historical payload,
can still be large. Offline migration is bounded by the largest decoded
project partition plus root fields (not by a constant regardless of data).
Legacy-mode fallback and explicitly requested full-document exports still
hydrate all records. In activated runtime v2, startup restores no queue or
scheduled-task collection; at most one bounded ready batch is processed.
Pages are bounded by record count, not by arbitrarily large individual message
sizes. Bulk cancellation retains only response summaries for matched records;
large bulk transactions and offset scans can still be expensive. The
single-machine SQLite writer and coarse dispatch lock limit parallel write
throughput; sharding, distributed worker ownership and acknowledged delivery
are separate improvements.
Managed process/import writers that did not previously append audit checkpoints
retain their original semantics. These are not new checkpoint producers.

The native SQLite page cache is bounded per registry connection (8 MiB target),
not a process-wide RSS guarantee. A synthetic runtime test containing
1,000 queued messages and 1,000 future PASS tasks (433,998,863 bytes of
legacy input) measured about 482 MiB peak process RSS for full compatibility
reads, 72 MiB at new startup and 79 MiB after two 32-item pages. No production
434 MB data, Windows deployment or multi-host performance result is implied. Measure
peak RSS/PSS, WAL growth, database size and p95/p99 write latency in a staging
replay on the actual registry before authorizing a broader rollout.

## Tests

`tests/test_transactional_registry.py` tests migrated round trips, shared
checkpoint deduplication, application writer routing, pending sprints, rollback,
source modification/configuration failures and corruption detection.
`tests/test_managed_checkpoint_store.py` tests transactional lazy import,
append, restart, duplicate/no-op detection, rollback, immutable references,
and parity using a valid managed runtime/control fixture with real validation.

`tests/test_runtime_sqlite.py` exercises the activated storage, selective
registry and archive reads, stale/partial-write rejection, checkpoint tip
appends, strict streaming import and upgrade, immutable legacy files,
cross-queue rollback, scheduled release/restart and indexed history operations.
The paged runtime tests cover v1-to-v2 upgrade without replay, page limits and
routing, zero aggregate reads at startup, durable PASS triggers, atomic
queue/journal/registry rollback, forced process exit mid-transaction, and four
independent processes racing for queue items, idempotent requests and due tasks.
Group and project-actor integration tests exercise real SQLite group claims,
cycle cancellation and the sequential whoami identity path.

Run the new tests:

```sh
python -m unittest tests.test_transactional_registry tests.test_managed_checkpoint_store tests.test_runtime_sqlite tests.test_groups tests.test_project_actor_import -v
```


## Reliable queue delivery (runtime v3)

All seven queue types and the group-agent task endpoint support opt-in
visibility leases: use the existing GET route with `lease_seconds=60`
(any integer from 1 through 3600). For example:

```http
GET /worker/all/9002?to_phone=2101&lease_seconds=60
GET /api/v1/groups/<group_id>/agents/<agent_id>/tasks?lease_seconds=60
```

The response preserves the existing task ID, message and routing fields and
adds `delivery: {receipt, attempt, expires_at, lease_seconds}`. The task is
**not deleted**. SQLite commits its lease, receipt and delivery journal in
one transaction. A subsequent poll cannot see it until expiry or NACK. The
receipt is a random bearer capability and its SHA-256 digest (not the
plaintext token) is stored. Use HTTPS; disable caching and avoid logging or
forwarding receipt bodies. Clients should not prefetch destructive GETs.

After durably applying the task's effect, send JSON to:

| Method/path | Body | Effect |
|---|---|---|
| POST /api/v1/queue-deliveries/ack | `{"id":"task-id","receipt":"token"}` | Remove the exact leased row; repeat is idempotent |
| POST /api/v1/queue-deliveries/nack | `{"id":"task-id","receipt":"token","delay_seconds":5}` | Retry after 0–3600 seconds; default 0 |
| POST /api/v1/queue-deliveries/renew | `{"id":"task-id","receipt":"token","lease_seconds":60}` | Extend an unexpired lease without shortening it |

The ID is optional (the receipt itself binds the exact queue position),
but recommended. A stale, cancelled, unknown, or differently settled receipt
returns 409. A successful second ACK returns the same acknowledged status
even if the first response was lost. Each retry receives a new token and
an incremented attempts counter. Explicit cancellation invalidates the
receipt. A reliable item stays reliable after expiry/NACK: legacy GETs
and other delivery protocols cannot consume it destructively.

Set `NGINX_QA_REQUIRE_QUEUE_ACK=1` on **every** API worker after updating
clients, to reject ordinary/group queue reads without a lease (HTTP 428).
Without this option, old clients continue the historical destructive GET
contract for unleased items. Sequential scope-controlled whoami has its
own durable assignment replay/scope ACK contract; it does not take a
transport receipt and cannot consume an already leased row. Scope ACK and
transport ACK are not interchangeable.

This is **at-least-once**, not exactly-once external execution. If an agent
commits a side effect then dies before ACK, the same stable task ID is
delivered again. Agents must deduplicate effects using that ID, acknowledge
only after durable completion, and renew before the deadline if processing
runs long. SQLite uses wall-clock deadlines; run on a synchronized host.
No requeue sweep or in-memory retry backlog is required; expiry is evaluated
by indexed SQL in the next claim transaction. No attempt cap silently drops
work. A poison task requires explicit NACK with backoff or administrative
cancellation. Queue counts/listings include leased/unacknowledged tasks.
The durable receipt table is append-per-attempt for idempotent retries and
audit; monitor disk growth and plan retention separately (no automatic
deletion of ACK receipts in this version).

## Multi-process background coordination

All workers must use the same authoritative local SQLite DB and same
configured paths. Scheduled release and journal writes retain their existing
atomic, multi-worker release receipts. Prompt archive recovery retains its
per-operation/shard interprocess locks. Email notification reconciliation
allows one scanner at a time via an OS lock beside its database; actual
notification outbox consumers use durable SQLite claims in parallel, and
expired-send recovery uses bounded pages of 64 keys. SMTP itself may
duplicate a send if a process dies after external acceptance but before
the outbox commit.

Managed supervisor and continuity reconciler have a single local owner
for the shared managed database / child-port namespace. Other workers
contend every second; the OS releases ownership on process death and
the successor restores durable activations before starting its monitor.
A live wedged owner is deliberately not forcibly stolen. Graceful shutdown
releases ownership only after the monitor, continuity thread and reserved
ports have quiesced. Keep lock files (do not unlink them).

Process-local socket ownership means managed activation, managed repair and
managed-project whoami must reach the elected owner. Followers return 503
and Retry-After: 1 before attempting to mutate managed work. Retry using
the existing idempotency key/request body; the client or upstream can
retry/reroute to an owner. Unmanaged project whoami and ordinary queues can
run on any worker once the managed DB is initialized. A follower whose
managed routing DB is unreadable fails closed. This is not transparent
cross-worker forwarding, nor a multi-host distributed cluster. Prefer four
workers initially and measure on the actual deployment; SQLite serializes
writes and higher worker counts can increase tail latency. Do not share a
WAL database across independent hosts/network filesystems.

### Reproduce the synthetic load and crash tests

```sh
python -m unittest tests.test_runtime_delivery tests.test_runtime_sqlite tests.test_groups
python -m tools.benchmark_runtime_delivery --tasks 3000 --workers 1 4 8 --payload-bytes 4096
```

The benchmark creates disposable databases only and checks unique ACKs, zero
remaining items and SQLite integrity for every run. Storage throughput excludes
HTTP, network, Git, managed child process startup and actual agent execution.
