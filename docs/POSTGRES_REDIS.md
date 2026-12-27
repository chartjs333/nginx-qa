# PostgreSQL registry and optional Redis wakeups (experimental branch)

The SQLite v4 authority remains the default. PostgreSQL is opt-in and
owns the partitioned project registry, pending proposals, sprint history,
checkpoint objects/references, conversation history, queue rows, delivery
receipts and scheduled tasks. No payload or receipt lives only in Redis.
The managed workspace/process database, scope and independent prompt archive
stores are **not** migrated by this change. Cross-host managed execution is
not qualified; the existing filesystem isolation and source identity checks
remain in force.

## Cutover (same host / same legacy source root)

1. Back up the SQLite database (including its WAL using SQLite's backup API),
   legacy files and the authority marker. Stop every API worker, scheduler,
   relay and any other writer. Start with a v4 registry produced by
   `tools.migrate_registry_sqlite`. The migrator rejects other schemas.
2. Install `requirements-postgres.txt`. Provision a fresh dedicated schema in
   a PostgreSQL database (the migrator creates it; the name must not exist).
   Use a private database and a dedicated application role, protect and
   securely supply its DSN. For remote connections require TLS verification.
3. Set `NGINX_QA_REGISTRY_POSTGRES_DSN` and
   `NGINX_QA_REGISTRY_POSTGRES_SCHEMA` (lowercase dedicated identifier, e.g.
   `nginx_qa_registry`). Unset `NGINX_QA_REGISTRY_SQLITE` in service processes.
4. Run from the repository:
   ```shell
   python -m tools.migrate_registry_postgres --root /private/runtime --sqlite /private/runtime/registry.sqlite --writers-stopped
   ```
   Copy is streamed row by row via COPY; counts and ordered SHA-256 manifests
   of all 14 data tables must agree. The SQLite writer reservation and offline
   operator requirement guard cutover. Only after the destination commits and
   its authority is validated does the root marker change atomically. A failed
   migration leaves the original marker (unless the cutover has already
   succeeded); inspect/discard an orphan target schema manually. Never edit
   the marker to point to an unrelated schema.
5. Start nginx-qa with the new env. The original SQLite file is a **stale**
   pre-cutover backup once any PostgreSQL mutation commits. No implicit fallback
   or dual writes. To roll back after writes, stop all processes and use a
   separately verified reverse migration/restore procedure; this branch does
   not implement reverse migration. Retain backups and test restores.
6. Optional: set `NGINX_QA_REDIS_URL` and run a supervised relay:
   ```shell
   python -m tools.redis_queue_relay --root /private/runtime
   ```
   Set `NGINX_QA_REDIS_WAIT_SECONDS` to 1–5 for opt-in bounded long polling in
   ordinary single-queue receive paths. Default 0 retains existing HTTP
   timing. Redis must be private/authenticated; it holds only coalesced
   queue wake hints (max 256 per queue) not task data, agent IDs or ACKs.

## Reliability and scaling boundary

A DB trigger records the latest generation of each queue in the SQL
transaction that enqueues tasks. The relay sends a Redis Stream event and
conditionally deletes that generation. A crash between XADD and DELETE can
duplicate a notification; two relays may also send the same notification.
Consumers always recheck SQL and poll on timeout, including after a Redis
outage or expired lease. Redis can be wiped without losing authoritative
tasks. It is a wakeup transport, **not** Redis-based task ownership.

PostgreSQL reads use repeatable-read snapshots; compound registry writes
retain a conservative transaction advisory lock because existing logic
depends on SQLite's single-writer semantics. Independent receipt settlement uses the shared advisory lock and locks the
queue row before the receipt. Plain non-PASS queue enqueues lock their queue
counter; plain claims select available rows using FOR UPDATE SKIP LOCKED.
Protected, sequential, group, scheduled and PASS transactions keep the
exclusive lock. Concurrent plain claims may skip an already locked row;
strict global FIFO is not promised across concurrent workers. A bounded pool is
created per process (max 8 connections); size total connections accordingly.
Do not claim horizontal write scaling before profiling, narrowing locks,
and moving the remaining managed stores. No statement uses an external
network call while holding the authoritative queue transaction.

## Qualification

The branch workflow uses real PostgreSQL 16 and Redis 7.4 containers,
compares migrated row manifests, tests immutable checkpoints, scoped reads
and writes, ACK retry/conflict/rollback and Redis outage fallback. The
synthetic benchmark reuses the same 434,000,000-byte/100-project source
and HTTP POST/GET/ACK path, and checks process crash/re-delivery. Worker RSS is distinct from PostgreSQL/Redis container memory (cgroup working
set, sampled independently by Docker, not equivalent to worker RSS).
Benchmark is synthetic, not the user's actual production registry. It compares three configurations: SQLite, PostgreSQL, and PostgreSQL with
the real Redis wakeup relay running.

## Notification hot path

The initial 434 MB PostgreSQL qualification completed 5,000 HTTP task
cycles and recovered a deliberately crashed claimant, but throughput
was only 9.1–9.9 tasks/s from 1 to 32 processes. The service container
reported 45.6 GB cumulative outbound network traffic. Investigation
identified a project hydration in Telegram history forwarding on both
enqueue and delivery. Even a disabled destination paid the cost.

The notification path now skips unconfigured destinations and uses a
versioned, digest-verified metadata-only forwarding projection for configured
destinations. New migrations populate this projection; older SQLite v4 or
earlier experimental PostgreSQL authorities preserve their previous read
behavior until explicitly upgraded. Stop writers and run:
```shell
python -m tools.refresh_registry_notification_projection --root /private/runtime --writers-stopped
```
The backfill reads one compact project at a time and never hydrates checkpoint
objects. It increments the registry config revision to invalidate stale views.
No Telegram configuration or destination is changed.

For benchmark interpretation, POSIX lifetime high-water RSS can reflect the
parent's pre-exec high-water mark (especially immediately after migration).
Use sampled individual and aggregate worker RSS for comparisons; separately
report database container working sets. Do not sum per-process lifetime peaks.
