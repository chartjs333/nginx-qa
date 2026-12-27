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
- The seven runtime queues are persisted as individually hashed ordered rows;
  mutations spanning queues commit together. Scheduled tasks are keyed by task
  ID. A durable scheduled-release receipt is committed with the queue item,
  so a task is not released again if the item was already consumed before the
  scheduler/history cleanup. Existing application locks and in-memory queues
  are retained: this is a single runtime owner, not a distributed queue.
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
   logical round trip, validates and imports the seven queue files and
   scheduled tasks, and streams JSONL line by line. Malformed nonblank journal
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

## Remaining scaling work and rollout gate

The normal opted-in request path no longer deserializes every project's full
registry payload. Memory for a metadata view still grows with the number of
projects, their projected metadata and root-level fields. A complete selected
project, or imports/exports that intentionally require its historical payload,
can still be large. Offline migration is bounded by the largest decoded
project partition plus root fields (not by a constant regardless of data).
Legacy-mode fallback and explicitly requested full-document exports still
hydrate all records. Queue restoration still loads all operational items into
deques and scheduled task dictionaries at startup; queue persistence still
examines the changed queues. Multi-worker ownership and queue paging are
separate scaling work, not enabled by this change.
Managed process/import writers that did not previously append audit checkpoints
retain their original semantics. These are not new checkpoint producers.

The native SQLite page cache is bounded per registry connection (8 MiB target),
not a process-wide RSS guarantee. No production 434 MB registry, Windows
deployment or multi-worker/multi-host performance result is implied. Measure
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

Run the new tests:

```sh
python -m unittest tests.test_transactional_registry tests.test_managed_checkpoint_store tests.test_runtime_sqlite -v
```
