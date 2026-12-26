# Variant C — transactional registry and execution checkpoints

This phase builds on [the native read-index phase](NATIVE_REGISTRY_INDEX.md).
It introduces an opt-in authoritative SQLite backend for the three legacy
registry documents and a separately opt-in checkpoint layout for the existing
managed runtime database. It is not a change of production configuration.

## Storage and invariants

- Legacy configuration (`port_git_map.json`), sprint archive
  (`project_sprints.json`) and pending registry (`pending_project_sprints.json`)
  become partitioned SQLite documents. The archive additionally has individual
  sprint rows. Their existing reader/writer entry points retain the same JSON
  interface; selected project reads and the catalogue use the new authority.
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
- Managed continuity writes its current sprint and corresponding new
  checkpoint in the same existing SQLite transaction. Existing inline
  checkpoints are transferred lazily on the first opted-in mutation.
  Subsequent mutations compare against the ledger tip rather than copying all
  history. Internal continuity reads and discarded mutation results request
  compact state; public readers default to the complete historical shape.
  The external ledger remains authoritative after removing the feature flag.
- Legacy authority requires both the marker and exact database setting;
  modified legacy source identities, absent database or mismatched marker
  fail closed. No process may write to the legacy registry files after cutover.

SQLite is a native C storage engine accessed through Python's sqlite3; the
previous C++ scanner is still available for the non-migrated read-index
workflow. This is not a rewrite of the entire runtime in C++ or a multi-host
database.

## Offline migration (copied data only)

1. Stop **all** service processes and other writers. Create and verify separate
   backups of the legacy JSON documents and the existing managed SQLite DB.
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
   parses JSON, checks source hashes and file identities before/after, imports
   in a transaction, and compares the full logical round trip before creating
   the authority marker. Original files remain untouched. Failure leaves an
   unqualified or unactivated DB for diagnosis; never activate it manually.
   Without `--activate`, this is strictly a migration rehearsal with no marker.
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

The compatibility interfaces still materialize full documents on callers that
request a full dictionary. Legacy aggregate writes still traverse incoming
projects and checkpoint records, although unchanged content is not rewritten
as a giant JSON file. The one-off migration parses the full legacy inputs.
Complete historical exports still hydrate the requested history. Non-registry
legacy queue/scheduled-task files and JSONL logs are outside this migration.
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

Run the new tests:

```sh
python -m unittest tests.test_transactional_registry tests.test_managed_checkpoint_store -v
```
