# Variant C — native indexed registry reads (phase 1)

## Scope and rollout status

This is an opt-in **read-side** storage engine. Legacy JSON remains the source
of truth. It neither migrates authoritative state nor replaces writers. The
existing project/assignment authorization, scope/ACK/review decisions, exact
checkpoint validation in observability, and recovery contracts are unchanged.
No live migration, restart, deployment, launcher change or deletion is part of
this change.

The initial production integration is `GET /api/v1/execution-catalog`:
when explicitly configured, it no longer calls the full legacy registry or
sprint history JSON loader. The separate Managed Runtime read path now queries
the selected validated runtime directly, instead of loading every sprint to
locate one. Managed catalog discovery selects indexed status/ID columns only;
display metadata does not assert that a runtime payload is valid. Mutation
routing, including ownership/fail-closed behavior, is deliberately unchanged.

## Components

- `native/registry_index.cpp`: portable C++17 streaming JSON structural
  scanner. A 64 KiB input buffer records offset/length pairs and selected
  metadata locations from an already opened descriptor; no full JSON tree.
  It accepts UTF-8 JSON, rejects invalid syntax, duplicate indexed structural
  keys, excessive nesting, and ambiguous duplicate project/checkpoint IDs.
  It writes only a bounded-line protocol, not the original payload.
- `nginx_qa/native_registry_index.py`: process-local temporary SQLite
  index. Metadata is limited to 64 KiB per value, a selected raw value to
  16 MiB, and the SQLite page-cache setting to 8 MiB. The catalog is built
  only from indexed metadata; `read_project`, `read_sprint`, and
  `read_checkpoint` are bounded primitives for exact registry keys.
  Selected checkpoints additionally validate the recorded canonical SHA-256.
  These primitives do not replace full-ledger or role authorization checks.
- Source path and file identity, size, mtime and ctime identify an index
  generation. A different generation is rebuilt transactionally from the
  open source descriptor, checked against the path again before publication.
  A concurrent atomic replacement retries; malformed/unavailable/oversized
  metadata fails closed without returning the stale index or falling back to
  a full registry load in explicitly enabled mode. This is a read cache,
  not a cryptographic proof of the whole source file.

All index data lives in an isolated temporary directory for the process. It
can be discarded and rebuilt without losing a single source record.

## Build and enable in an isolated instance only

Linux or another environment with a C++17 toolchain:

```sh
g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic native/registry_index.cpp -o /absolute/path/nginx_qa_registry_index
```

Alternatively use the included CMake project:

```sh
cmake -S native -B build/native
cmake --build build/native --config Release
```

On Windows use a Visual Studio Developer Command Prompt and C++17 compiler:

```bat
cl /std:c++17 /EHsc /O2 native\registry_index.cpp /Fe:nginx_qa_registry_index.exe
```

Set `NGINX_QA_NATIVE_REGISTRY_SCANNER` to the **absolute path of the trusted
built executable** in the isolated application's process configuration. An
unset value preserves the existing legacy catalog implementation. An invalid
path or failed source scan in enabled mode returns HTTP 503 with
`NATIVE_REGISTRY_INDEX_UNAVAILABLE`. No launcher or production config is changed.
Do not start a live instance or reuse private live state merely to test it.

## Synthetic qualification

```sh
python -m unittest tests.test_native_registry_index tests.test_execution_read_scheduling tests.test_execution_projection_cache tests.test_execution_observability -q
python -m tools.benchmark_native_registry_index --scanner /absolute/path/nginx_qa_registry_index --bytes 434000000
```

The benchmark creates a disposable synthetic registry and validates the final
checkpoint's selected payload after cold and warm catalog requests.

Observed on Linux, using Python 3.12 and g++ C++17:

| Metric | Observation |
| --- | ---: |
| Synthetic source bytes | 434,048,763 |
| Checkpoints | 4,232 |
| Cold catalog | 0.490 s |
| Warm catalog | 0.000074 s |
| Python parent maximum RSS (absolute) | 20,664 KiB |
| Native child maximum RSS (absolute) | 14,520 KiB |
| Selected checkpoint digest | matched |
| Focused and existing regression tests | 58 passed |

RSS values are separate process peaks (including baseline); they are not a
measurement of total concurrent server RAM, shared memory, filesystem cache
or all background workers. The synthetic dataset is not a copy of the live
434 MB registry. Windows runtime performance and the complete regression suite
were not measured in this session.

## Remaining work before the full Variant C migration

1. The source legacy registry is still fully loaded and rewritten on many
   hot mutation and identity paths; the new catalog and bounded primitives do
   not change that. Catalog cold generation rebuild still scans O(source
   bytes), and an actively replaced JSON can trigger repeated scans.
2. Legacy checkpoints still live inline. Selecting one with the new storage
   primitive does not reconstruct the complete dashboard or verify the entire
   ledger. The existing observability API still uses the full projector.
3. Managed runtime mutations still store complete `state_json`; exact reads
   only avoid unrelated sprint documents, not the requested document itself.
4. Normalize mutable assignments/decisions/queues into transactional indexed
   records, and move immutable checkpoint bodies to PAS1/CAS with indexed
   manifests. Preserve exact IDs, history, scope/ACK, replay and corruption
   semantics; verify blob publication and runtime transaction recovery.
5. Introduce cursor-based timeline reads, paginated catalog/results, indexed
   JSONL history and backpressure. Current catalog result size grows with
   project/sprint count, and selected raw-value byte limits are not total RSS
   limits.
6. Establish an operator-gated offline migration: immutable source backup,
   isolated verification of all identities/revisions/digests, compatibility
   reads, crash/restart tests, explicit exact-version cutover and recovery
   evidence. Never delete or overwrite live legacy files as part of this phase.

The above remaining work is not claimed complete or authorized for rollout.

## Follow-up write path

See [Transactional registry and execution checkpoints](TRANSACTIONAL_REGISTRY.md)
for the opt-in SQLite authority and checkpoint layout. The read-only phase
described above remains the default unless an offline migration is explicitly
activated.
