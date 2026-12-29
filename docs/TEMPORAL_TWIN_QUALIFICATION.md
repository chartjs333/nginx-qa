# Temporal Digital Twin P0 — qualification record

**Decision: NO-GO for production and merge.** The branch is an opt-in
engineering candidate, not a medical device or a claim of scientific validity.
Tracking: [P0 issue #20](https://github.com/chartjs333/nginx-qa/issues/20),
[draft PR #21](https://github.com/chartjs333/nginx-qa/pull/21).
The comparison base is main commit
`2482beb33ea55d8e5f8565cda9bd546df9c6bc32`; development/validation
is on `codex/temporal-digital-twin-p0` only.

## Audit scope and findings

| Area | Evidence / control | Remaining gate |
|---|---|---|
| Existing architecture | Existing project registry and scope authorization, managed sprint type, durable runtime receipt/journal, and independent native reviewers reused; two-line opt-in API registration | End-to-end actual author + two native reviewers, including coordinator recovery and redaction |
| Persistence and T/S | Immutable content-addressed snapshot, SQLite transactional compare-and-swap, idempotency, restart, observation watermark, replay/restore, conflict and fault tests | Stress/HA, disk failure, encrypted backup/restore and retention drills; no distributed/shared-FS SQLite support |
| Reality and consent | Per-project/twin/source token hashes, explicit grant, input allowlist, expiry/revoke, requests, event deduplication; late/conflicting data cannot rewind present | Real data adapters, authentication provisioning/rotation, independently audited consent/retention and privacy controls |
| Prediction | Detached scenarios, bounded extrapolation, per-source observation cutoff, no promotion to desired state | Domain-specific calibrated models and uncertainty; independent scientific validation |
| Kubernetes | Structural CRD, namespaced RBAC, image allowlists and digests, owner/UID and revision fences, no model service account, resource caps, revision-specific peer policies, status and prune | Real production TLS, model readiness, CNI network enforcement, DNS restrictions, CSI/artifact transport, HA and cluster hardening |
| Artifacts | Opaque current/previous digest refs and read-only twin-specific PVC; POSIX non-following verified-digest reader | External verified delivery, storage segregation and retention; Windows ACLs externally provisioned |
| Security | Strict JSON and bounded schemas; negative credential/origin, consent, stale/forged receipt and foreign-resource tests; no shell execution/eval in new production modules | Independent threat model, scanner/SBOM and image/dependency vulnerability checks, penetration testing; not a comprehensive external security certification |

No real personal data, live sensors, production cluster, operational secrets or
medical/biological models were accessed. The default remains disabled. The
application does not encrypt the ledger or upload medical artifacts; both
storage and data connector qualification are explicit deployment gates.
See [architecture and operational contract](TEMPORAL_DIGITAL_TWIN_P0.md).

## Local regression and contract evidence

The workspace was restored from the exact upstream Git file hashes; missing
binary evidence files were not substituted or changed in the published Git
tree. This Linux environment cannot stand in for the supported Windows
operational environment. All discoveries below are actual executed tests,
not an assertion of a green full suite.

| Run | Tests | Failures | Errors | Skipped |
|---|---:|---:|---:|---:|
| Unchanged base, sequential discover | 1467 | 95 | 586 | 99 |
| Early candidate, sequential discover | 1499 | 96 | 586 | 99 |
| Corrected candidate, full six isolated shards | 1505 | 99 | 588 | 99 |
| Corrected candidate, targeted and schema contract | 85 | 0 | 0 | 1 |

The early candidate introduced one expected schema-inventory test failure;
the inventory was extended explicitly and a positive snapshot schema
fixture added. The corrected full sharded run executed every discovered
test. Six legacy tests with additional shard-run discrepancies were retried
sequentially on both exact baseline and corrected candidate: five passed in
both; the same prompt-archive cross-process intent test failed in both.
No persistent new failure was identified in those comparable reruns. This
does **not** establish a fully green regression. Large baseline failure/error
counts and Linux environment differences prevent a release signoff.

The static check covered changed Python compilation, the JSON Schema
Draft 2020-12 contract, manifest/YAML parsing, diff whitespace checks and
inspection of input/authentication, persistence, state authority, native
receipt validation and resource-reconciliation paths. Finer-grained
third-party lint/type/security tools were unavailable locally.

## Hosted qualification

- [Initial hosted run](https://github.com/chartjs333/nginx-qa/actions/runs/52464383859)
  (see the branch Actions history for original execution): the initial
  Windows fixture used an uncanonicalized temporary path and encountered
  fail-closed storage protection. The fixture was corrected to canonicalize
  its trusted temporary directory; a negative noncanonical-path test was added.
- [Hosted run 52465386268](https://github.com/chartjs333/nginx-qa/actions/runs/52465386268)
  on code commit `1f7bfa5d1c17e9ecdd745446223e3183bd5ed368`:
  Ubuntu targeted 39/39 passed; Ubuntu complete suite ran 1506 tests
  (105 failures, 510 errors, 98 skipped).
- [Real isolated kind API job](https://github.com/chartjs333/nginx-qa/actions/runs/52465386268/job/162304006332)
  passed. Actual CRD admission, permission restrictions, graph Deployment,
  Service and NetworkPolicy resources, status, revision and prune were
  exercised against the Kubernetes API. The cluster was deleted. This test
  uses synthetic unpullable workload images and a test fixture for the
  transport/engine path; it does not prove real-model readiness, production
  TLS transport, CNI enforcement, CSI, or native live agent E2E.
- Targeted jobs were subsequently split from full regression jobs, so their
  results are independently visible. The Windows qualification must pass
  separately; the whole repository remains a blocking release gate.


- [Diagnostic run 52466242597](https://github.com/chartjs333/nginx-qa/actions/runs/52466242597)
  isolated the remaining Windows error: the negative immutability test
  asserted both database protections successfully but left its own direct
  SQLite test connection open; Windows refused temporary-file removal.
  The fixture now closes the connection deterministically. No production
  storage checks or test assertions were loosened.
- [Final code run 52466514281](https://github.com/chartjs333/nginx-qa/actions/runs/52466514281),
  code commit `7e43ab7f9c82106f361a439262ba7dedad1fb63d`:
  **Ubuntu 39/39 targeted passed; Windows 39/39 targeted passed.**
  Local targeted and schema contract repeat: 85 executed, zero failures
  and errors, one skip. The entire-repository jobs on this code commit
  were still executing when this report was prepared; their actual
  conclusions are tracked by the workflow link. The earlier full Ubuntu
  failure and local baseline/candidate results above remain blocking
  evidence; no full-regression PASS is claimed.

## Release decision

The engineering candidate provides the P0 temporal, synchronization,
prediction, native review and Kubernetes APIs. A production GO is blocked on
the non-green full repository regression; full supported Windows regression
and independent security/deployment/actual-native-agent qualification; real
source and artifact adapter deployment; and scientific validation where a
domain warrants it. Keep issue #20 open and PR #21 in draft; no main merge,
production rollout, or sensitive real-world ingestion.
