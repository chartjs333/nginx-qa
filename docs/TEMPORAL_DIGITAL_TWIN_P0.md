# P0 — Universal Temporal Digital Twin Engine

**Delivery status:** implemented opt-in development candidate; **NO-GO for production/medical use** until the qualification gates below are satisfied. No merge or production deployment is part of this work.

## Model and authority

A twin is scoped to the canonical nginx-qa project phone and a pseudonymous twin ID. A revision is a whole, consistent logical model of any evolving system (a building, robot, synthetic organism, etc.). It is not a claim of biological or medical accuracy.

- T is an RFC 3339 instant in UTC; S is a monotonically increasing authoritative revision, including distinct updates at the same time.
- Every snapshot is immutable, SHA-256 content-addressed, and links to its parent; its observation cursor prevents later-arriving data from leaking into an as-of forecast. A new revision never modifies a prior snapshot. Current and previous artifact digest references and graph topology form the input contract.
- Initial and reviewed reconstructed models, measured observations, and forecasts are explicitly distinguished. A detached reconstruction or forecast has `revision: null`; it cannot become the Operator's desired state. A historical restore copies a prior model into a new reviewed revision, never rewrites time.
- Components have digest-pinned model images, bounded numeric/boolean parameters, optional TCP ports, and artifact references. Directed, named edges permit feedback cycles. At most 32 components, 128 edges/signals/artifact references; larger systems require explicit partitioning.
- SQLite transactions use CAS head fencing, durable request receipts, append-only observations and snapshots, a separate audit stream, and deterministic proposal IDs. Native schedules, leases, reviews, Git bindings and state are not reimplemented.
- A conflicting same-time observation or late observation is retained for review but does not overwrite the head. Active consent, source-specific scoped authentication and an explicit auto-sync grant permit direct numeric measurement updates; topology changes always require native review. Forecasts use two distinct observations from one authorized source per signal, linear extrapolation bounded to 366 days, with **unquantified uncertainty**. This is a replaceable scenario baseline, not a clinical prediction model.

## Configuration (disabled by default)

Set `NGINX_QA_TWIN_DATABASE` to a new canonical absolute SQLite file in an operator-provisioned private directory (resolve Windows short TEMP aliases before configuration); POSIX directory/file must not grant group/other access. On Windows provision equivalent ACLs. Use a local durable encrypted disk, protected backups and an appropriate retention/deletion process before sensitive data is considered. The ledger is not encrypted by the application. Never store raw DNA, medical files, personal identities, secrets, or credentials in model parameters, Git, Kubernetes manifests or ConfigMaps. Use pseudonymous IDs, synthetic values, and opaque SHA-256 artifact references. Revocation stops future ingestion/requests/review application using that source but does not erase historical evidence or undo already applied model values. This is a P0 engineering implementation, not consent-law certification.

Existing operator admin token/paired session and CSRF protect human routes. Source and Kubernetes machine registries are separate:

- `NGINX_QA_TWIN_SOURCE_REGISTRY`: JSON mapping `project/twin/source` to SHA-256 of a randomly generated 256-bit URL-safe token.
- `NGINX_QA_TWIN_OPERATOR_REGISTRY`: JSON mapping `project/twin` to SHA-256 of a distinct machine token. It can read only that twin's desired head and reconcile only preauthorized native bindings; it cannot create twins, grant consent, propose topology, forecast, or access history.
- Connect sources/Operator using TLS and `Authorization: Bearer <token>`. Machine tokens are not database values. Rotate/revoke credentials outside the ledger. Never reuse the application admin token for a model or sensor. The admin remains the existing privileged cross-project operator; no per-human tenancy is claimed.

The underlying project must exist in the nginx-qa canonical registry; no implicit project creation. No storage access occurs while disabled. Use synthetic/demo data only until external privacy and security qualification.

## HTTP contract

Prefix: `/api/v1/temporal-twins/{project}/{twin}` (project and twin are lowercase DNS-like IDs). Request schemas in [temporal-twin-v1.schema.json](../schemas/temporal-twin-v1.schema.json), whose root describes a snapshot response; request schemas are under `$defs`.

| Method and suffix | Caller | Purpose |
|---|---|---|
| POST / | operator | Initialize head, request ID required |
| GET / | operator | Current authoritative snapshot |
| GET /snapshots/{id}, /timeline?after=0&limit=100 | operator | Immutable time/state history, cursor pagination |
| GET /audit, /observations | operator | Paginated audit receipts and observations |
| PUT /sources/{source}/consent | operator | Grant/expire/revoke, allowed signal names and artifact flag |
| POST /sources/{source}/observations | source | Idempotent measurement/event, optional information request ID |
| POST /sources/{source}/information-requests | operator | Request allowed model parameters, not a medical order |
| GET /sources/{source}/information-requests | source | Poll pending requests; advance nextCursor even if a page filters expired entries |
| POST /proposals | operator | Freeze exact change and return native result marker |
| GET /proposals/{id} | operator | Recover frozen proposal |
| POST /restore-plans | operator | Freeze history restoration as a new transition |
| POST /proposals/{id}/bindings | operator | Bind to an existing native sprint ID |
| GET /bindings | operator | Pending native bindings |
| POST /proposals/{id}/apply | operator | Explicitly settle exact approved native result |
| POST /reconcile-approved | machine | Settle only previously operator-bound and natively approved proposals |
| POST /forecasts | operator | Detached bounded scenario |
| GET /desired | machine | Authoritative head only |

### Example initial model (synthetic)

```json
{
  "requestId": "initial",
  "logicalTime": "2026-01-01T00:00:00Z",
  "state": {
    "graph": {"components": [], "edges": []},
    "signals": {"temperature-model": 15},
    "artifactRefs": []
  }
}
```

A source consent request has `requestId`, `enabled`, `autoSync`, `expiresAt`, `signals` (allowed names), and `allowArtifacts`. An event contains `eventId`, `measuredAt`, `signals`, and `artifactRefs`. A push source can send continuously, after a document is processed by a protected external adapter, on a timer or in response to a polled request. No arbitrary URLs, external connector credentials or medical documents are accepted. Real connectors are deployment-specific; none are deployed by this branch.

## Managed Sprint integration — no second scheduler

1. Create a proposal with exact base snapshot, logical time, mode (`advance` or detached `reconstruct`), full proposed state, and optional evidence observation References (`observationRefs`, array of source/event IDs).
2. Add the returned proposal JSON/digest to the existing project's reviewed Git workflow. Use the existing `managed_workspace_v1` JSON manifest and standard `start-from-git` API (see [Universal Managed Sprint contract](universal-managed-sprint-contract.md)). This module does not launch a second scheduler or generate repo-specific agent assignments; the project Coordinator chooses the existing roles, source pin and manifest. The native author must submit a DONE result with exact result summary `TEMPORAL_TWIN_PROPOSAL_SHA256=<proposal digest>`; reviewers review the exact proposed content and result commit. The proposal implicitly binds project and twin identity.
3. Bind the proposal to the native sprint ID using the operator route. Once the sprint is completed, the existing durable state must contain exactly one matching accepted result, two distinct APPROVE reviews bound to the author/result commit, and a committed accepted transition. The Operator calls `reconcile-approved` before reading desired state. Or explicitly apply using sprint and result key. A revoked consent or stale head blocks the transition, never rebases automatically.
4. Operator reconciles the new head; all previous snapshots and artifacts stay reachable. Old proposal bindings are excluded once applied or terminally blocked. A manual apply and automatic reconcile race idempotently.

Source measurements and native sprint topology advances are serialized against the same head. A completed native sprint based on an older head needs a new reviewed proposal. A forecast cannot become a base for an authoritative transition or restore.

## Kubernetes

See [deploy/temporal-twin](../deploy/temporal-twin/). Build the image from repository root using its Dockerfile, pin and scan the real base and final image, then substitute the placeholder image, engine HTTPS origin and allowlisted digest-pinned model images. Apply the CRD with a Kubernetes administrator; install a single Operator replica in a dedicated namespace with Pod Security restricted enforcement, quota, network isolation and no unrelated Secrets/PVCs. Create the engine-token Secret outside Git, with key `token` for the mounted file; hash the same token into the scoped machine registry. Use system trust or a mounted CA via `NGINX_QA_TWIN_ENGINE_CA`. Do not disable TLS verification. Example CR is deliberately paused. Do not apply defaults to live environments.

The Operator polls namespaced CRs every 10 seconds. For the current snapshot it creates/updates only its owned Deployment(s), ClusterIP Service(s), and NetworkPolicy(s), uses a read-only root, non-root user, no workload service-account token, capped resources, image allowlist, resourceVersion/owner checks, safe delete preconditions, and no cluster-wide access. It denies duplicate CR controllers of one twin in the namespace. `TWIN_INPUT_JSON` includes snapshot/previous-snapshot ID, revision, logical time, parameters, signals, artifact references, previous artifacts, optional native receipt and outgoing/incoming peer Service names/ports. Models must implement their own scientific/state semantics, compatible TCP endpoints and deterministic artifact verification. Namespace NetworkPolicy enforcement requires a CNI that supports it; standard kube-dns egress is allowed for service discovery, so stronger DNS policy is required for confidential data.

Revision-specific NetworkPolicy peers and Service selectors prevent traffic between different revision labels while replacement Deployments roll out. This is not atomic cross-pod scheduling; the CR reports Progressing until all Deployments are observed and ready. Ready means Kubernetes workload readiness, **not scientific or sprint validation**. Pausing stops reconciliation and retains workloads; deleting the CR delegates owned resource cleanup to Kubernetes GC. A new CR or a different namespace is a separate deployment; deploy one controller per twin per intended scope. For artifact use, preprovision one twin-specific PVC and map `project/twin` to its name in `NGINX_QA_TWIN_ARTIFACT_PVCS`. Digest files are mounted read-only at `/twin-artifacts`; `read_artifact` verifies bytes against the digest and rejects redirects/non-regular files on POSIX. The Operator does not copy raw files from nginx-qa storage, export medical documents, provision PVCs or run arbitrary commands; the qualified artifact transport is a separate deployment responsibility. If required artifact refs exist without a configured volume, reconciliation blocks.

## P0 acceptance and outstanding qualification

| P0 requirement | Candidate evidence |
|---|---|
| Domain-independent T/S, immutable snapshots and restore | Domain tests, SQLite restart/replay, content hash and immutable triggers |
| Dynamic graph and previous-artifact input | Renderer/graph tests, directed edges, inherited refs |
| Reality synchronization and request/consent lifecycle | Scoped ASGI and domain tests, late/conflicting events and revocation |
| Native Sprint authority | Exact receipt verification and two-review negative tests; actual native runtime E2E still required |
| Prediction | Detached two-point scenario tests, watermark and uncertainty |
| Kubernetes support | CRD, RBAC, Dockerfile, reconciler and fake API tests; real isolated kind API qualification job provided; production CNI/CSI/model rollout not verified |
| Full audit and regression | See accompanying qualification record; no production GO based on local failures |

Release gates: full supported-platform regression with exact source, actual native author + two reviewer end-to-end run, real isolated Kubernetes/K3s conformance (CRD admission/RBAC/service DNS/network policies, failure and stale-revision handling, PVC integrity, controlled restart/prune), security/privacy threat review, encrypted protected storage and backup/restore/revocation drill. Medical/biological modeling needs independent scientific validation and authorized data handling. Do not enable real human data, deploy live, or merge main until these gates are satisfied.
