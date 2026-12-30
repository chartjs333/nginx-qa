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
  --scan-report /absolute/path/to/redacted-git-scan.json \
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

The portable Server Edition backup now includes the authoritative v3 control
database and verified Git artifact bundles (see the backup/restore procedure
below). Native live process trees, mutable executor work directories and
placement state are not portable; drain and reconcile native attempts first.
Preserve the original archived source until migration is verified.

The delivery controller below adds new review, rework and integration
transitions and optional remote publication. It does not make the retired v2
HTTP API or historical Coordinator recovery/repair state machine transparent
to v3. A healthy or completed native process is not proof that a sprint's
business result is accepted. Multi-host failover is not qualified.

## v3 delivery, safe publication and portable backup

This implementation retains the private immutable v2 archive. The v3
controller owns new graph events, reviews, assignments, branch leases, result
bundles and publication intents in its SQLite database. Neither legacy PID,
host-port ownership, credentials nor old commands are handed to isolated
workers. The two-slot capacity and independent resource ceilings are unchanged.

### 1. Cutover safety (source machine)

1. Take a verified offline backup of the **source** database, Git mirrors and
   worktrees. Stop the old API, scheduler, agent services, process supervisor,
   Git writers and any service managers/timers that might restart them. Drain
   the legacy runtime using its own shutdown/stop commands so process and port
   records are STOPPED/FAILED and released. Do not kill a PID copied from a
   receipt: the operating system may have reused it.
2. Run the following with the same OS account (or an appropriately privileged
   account) as the old services, on the source host, not inside the new
   container. Optionally name the actual systemd service(s) (Linux) or Windows
   service name(s) with repeated `--stop-service` switches to request a graceful
   service-manager stop. Omit the switches if you stopped services manually.

   ```sh
   python -m nginx_qa.managed_runtime_v3 preflight --database /absolute/path/to/managed-import.sqlite3
   # Linux example: replace legacy-nginx-qa.service with the real unit name.
   python -m nginx_qa.managed_runtime_v3 preflight --database /absolute/path/to/managed-import.sqlite3 --stop-service legacy-nginx-qa.service
   ```

   Preflight checks indexed records, local process table (recorded PIDs,
   command lines and accessible working directories) and legacy listener ports.
   The export repeats those checks inside its write transaction immediately
   before fencing. It cannot prove that an arbitrary external writer or a
   hidden process in another PID namespace is stopped; disable restarts,
   scheduled tasks and any other hosts yourself. A reused PID or port may
   conservatively block export: investigate rather than bypass the check.
3. Execute the export command above with a new `--scan-report` filename and
   explicit job mapping. Git history scanning is mandatory, including objects
   reachable from exported HEADs, all refs in available verified repository mirrors,
   and the exact accepted commits required by live review/join tokens. Deleted files and commit messages are scanned too.
   The report contains object IDs and rule names only. Known token formats,
   private keys, credential URLs and recognizable literal credentials block
   export before the retirement fence; an unreadable or oversized object also
   fails closed. A detector is **not** proof of absence of every possible
   secret: separately review unrelated refs, rotate discovered credentials,
   and run your organization's full history scanner. Do not rewrite a
   leased history blindly. Resolve discrepancies and regenerate the package.
4. Transfer/import the package as described above, keeping its ACL private.
   Never run the source writers after the retired fence. If an unfinished
   legacy integration or Coordinator repair needs intervention, it remains
   blocked for review rather than replaying old host-side effects.

### 2. Workflow controller (destination)

Mount your operator-reviewed configuration directory with
`NGINX_QA_MANAGED_WORKFLOW_DIR` (default: deploy/server/managed-workflow).
The default configuration intentionally runs no guessed job or outcome.

```json
{
  "outcomes": {"approved-finite-build": "DONE"},
  "nodes": {
    "build": {
      "job": "approved-finite-build",
      "cpu_percent": 50,
      "memory_bytes": 268435456,
      "process_count": 32,
      "wall_time_seconds": 120,
      "max_attempts": 3,
      "port": 18080,
      "health_path": "/health",
      "startup_seconds": 30,
      "backoff_seconds": 5
    }
  }
}
```

Use actual node/job IDs and an allowlisted finite job serving its required
loopback health endpoint, committing its tracked output on its assigned branch,
and exiting successfully. A job's outcome mapping is an explicit operating
policy, not an inferred review approval. PID1 exports a Git bundle only after
the preceding executor namespace has exited; its per-slot root-owned result directory
is not accessible to the worker or mounted in the other executor. The controller verifies hash, commit ancestry,
read-only assignments and history before accepting a bundle. Dirty tracked
output fails export; untracked files are not included in a Git result.
The controller records result, two review tasks and publication intent
transactionally; approval requires the two distinct configured reviewer records.
Rejection requires feedback, starts rework from the rejected immutable commit
subject to graph limits, and atomically transfers the branch lease. Routing uses
the frozen graph and legacy token selection; all-parent joins wait for every
parent and either require equal commits or create a no-FF merge. Every new
divergent join is subject to the mandatory P0 merge gate described below.
No original parent token is consumed before the independent verifier and
two distinct graph reviewers approve the exact result. Manual
`resolve-integration PROJECT SPRINT TARGET --bundle /private/resolved.bundle
--config /workflow/workflow.json` proposes a candidate only; it cannot bypass
verification. Unavailable artifacts can be restored and retried with
`retry-integration PROJECT SPRINT TARGET`. A require_same_commit divergence
cannot be overridden by that merge command.

Operator commands (not a public agent authentication interface):

```sh
docker compose --env-file .env.server -f compose.server.yaml exec managed-v3 python -m nginx_qa.managed_runtime_v3 workflow-status PROJECT SPRINT
docker compose --env-file .env.server -f compose.server.yaml exec managed-v3 python -m nginx_qa.managed_runtime_v3 submit-result PROJECT SPRINT ASSIGNMENT DONE
docker compose --env-file .env.server -f compose.server.yaml exec managed-v3 python -m nginx_qa.managed_runtime_v3 submit-review PROJECT SPRINT REVIEW_ID REVIEWER_ID APPROVE --config /workflow/workflow.json
# REJECT requires --feedback-file /path/to/private-feedback.txt.
```

For agent-only assignments, an operator can submit a verified local bundle with
`--bundle`. For a native attempt the trusted executor result gate is the only
accepted bundle source. The operator must verify the actual reviewer's identity
before invoking the command; reviewer ID is not a credential. The phone-specific v2 HTTP result/review adapter and limited Coordinator
recovery described below do not provide transparent parity with all v2 APIs.
Do not treat this path as qualified for unattended legacy recovery.

### 3. Publication service

Create a **private directory outside the Git checkout** readable by UID 10001.
Set `NGINX_QA_MANAGED_PUBLICATION_DIR` in .env.server to that directory. Add
`targets.json` mapping the exact frozen canonical repository identity:

```json
{
  "github.com/your-org/your-repo": {
    "url": "https://github.com/your-org/your-repo.git",
    "allow_create": true,
    "token_file": "/publication/token"
  }
}
```

Use a narrowly scoped repository write token in the separate file, never in
the URL or configuration value, and restrict file access. For SSH use an
`ssh://git@host/org/repo.git` URL and configure `ssh_key` and
`known_hosts` with independently verified host keys; no insecure verification
fallback is supported. Only the publisher gets these mounts and egress
network; the v3 controller and both workers have no network. Enable explicitly:

```sh
docker compose --env-file .env.server -f compose.server.yaml --profile managed-publish up -d managed-v3-publisher
```

The durable outbox publishes only the leased branch, checks that the result
descends from its expected commit, uses an exact remote-head CAS and never
force-overwrites divergent work. An already-matching branch is acknowledged
without another push; network failure retries with bounded exponential backoff.
Publications for the same repository/branch are ordered. Conflicts are
reported and block later publications on that branch. Inspect with
`workflow-status`. Once you independently resolve the upstream problem,
`retry-publication PUBLICATION_ID` requeues the exact immutable request
without changing the expected remote head. This publishes branches/commits, not provider-specific
PR/MR requests. Review/rework decisions and publication acknowledgement are
separate durable statuses; a completed sprint does not mean its push succeeded.

### 4. Server Edition backup / clean restore

Server backup format 2 includes the managed v3 SQLite authority and verified
content-addressed artifact bundles alongside PostgreSQL and legacy files.
The bootstrap container mounts both volumes. Existing format 1 backups can
still be restored, but do not contain managed data.

1. Prevent new assignments and drain running native tasks. Reconcile until
   all native attempts are terminal and completed results have been imported
   into the controller. Stop application replicas, relay, NGINX, metrics,
   managed-v3 controller and (if enabled) managed-v3-publisher. Keep PostgreSQL
   running. The backup refuses an active application lock, a nonterminal
   native attempt or an unarchived completed result. It takes the controller
   and publication locks, an SQLite write barrier, and a consistent SQLite
   Backup API snapshot; bundle digests and database integrity are verified.
2. Run:

   ```sh
   umask 077
   docker compose --env-file .env.server -f compose.server.yaml stop nginx app relay metrics managed-v3 managed-v3-agent-api
   # If enabled:
   docker compose --env-file .env.server -f compose.server.yaml --profile managed-publish stop managed-v3-publisher
   docker compose --env-file .env.server -f compose.server.yaml run --rm -T --no-deps bootstrap backup --name before-rollout
   docker compose --env-file .env.server -f compose.server.yaml run --rm -T --no-deps bootstrap export before-rollout > before-rollout.tar.gz
   ```

   Verify the reported SHA-256 against the exported archive; encrypt and
   transfer it to independent storage. Credentials are not backed up by this
   mechanism. Historical snapshots may still contain sensitive application
   data; treat the archive as confidential.
3. Restore only in a new Compose project with fresh PostgreSQL **and fresh
   managed controller, artifact, pool, executor-state, result and work volumes**.
   Start only PostgreSQL/Redis, not managed-v3 (which initializes its database).
   The restore command validates archive inventory and managed DB/artifacts
   before restoring; it refuses non-empty managed destinations. Example:

   ```sh
   docker compose --project-name nginxqa-restored --env-file .env.server -f compose.server.yaml up -d --wait postgres redis
   docker compose --project-name nginxqa-restored --env-file .env.server -f compose.server.yaml run --rm -T --no-deps -v /absolute/backup-dir:/import:ro bootstrap restore --archive /import/before-rollout.tar.gz --confirm-empty
   ```

   Reprovision private publisher credentials and workflow configuration. Start
   the service, inspect sprint state, checkpoints, review/publish queues,
   registry counts and pending ACKs, and test on the restored project before
   replacing the old instance. Do not reuse old executor PID trees, UID state,
   host ports or mutable uncommitted workspaces; only verified portable Git
   artifacts and historical terminal records are restored. Online backup of
   active native process trees is deliberately unsupported; it must fail
   rather than report an inconsistent backup.

### Qualification boundary

The v3 transition/controller layer is Python (logic reused from legacy pure
graph helpers); the isolated execution and result export are native C++.
The current implementation covers quorum review, rework cap, single/multi
parent routing, immutable merge results and conservative failure blockers.
Legacy recovery and authenticated agent HTTP support are partial (see the
explicit compatibility boundary below). Full parity and external staging
qualification are still required before declaring the cutover complete.


## Agent HTTP compatibility and staging qualification

The private `managed-v3-agent-api` service connects to app replicas via a
Unix socket, without egress or executor credentials. It supports the legacy
phone-specific POST whoami request and legacy result/review JSON schemas.
Imported v3 projects never fall through to v2 after transport failure.
Unknown project IDs are passed to the existing HTTP handler. For imported
projects, unsupported start-from-Git and legacy one-shot scope amendments
fail closed. Human scope requests and graph repair use native authority. Role credential configuration is empty
by default, and duplicate role credential digests are rejected.

Provision fresh strong random role tokens independently of legacy PID/port
state. Set `NGINX_QA_MANAGED_AGENT_AUTH_DIR` to a private directory outside the
checkout containing `roles.json`, a map of logical phone strings to SHA-256
hex digests of their individual tokens. Agents send the original tokens in
`X-Nginx-QA-Scope-Token`. Do not use phone numbers as credentials. Rotate by
updating the private file and restarting the sidecar. Native results are
verified against the terminal slot bundle. An operator can stage an agent-only
bundle with `managed-v3 stage-agent-result PROJECT SPRINT ASSIGNMENT --bundle /private/result.bundle`;
the JSON request must refer to that exact commit.

Repository discovery accepts POST `/api/v1/agents/whoami/repository` with
`git_address` and integer `lease_seconds` (1–3600). It resolves the authenticated
logical role from the configured token and uses the v3 database exclusively.
When several imported projects share a repository, specify an exact
`project_id`/ `project_phone` (or the stored repository context reference).
An ambiguous or inconsistent reference is rejected rather than guessed.
The active task includes the frozen authored tasks and result endpoint.
Delivery receipts use the separate `v3.` namespace; only their SHA-256 hashes
are persisted. ACK, NACK and renew use the legacy queue-deliveries endpoint
with the exact task ID and receipt. Before ACK the claim cannot authorize
submission; after ACK the same identity is reusable until it settles.
When a binding is governed, execution additionally requires the exact scope
ACK. The private proxy never routes a v3 capability to the v2 queue authority.
These APIs are not universal replacements for every legacy raw queue,
project/context alias or history endpoint.

### P0 — one sequential executor, rotating phone identity

For a trusted launcher managing a single physical executor, the old
`GET /api/v1/agents/whoami` → Git repository reply → task → result → whoami
conversation is available with a separate sequence credential. It cannot
impersonate a static role. Configure one entry per exact project and sprint
in an optional private `sessions.json` alongside `roles.json` in
`NGINX_QA_MANAGED_AGENT_AUTH_DIR`:

```json
{
  "worker-1": {
    "project": "1234",
    "sprint": "EXACT_IMPORTED_SPRINT_ID",
    "phones": ["2864", "2865", "2891", "2892", "2990"],
    "token_sha256": "REPLACE_WITH_SHA256_OF_LAUNCHER_CREDENTIAL"
  }
}
```

The launcher credential is `seq.` followed by the 43-character URL-safe
encoding of 32 random bytes (Python `secrets.token_urlsafe(32)`). Create
it in a private secret store/file outside Git; store **only its SHA-256**
in sessions.json, and do not expose the launcher credential to the worker,
its tool environment or model prompt. Restart the private API after
reviewed configuration changes. A session exclusively reserves the listed
phones in its one sprint; static role credentials still operate normally
for other roles and sprints. Configure the session before claiming tasks
via static credentials. An existing live static delivery is **not** silently
adopted: settle it using its original authorized flow before reserving the
role. Session credentials must be distinct from role credentials and from
other sessions.

With the launcher credential in `X-Nginx-QA-Scope-Token`, call the common
whoami and then POST the repository reply to `/api/v1/agents/whoami/repository`
with an explicit project and `lease_seconds`. The server selects the current
available assignment (prefer recovery, resolver and pending reviews over
new work). It does not accept a proposed phone or a requested role in the
reply. Repeating whoami before settlement recovers the same role and
unacknowledged receipt; it never consumes an additional assignment. A
durable Coordinator blocker suspends a worker/reviewer binding that is no
longer actionable, allowing the recovery phone to take over and revoking
the suspended grant; the worker can resume only after native recovery.
The controller commits the assignment grant and receipt together. It
returns a `sequence.capability` (a `v3cap.` credential), limited to the
exact project/sprint/phone/assignment and valid for at most one hour, with
the current role card. It stores only a capability digest, not the credential.
Use that capability, **not** the sequence credential, to ACK the exact
receipt, ACK effective scope, request scope changes or submit the result
to the phone-specific whoami endpoint. A new assignment or delivery attempt
revokes the former capability even when the phone is repeated. No stale
capability can authorize the next result. Acknowledged assignments can
recover with a refreshed capability; rotating the launcher configuration
invalidates old grants, and a portable restore revokes all grants and
expires previously unacknowledged sequence receipts. A legacy fallback is
forbidden for both credential namespaces.

The trusted client in `tools/managed_sequence_client.py` automates routing:
its `whoami()` returns a detached public card without the capability or
receipt, `acknowledge(assignment_id)` is called after durable receipt of
the card, `acknowledge_scope(...)` requires the worker's exact scope
confirmation, and `submit(payload)` uses the retained grant and fixed
destination. The launcher then calls whoami again. For example, after
2864 submits DONE, the next identity can be 2891, then 2892, then a new
worker or 2990. The same physical AI may be reused; it never receives
all of the role secrets or the sequence credential. The client requires
HTTPS except for explicit loopback testing; redirects and proxy-related
credential forwarding are disabled.

Two logical reviewer identities and the independently executed native verifier
are still mandatory. If one physical model or person plays both reviewer
roles, this is **not** independent human/model judgment; production requiring
independent reviewers must leave their phones outside the sequential session
and supply separate trusted reviewers. A trusted launcher is the security
boundary and must not offer its private credential file or arbitrary launcher
process access as a worker tool.

Previously approved Scope Control bindings are copied into the v3 workflow
domain without changing the archived source. GET effective-scope and POST
effective-scope/ack expose only the authored instructions and exact
hash-bound context, not archived active-task host paths. ACKs are
transactional and idempotent; source and reviewer ACKs remain independent.
New workflow assignments and reviews inherit the active amendment through
the legacy pure binding projector. Governed result/review writes require
the acknowledged context under the same transaction; native ready/prepared
dispatch waits for the ACK. Automated result ingestion without an explicit
scope context remains blocked for governed work. New human scope request creation, validation, listing and decision use
the same pure decision ledger as legacy, persisted in native SQLite.
Operator decisions are authenticated by the existing server-side operator
session/CSRF or admin credential before forwarding over the private Unix
socket. Role credentials can create requests, not approve them. The source
must be an exact verified Git document in a project-bound artifact. If it is
absent, Server Edition resolves the exact commit using the same operator-
configured canonical checkout mapping as the legacy API. The host uploads a
self-contained Git bundle over the private socket; native authority rechecks
the role, commit, object integrity and secret policy. The role cannot choose
a network URL or host path. Email notification discovery, link binding,
validation, approval, rejection and metadata use the native logical snapshot
and the shared notification ledger, never the old writer. The legacy one-shot
sequential amendment does not apply to native managed state; preflight points
to the human workflow and direct apply is rejected.

Merge gates pin the active human amendment ID, revision and canonical digest.
Internal jobs retain their independent operator-defined allowlist; human
reviewer assignments use the existing effective-scope/ACK contract for each
targeted reviewer. A changed or revoked amendment blocks dispatch without
consuming parent tokens, cancels obsolete reviews after the native job has
settled, and requires explicit operator reauthorization via
`managed-v3 retry-integration PROJECT SPRINT TARGET`. Verification and both
reviews must be repeated under the new authorization.

The controller can retry frozen PREPARED legacy merges with the original
commit metadata and exact ordered multi-parent provenance, even when
distinct results share a parent commit. The legacy porcelain merge tree is
computed in a disposable worktree; the exact commit object is created
without folding duplicate parents. Parent bundle hashes and HEADs are
verified. Already persisted conflict/failed integrations remain explicit
token-bound blockers. Old host Git workspaces are never mutated.
Unresolved Coordinator contexts are detected from the actual recovery ledger.
Eligible previously authorized CONTINUE_NODE, ROUTE_REWORK, BLOCK_EXTERNAL
and result-bound RETRY_HANDOFF recoveries can resume against verified v3
artifacts. An authenticated Coordinator can submit these supported actions
against an existing unresolved context; the receipt and native effects
commit atomically or the request is rejected. RETRY_HANDOFF maps exact
legacy enqueue identities to the native discovery availability record,
not a fabricated consumer delivery or ACK. Governed recovery requires the
exact binding and ACK; pending legacy decisions can adopt their archived
pre-decision ACK if the binding remains identical. Ambiguous or unauthorized
records fail closed. A failed pre-activation import can
retry directly in native SQLite from verified source and initial-head
bundles exported before the legacy fence. The old import attempt remains
immutable; the accepted child receipt commits first, and the reconciler
activates native entry assignments in a separate atomic transaction. On
failed activation it rolls back all assignment/lease changes, records the
failed child and makes a new Coordinator context available for a bounded
retry. A legacy running retry child can carry its ancestor’s frozen plan.
Older packages without a plan reconstruct deterministic entry heads for
read-only, create/reject-if-exists and exact-head policies from the frozen
definition. Resume heads are intentionally not inferred from a moving ref:
the operator restores historical exact heads using the command below.
Missing Git objects cause an atomic rollback with a durable
`IMPORT_RECOVERY_SOURCE_REQUIRED` diagnostic; the failed child remains
immutable and the newly emitted Coordinator context can retry after staging.
A missing ambiguous plan returns `IMPORT_RECOVERY_PLAN_REQUIRED`.

APPLY_REPAIR and operator graph repair share the legacy patch, graph schema
and historical immutability rules. An existing legacy repair is checked against
its exact patch, source and graph revision; the legacy deterministic adoption
validator checks existing assignment, divergence or integration record IDs.
A new repaired join has a durable pending recovery until its corresponding
native effect commits, with exact occurrence/assignment/delivery-event or
integration/workspace IDs (or a new divergence context/event). A divergent
multi-parent merge preserves the complete ordered parent vector, including
duplicate parents, and still requires independent verification and review.
Octopus merge conflicts (including Git's nonzero octopus-strategy exit code)
retain all input tokens for an operator-provided resolution. The supplied
commit must have the exact complete ordered direct parent vector and still
pass native verification and both reviews.
Already committed legacy join adoption verifies the actual immutable commit's
direct parent vector; older archives with missing objects require exact
operator source staging before adoption.
A graph repair cannot remove or replace an actor governed by an existing scope
amendment. New source bundles can be explicitly staged by an operator:

```bash
python -m nginx_qa.managed_runtime_v3 stage-source PROJECT SPRINT --bundle /private/source.bundle
# Only for a historical resume policy whose exact head was not exported:
# heads.json maps entry node IDs to full, historically recorded commit IDs.
python -m nginx_qa.managed_runtime_v3 stage-import-plan PROJECT SPRINT ATTEMPT --heads /private/heads.json
```

Source staging verifies descent from the frozen workspace source (or the
exact separately pinned manifest/require-exact-head commit during failed
import, or an exact pinned legacy repair source/committed integration), scans the
whole bundle and retains it through backup and artifact collection. Stage the
exact object(s) first, then supply a historical heads file if required. It does
not make an arbitrary network request on behalf of an executor.

### Secret policy

Built-ins include private-key headers, known token formats, credential URLs,
connection strings, unquoted/quoted environment credentials, and bounded
entropy candidates. Exact hex object IDs are excluded from the generic
entropy heuristic, not from named credential rules. Binary objects still
receive signature and assignment checks. The optional trusted JSON policy
is supplied via `NGINX_QA_MANAGED_SECRET_POLICY` on the source and through
`NGINX_QA_MANAGED_SECRET_POLICY_DIR` (containing policy.json) in Server Edition.
Use the same reviewed policy at each stage. Example:

```json
{"rules":{"custom-organization":"ORG-[A-Z0-9]{32}"},"allowlist":[]}
```

An allowlist entry requires `rule`, exact `match_sha256` (of the matched bytes,
not object SHA), and nonempty `reason`. Never allowlist a real secret. Rules
are trusted operator regexes; review their runtime complexity. Reports are
redacted and include the policy digest. Detection remains heuristic: no
proof of absence of encrypted, encoded, fragmented or unknown-format secrets,
no secret verification against providers. Oversized objects, unreadable
history and invalid policy fail closed.

### External Git smoke

Run the manually dispatched `Managed v3 external publication staging`
workflow in the protected `managed-publication-staging` environment, using an
explicit dedicated staging repository (do not use a production repository).
Variables: STAGING_HTTPS_URL and STAGING_SSH_URL, pointing to the same repo.
Secrets: STAGING_TOKEN, STAGING_SSH_KEY, STAGING_KNOWN_HOSTS,
STAGING_DENIED_TOKEN, STAGING_DENIED_SSH_KEY; optional STAGING_HTTPS_CA for a trusted private CA. Use a write-scoped credential for
each positive case and a read-only or invalid credential for each negative
case. Verify known_hosts independently; the smoke does not disable SSH host
verification. The script creates a random disposable branch per transport,
checks first push, idempotent replay, stale lease conflict, fast-forward,
access denial, and CAS cleanup. Network failures remain durable retry states;
Git authorization/access failures become explicit blocked states. Local bare
Git tests do not substitute for real staging qualification.

### Isolated local regression

Choose a writable temporary directory outside all repositories. Run:

```sh
python -m tools.run_isolated_regression --temp-root /path/to/isolated/temp
```

The runner validates all ancestors using the production workspace guard and
sets TEMP/TMP/TMPDIR for its child only. It never modifies the user's repository
or patches the isolation check. For Windows use an isolated drive/directory
outside a parent Git repository. CI retains its existing isolated temp setup.

### Coverage audit and release gates

The full matrix retains the frozen codec and production workspace safeguards.
Each shard now writes machine-readable selected-test IDs and outcomes
rather than relying on interleaved stdout. The service-coverage job runs
the real PostgreSQL/Redis tests that skip without credentials/configuration.
The Windows staging provenance test receives the actual private CI
interpreter path instead of assuming `C:\Python312\python.exe` is installed.
The final coverage-audit job rejects missing/duplicate shards, mixed commit
reports, different OS discovery inventories, failed outcomes, or tests
that have not passed in at least one appropriate environment. It does not
turn a platform skip into a pass and does not bypass any guard.

The audit of run 52177782927 found 171 skip instances; the intentionally
platform-specific cases require complementary OS evidence, and 16 unique
database cases skipped on both OS shards. Run 52213604274 verified those
database cases with real services on the next baseline revision. One
Windows interpreter-provenance case was skipped due to the hard-coded
interpreter path; it is now explicitly provisioned in CI. This historical
evidence cannot certify a new revision. Every final candidate needs the
full new matrix and separate external staging transport qualification.

Release remains blocked until the current candidate has passed the complete
matrix, Server Edition/Docker, staging transport qualification, all required
legacy recovery and scope governance paths, and the separately credentialed
real-model qualification. No merge into main is implied by qualification.

### Self-contained Docker staging

When no external provider is configured, run:

```sh
bash tools/run_managed_publication_docker.sh
```

The command builds a disposable test image, creates a private internal Docker
network, starts a dedicated Git Smart HTTPS/OpenSSH server in one container
and runs the production publisher from a separate client container. The
same bare Git repository is accessed via default HTTPS and SSH ports; each
published revision and cleanup is checked through the other transport.
A seeded main ref must remain byte-identical. A fresh test CA, server host
key, write/read-only tokens and SSH keys are provisioned; server and client
credential mounts are separate and read-only, no host ports are exposed.
Invalid credentials and trust material are also rejected. The server,
network, image and temporary credentials are discarded on exit. GitHub
Actions runs the same script in **Managed v3 isolated Docker Git staging**.

This is a real cross-container protocol test, not a provider-specific
integration qualification. It does not certify the production Git provider's
account permissions, branch protection, SSH policy, TLS trust chain, or
external network route. The protected external workflow remains available
for final deployment-specific qualification.

## P0 — merge isolation, verified acceptance, retention and storage limits

These are release gates, not optional quality recommendations.

| Gate | Required evidence |
| --- | --- |
| P0-MERGE-RESOLVE | A private two-parent conflict candidate, a distinct native resolution job, original parents retained, no publication of the unresolved or unapproved result |
| P0-MERGE-VERIFY | Independent finite verifier on the identical candidate commit; two distinct graph reviewers; no token consumption or downstream assignment before approval |
| P0-GC | Archived exact digest and durable terminal assignment; workspace removed safely; restart does not recreate the exported bundle |
| P0-STORAGE | Artifact admission budget, per-generation/per-slot byte and inode watchdog, disk reserve, stale-heartbeat refusal, native per-file limit; production hard filesystem quotas separately qualified |

The controller creates a private conflict-marker commit with both exact Git
parents, then schedules the operator's allowlisted resolver executable. It
must produce a new committed result, preserve all parents, and remove conflict
markers. The controller scans the result and creates a separate **read-only**
verification assignment. Its successful native exit is required, and its
result HEAD must be identical to the candidate. Two independent configured
reviewers must approve the resulting review tasks. Only then is the join
dispatched and tokens consumed in a single durable transaction. Failed jobs,
rejected reviews and unavailable configuration are fail-closed. A manual
resolution also passes the same gate. Conflicted frozen legacy/octopus merges
remain operator-resolved, rather than silently selecting a parent. Historical
merges already consumed before this release are not retroactively reverified.
The default separately allowlisted `merge-resolve-json` agent automatically
merges noncompeting changes to tracked JSON objects (including nested keys)
using Git's stage 1/2/3 blobs. It refuses conflicting scalar/list changes,
renames, binary/non-JSON files, duplicate keys and noninteger numbers rather
than guessing. It does not call an AI/model API. An operator can replace it
with an appropriate semantic resolver for the project. A project-specific
independent verifier remains required; the CI-only verifier is not a
general-purpose production verifier.

Configure `deploy/server/managed-workflow/workflow.json` (or the mounted
operator policy). Example:

```json
{
  "nodes": {},
  "outcomes": {},
  "integration": {
    "resolver": {"job":"merge-resolve-json", "port":18081, "health_path":"/health",
      "cpu_percent":50, "memory_bytes":268435456, "process_count":32,
      "wall_time_seconds":120,"max_attempts":1,"startup_seconds":60,"backoff_seconds":0},
    "verifier": {"job":"merge-test", "port":18082, "health_path":"/health",
      "cpu_percent":50, "memory_bytes":268435456, "process_count":32,
      "wall_time_seconds":120,"max_attempts":1,"startup_seconds":60,"backoff_seconds":0}
  }
}
```

The built-in JSON resolver is registered by default; any replaced resolver
and the verifier must be separately registered in the native trusted job
allowlist, implement their health endpoint and terminate successfully only
when their work passes. The verifier runs the repository's actual required
tests; a mere exit-zero executable is not a meaningful verification policy.
Missing policy stops progression, never treats an unverified merge as approved.
`workflow-status` reports the durable `merge_gates`, candidate HEAD, native
generations and phase.

### Garbage collection and quota configuration

The isolated, networkless Docker service `managed-v3-gc` reads SQLite and the
artifact store read-only and owns only the executor scratch/result volumes.
It verifies the exact completed pool generation, terminal settled assignment,
and SHA-256 equality of the archived and exported bundle before deleting.
A durable root-owned tombstone prevents PID1 from re-exporting on restart.
Active, failed without archived result, unknown and corrupt data are retained
for inspection, except a settled failed read-only AI verifier whose authoritative
input and failure receipt are retained and which has no unexpected result bytes. The controller separately removes only old unreferenced,
digest-verified bundles, under the SQLite writer barrier and artifact lock.
Referenced history and publication artifacts are never expired automatically.

| Environment variable | Default |
| --- | --- |
| NGINX_QA_WORKSPACE_QUOTA_BYTES | 2 GiB per generation (sampled) |
| NGINX_QA_EXECUTOR_QUOTA_BYTES | 8 GiB total per executor slot (sampled) |
| NGINX_QA_WORKSPACE_ENTRY_LIMIT | 100000 entries per generation |
| NGINX_QA_ARTIFACT_QUOTA_BYTES | 32 GiB immutable artifact admission limit |
| NGINX_QA_STORAGE_RESERVE_BYTES | 256 MiB free disk reserve |
| NGINX_QA_WORKSPACE_GC_DELAY_SECONDS | 600 seconds |
| NGINX_QA_ARTIFACT_ORPHAN_GRACE_SECONDS | 86400 seconds |
| NGINX_QA_REQUIRE_BOUNDED_FILESYSTEM | 0; 1 refuses admission unless work/result share one dedicated filesystem per slot, distinct slots, capacity within slot budget |

A 2 GiB per-file RLIMIT_FSIZE is also enforced inside workers. Logical and
allocated byte accounting is conservative; the watchdog stops tracked
overbudget native generations and refuses new dispatch if the last sample is
unhealthy or over 15 seconds old. **Sampled limits are not kernel-enforced
aggregate disk quotas:** for production use the supplied `compose.server.quota.yaml` overlay with one
dedicated, size-limited persistent XFS filesystem per slot, mounted with
user-quota enforcement. Each generation has a separate unprivileged UID;
the host helper configures default hard block and inode limits and proves
actual EDQUOT on aggregate multi-file allocations and inode creation under
unprivileged UIDs.
It requires a fresh empty XFS mount and never formats or migrates a disk:

```bash
sudo bash tools/configure_managed_xfs_quota.sh --confirm-empty /mnt/qa-slot-a --limit-mib 2048 100000
sudo bash tools/configure_managed_xfs_quota.sh --confirm-empty /mnt/qa-slot-b --limit-mib 2048 100000
export NGINX_QA_SLOT_A_MOUNT=/mnt/qa-slot-a
export NGINX_QA_SLOT_B_MOUNT=/mnt/qa-slot-b
docker compose --env-file .env.server -f compose.server.yaml -f compose.server.quota.yaml up -d
```

The overlay forces strict admission: both directories of a slot must be on
the same bounded filesystem and the two slot filesystems must be distinct.
Provision the mountpoints separately and persist their mounts across host
restart; never change an existing deployment's volumes without a backup and
verified transfer. Host quota enforcement must be independently qualified;
the status file alone cannot prove user-quota settings. CI runs
`tools/smoke_managed_xfs_quota.sh` against two newly allocated loopback XFS
filesystems; a missing kernel quota or incorrect EDQUOT fails qualification. 
Artifact history requires external capacity
planning and backup retention; failed unarchived work requires operator triage.
Do not delete directories manually while native processes are active. The
existing finite monotonic UID range per executor is not recycled by GC;
plan a fenced executor replacement before `workspace_exhausted`.

Qualification: `tests.test_managed_v3_merge_gate` exercises the Git/SQLite
contract with explicit native receipt fixtures; `tests.test_managed_v3_storage`
exercises real accounting/admission, digest-based orphan collection and
symlink-safe traversal. `tools.smoke_managed_merge_p0` runs the real separate
native jobs in Docker with a conflicting two-parent fixture, review quorum,
archive-before-deletion and executor restart, using the actual built-in structural resolver. These are additive to the full
Windows/Linux discovery matrix; production quota-backed volumes and real
project-specific resolver/verifier policies must be separately qualified.

### AI-assisted code resolution and bounded repair

The optional `managed-v3-ai` broker is separate from the networkless
controller and from both native executors. Enable it only for repositories
explicitly authorized to disclose source to the model provider. Add an
`integration.ai` policy to the operator workflow JSON, **in addition to**
the independent, allowlisted native verifier:

```json
{
  "repositories": ["github.com/ORG/REPO"],
  "model": "YOUR_STRUCTURED_OUTPUT_MODEL_ID",
  "max_repair_cycles": 2,
  "timeout_seconds": 180
}
```

Repository identities must match the canonical imported repository exactly;
no wildcard or implicit opt-in. Start the broker only after mounting a
private, readable-by-UID-10001 directory containing a file named `key` using
`NGINX_QA_MANAGED_AI_SECRET_DIR`; use `docker compose --profile managed-ai up -d managed-v3-ai`.
Never put credentials in the workflow JSON, repository, model input, worker
environment or command line. The broker alone uses the HTTPS Responses API,
with strict structured outputs and `store: false`. This is not a guarantee
of provider-side zero data retention. The default configuration remains
offline; no model or paid call is required for existing workflows.

For a two-parent content conflict the controller records a hash-bound
request and the broker computes the exact stage paths, common-base, parent
versions and candidate text by opening the immutable bundle. For rejected
candidates it selects bounded tracked text paths differing from the parents.
The model may propose whole-file replacements, not shell commands, new or
deleted paths, symlinks, submodules, file mode changes or arbitrary commits.
Secret scanning, size/path validation, ancestry, immutable bundle installation
and marker checks are enforced again by the controller. Only the controller
creates a new **unverified** merge commit with the original ordered parents;
unresolved seeds and rejected candidates remain private archived artifacts,
not ancestors of the accepted history. A new independent native verification
and two fresh reviews are required after *every* proposed repair, even if
an earlier candidate received one approval.

A failed verifier or rejected review causes a new durable repair request
with the rejected candidate and redacted failure classification or validated
review feedback. The maximum is 0–5 repair cycles; timeout, invalid output
and interrupted provider calls exhaust the same finite budget. Operator
stops, structural conflicts and invalid native provenance fail closed.
No prior approval is reused. The exact parent tokens are consumed only
after the final accepted candidate. The spool has one durable claim per
request (no silent replay of uncertain calls) and a bounded number of
entries; the broker reclaims obsolete files after committed gate advancement.
Historical proposal artifacts are included in backup validation and normal
artifact admission limits. Portable backup refuses a live AI request so that a
restored controller cannot silently replay an uncertain paid call. Stop the
broker for offline backup and restart it only after authorization is verified.
Local secret-allowlist matches do not authorize model egress; custom rules
remain active without any exemptions in both directions. Updating repository
consent requires stopping the broker and restarting both services with the
reviewed policy. Failed read-only native verifiers are collected only after
the durable repair decision and verified input artifact; authoring failures
and ambiguous native receipts remain retained for triage.

`compose.server.ai-test.yaml` is a **CI-only** overlay: the model protocol is
served by a deterministic, isolated HTTP fixture with no key or network
egress. The qualification submits two incompatible Python changes, deliberately
fails native verification, repairs, rejects a subsequent review, repairs
again and demands two fresh approvals. Passing this test establishes
controller/transport/recovery behavior, not semantic quality of a real LLM.
Production requires real model evaluations, organizational permission for
source transfer and a trusted project-specific verifier. Binary, rename,
delete/modify, multi-parent conflicts and over-limit context require explicit
operator resolution. The existing legacy Scope/Coordinator release gates
remain separate and are not closed by this feature.


### P0 — phone-addressed external AI resolver (no provider key on the server)

Instead of the API-model policy above, an operator can choose a dedicated
four-digit resolver phone. The policies are mutually exclusive:

```json
{
  "repositories": ["github.com/ORG/REPO"],
  "phone": "2990",
  "max_repair_cycles": 2,
  "timeout_seconds": 180
}
```

Use this object under `integration.ai`, with the same independent
`integration.verifier` policy. The phone cannot collide with a graph actor
or reviewer. Provision the phone with an individual role credential or
include it in the exact sequential session. The runtime exposes the
hash-bound repair request as its assignment (identity kind `resolver`),
with the same bounded, scanned base/parent/candidate text and rejection
feedback. The external worker may be a person, an AI already connected to
another service, or a test worker; nginx-qa does not need an OpenAI key.
The resolver must obtain and ACK the exact delivery, then submit
`{"assignment_id": "...", "proposal": {"edits": [{"path": "...",
"content": "..."}]}}` to its phone-specific whoami endpoint. Only the
controller constructs the unverified Git commit; it verifies the proposal
again, preserves ordered parents, schedules a separate native verification
and requires two fresh review approvals. Rejected verification/review
results create a new request and a new role grant within the same bounded
repair budget. Duplicate proposals are idempotent, different proposals for
the same request are rejected, stale requests and revoked scope/policy fail
closed, and finished proposal bodies are retired from SQLite. Binary,
structural and oversized context exclusions apply to phone requests too.
The API broker does not claim these requests or make provider calls for them.

Qualification: run `python -m unittest tests.test_managed_v3_native_protocol
tests.test_managed_v3_ai.PhoneResolverTests` in an isolated test environment.
The Server Edition CI also runs `python -m tools.smoke_managed_phone_sequence`
against disposable Compose containers with NGINX, the real C++ native
verifier and one launcher moving among worker, reviewer and resolver phones.
The synthetic worker intentionally produces an invalid combination, a
corrected combination rejected during review, and a final corrected
proposal. No provider credentials are used. This qualifies the external
agent transport and the safety/repair gate; it does not certify the semantic
ability of every possible external model. Direct OpenAI broker qualification
remains opt-in and requires the actual provider key if that deployment mode
is selected.

### Deterministic AI escalation and live-model qualification

Binary or invalid UTF-8 content, structural conflicts (including rename,
delete/modify and file-mode/type changes), unsafe paths, secret-bearing text
and context budget overflow are classified before model egress. The broker
returns a request-bound diagnostic; the controller blocks with
`OPERATOR_RESOLUTION_REQUIRED`, retaining ordered parents, seed and tokens.
These deterministic failures do not burn the model repair budget.

For opt-in real-model qualification, set the model and securely inject an
API key, then run from the repository root:

```bash
NGINX_QA_AI_MODEL=YOUR_APPROVED_MODEL python -m tools.qualify_managed_ai_real
```

The command reads `OPENAI_API_KEY` from its environment. Only a synthetic
Python configuration conflict is transmitted to the approved Responses
endpoint; no production repository content is sent or generated code
executed. It demands a second proposal after explicit independent feedback,
validates the final AST and original ordered Git parents, and fails nonzero
if the bounded real-model qualification fails. This is a focused live API
qualification; it complements the Docker fixture rather than replacing
project-specific semantic evaluation and native verification.

The `Managed security audit` workflow uploads full Bandit findings and
pip-audit dependency reports. It gates high-severity/high-confidence SAST
findings and unresolved SCA findings. Successful CI is not a proof of
absence of vulnerabilities.

## P0 — distributed Managed Runtime v3 (opt-in cluster authority)

The default Compose deployment described above remains single-host. Do not
start several copies of that SQLite authority on separate computers. The
cluster variant uses the same v3 graph, Scope Control, branch leases,
review/repair and publication logic over a separate **PostgreSQL authority**.
A native run's logical generation remains stable; its physical execution
can be replaced on another trusted Linux host.

### Topology and infrastructure contract

- Every **control host** runs `compose.cluster.control.yaml` (controller,
  private agent API and loopback agent-only gateway, optional publisher).
  Two or more may reconcile simultaneously. They share one dedicated
  PostgreSQL schema, the exact same authority UUID, workflow/role/session
  configuration, and a mounted shared artifact directory.
- Every **execution host** runs `compose.cluster.node.yaml` once, with a
  globally unique `NGINX_QA_CLUSTER_NODE` and explicit
  `NGINX_QA_CLUSTER_JOBS` (comma-separated reviewed native job IDs). A
  trusted host-side daemon polls the PostgreSQL queue, selects work fitting
  advertised free C++ slots and CPU/RAM/PID **ceilings**, and renews its placement.
  A slot with a larger cgroup than authorized is not compatible (identical
  interpretation to the native C++ pool). Scope and Coordinator authorization
  are rechecked transactionally before actual launch of a queued intent.
  Each host has its own pool, local state/work/result volumes and GC/quota
  watchdog. Native workers have no network, cluster credentials, database
  access, shared writable Git repository or remote publication credentials.
- This is not a new database replication or storage consensus engine. In
  production **provide a fenced, synchronously replicated PostgreSQL primary
  with a stable read-write endpoint and an HA POSIX artifact filesystem**
  with durable fsync, atomic link/rename and the same bytes on all hosts.
  Asynchronous loss of committed transactions, dual primaries, lost shared
  volume, or malicious trusted host administrators are outside the supported
  failure model. A plain single PostgreSQL container/shared local disk is
  sufficient only for disposable qualification, not production HA. Use
  `sslmode=verify-full`, private networks and appropriately scoped DB
  credentials. The trusted daemons (not the native jobs or external model)
  are part of the control-plane trust boundary.
- On every host use a private config directory with `authority.json`:
  `{"schema":"managed_cluster","authority":"UUID","dsn_file":"/cluster-config/dsn"}`.
  Generate the UUID once and keep it unchanged. The DSN is a separate
  private file; do not put real credentials in Git, images or logs.
  Provision/mount the shared artifact directory on every member with the
  native gate's existing ownership/mode (root:10001, 0770). Create the
  local trusted Docker network named by `NGINX_QA_CLUSTER_NETWORK`, with
  connectivity to the secured PostgreSQL endpoint. Set
  `NGINX_QA_CLUSTER_CONFIG_DIR` and `NGINX_QA_CLUSTER_ARTIFACT_DIR` to
  the absolute paths. Docker bind mount is just the mountpoint; it does not
  create a distributed storage system.
- Use the host-local HTTPS reverse proxy/load balancer in front of the
  loopback agent gateway. Health-check `GET /healthz` (database and policy
  readiness) and never automatically retry a mutation through another host.
  The gateway allowlists agent protocol routes,
  strips the private operator header, rejects internal/operator paths, and
  never retries mutating requests. Full legacy UI/admin/Scope operator
  actions must still go via the authenticated Server Edition application
  and its local private agent socket, not the restricted agent gateway.
  This Compose file does not provision a cross-host legacy UI/registry or
  an Internet-facing load balancer.

### Bring-up and migration

Build the exact same reviewed images on every node:
`docker build -f Dockerfile.server -t nginxqa-server:local .` and
`docker build -f Dockerfile.supervisor -t nginxqa-supervisor:local .`.
Use a dedicated DB schema and empty shared artifact authority. **Exactly
once**, on one control host, run:

```sh
docker compose -f compose.cluster.control.yaml run --rm --no-deps controller cluster-init
```

Then, for a fenced legacy cutover, use the existing `import --source`
with the private migration package mounted read-only. For a current v3
installation, drain/settle native work and broker/phone AI requests, take an
offline portable v3 backup (the directory containing the v3 SQLite database
and `artifacts/`), stop/fence all source writers and use
`cluster-import-snapshot --snapshot /private/backup --writers-stopped`
against an empty cluster. Existing terminal Git objects, graph history,
branch leases and delivery records are copied; temporary launcher grants are
revoked. A new cluster never adopts a local SQLite database in place, changes
the original backup or repeats the migration into a nonempty authority.
Mount the private snapshot with the appropriate volume flag. Use
`cluster-export-snapshot --snapshot /private/new-backup --writers-stopped`
after draining and stopping all writers for a portable logical backup.
Cluster physical placement history is separately retained in PostgreSQL;
perform coordinated PostgreSQL and HA-filesystem backups as well. The
old SQLite-only server backup path refuses to report a cluster backup.

Start controllers on separate hosts with
`docker compose -f compose.cluster.control.yaml up -d`, and start the
node stack on each execution host with
`docker compose -f compose.cluster.node.yaml up -d`. Configure max native
job wall time, local filesystem quotas and reserve as for Server Edition.
The node daemon will not admit new work without a fresh quota watchdog
status. A physical placement never copies live PIDs, dirty workspace state,
or private source host paths. The controller verifies the same committed
input bundle and exact sealed result on acceptance.

### Fencing, recovery and audits

Database advisory transaction locks serialize compound graph mutations;
shared unique branch leases and the existing remote-head CAS remain
mandatory. Policy hashes (workflow, agent auth, secret scan, native job inventory and publication)
are pinned in the database; mixed policy revisions fail closed. A
planned configuration change requires drained executions, stopped writers,
and `cluster-reconfigure --policy NAME --expect OLD_SHA256 --replace NEW_SHA256 --writers-stopped`
with exact hashes (workflow/publication hash = canonical JSON digest;
agent-auth = digest of `[roles,sessions]`; secret-scan = SecretPolicy digest;
native-jobs = `managed_v3_cluster.job_digest(manifest, jobs_root)`).
  The native job tree and executable bits are checked on each trusted node
  at startup and periodically; deploy identical reviewed images and immutable
  job mounts on every member.
It revokes outstanding temporary role/host grants. Recreate replicas with
the identical new config before resuming.

Native placement uses a **45-second database-clock lease**, up to three
physical placements per logical intent, and a distinct generation and
process ID for every epoch. Each physical run still has its configured
native retry/time/resource limits; the infrastructure replacement budget
is separate and bounded. Lease expiration or a hung native pool beyond the
finite execution deadline fences the previous placement; a new compatible host
starts from the immutable input, not a dirty remote directory. A partitioned
job may run locally until stopped or its wall deadline; its old receipt cannot
advance the workflow or publish. Returning host daemons stop revoked native
generations. Native receipts and checkpoint records retain physical epoch and
node identity. Sealed result files are physical-generation-specific,
non-overwriting, size-limited and fsynced before committing the receipt.
The controller independently hashes/scans the result, checks lineage, and
requires the same merge verifier/review gates as before.

Local GC verifies archived artifacts before collecting accepted native
workspaces. Shared result exchange files are counted in the artifact quota;
only archived or proven reaped/fenced result copies age out. Dirty abandoned
authoring work from a lost epoch is retained for investigation rather than
silently deleted, and local quota admission prevents unlimited use; a host
operator must review/remove abandoned work or replace its isolated volume.
Hard quotas still require separately bounded host filesystems.

### Automatic placement of external phone agents

The previous fixed `token_sha256` session configuration is supported.
For automatic distribution among independent trusted launcher computers in
cluster mode, define a session with `workers` instead of
`token_sha256`:

```json
{
  "build-review": {
    "project": "1234",
    "sprint": "EXACT_IMPORTED_SPRINT_ID",
    "phones": ["2864", "2891", "2892", "2990"],
    "workers": {
      "computer-a": "SHA256_OF_COMPUTER_A_SEQ_KEY",
      "computer-b": "SHA256_OF_COMPUTER_B_SEQ_KEY"
    }
  }
}
```

Each computer has its own private random `seq.` key; a worker can be
eligible for multiple sessions with the same identity and credential.
Different sessions in one sprint must reserve disjoint phone sets. The
cluster chooses a live eligible session automatically when the launcher
asks “Кто я?”. A unique worker lease (90 seconds, database clock) keeps
one physical launcher on one session while other computers can pick
different sessions. A new host receives a fresh assignment-bound capability
on takeover; the old host's grant and unacknowledged receipts are revoked.
An already-authorized task can be safely rediscovered with the new
capability, but old results are rejected. Physical AI worker processes do
not receive the launcher key. Use `SequentialClient(origin, launcher_key)`
without repository/project for automatic placement; call `whoami()`,
acknowledge the assignment/scope and run the external worker within
`with client.keepalive(): ...`, then submit. The trusted launcher periodically
renews the lease, and discards submissions on loss. Without a live AI runtime
on the computers no actual AI is created by the scheduler. Two reviewer
phones played by one physical model are not independent judgment; keep their
worker pools disjoint when independent review is required.

Phone AI resolution (`integration.ai.phone`) is the supported key-free
cluster resolver. Direct paid model broker mode is explicitly rejected in
the cluster controller; it remains available in the single-host variant.

### Qualification boundary

The real PostgreSQL service regression covers cross-replica agent delivery,
concurrent placement, controller replacement, loss and stale receipts,
cancellation, pooled launcher takeover, and portable state transfer. The
separate `Managed v3 distributed cluster qualification` workflow exercises
two independent Compose control stacks and two independent C++ native node
stacks, including abrupt loss of one controller/node and verified recovery
on the second. These are distinct containers/volumes on one CI runner, not
independent physical machines. Production release still requires a
multi-machine acceptance run with the actual synchronously replicated DB,
storage fencing, network partition and TLS/load-balancer configuration,
hard per-node quotas, operator UI authentication and chosen real external
agent runtime. A healthy cluster does not by itself waive earlier legacy
compatibility/production provider gates.

### P0 — online cluster sprint intake (web / Telegram / HTTP)

After the PostgreSQL authority has been installed, enable the optional
`intake` profile on every operator replica. It is a **separate** operator
service, not an agent endpoint. The old standalone v2 web, API and
Telegram import paths are unchanged. On a cluster, use the same managed
Git start contract; raw unversioned/legacy sprint JSON alone is not enough
to authorize a Git source or assign its branches and is explicitly
rejected rather than silently launching v2 on a controller.

1. Copy `deploy/cluster/intake/intake.example.json` to a private directory
   as `intake.json`. Set a unique, strong random operator credential per
   project (only its SHA-256 is stored in this file); set the allowed
   repository aliases and their trusted HTTPS/SSH transport addresses (no plaintext HTTP or git protocol).
   Each replica must use the same config. For private Git repositories
   set an `env:NAME` credential reference and supply the existing Git
   credential-provider JSON in that environment variable using a private
   deployment override. Do not embed tokens in URLs or commits.
2. Prepare phone roles or project-specific pooled launchers, with
   `"sprint": "*"` for a pool that can accept future sprints. A wildcard
   is permitted only on the PostgreSQL cluster and only with per-worker
   keys. It never authorizes a phone outside its project, and cannot
   overlap fixed or other wildcard phone pools for that project. Every
   agent/reviewer phone in an admitted manifest must have an explicit
   configured role. Only the operator's pinned native job policy can
   start native programs; embedded manifest host process commands are
   rejected.
3. Start the service (use the normal cluster DB/artifact/role settings):
   ```sh
   export NGINX_QA_CLUSTER_INTAKE_CONFIG_DIR=/private/cluster/intake
   docker compose -f compose.cluster.control.yaml --profile intake up -d
   ```
   Open `http://127.0.0.1:8027/` locally, or expose it through your
   authenticated TLS operator reverse proxy / load balancer. Never
   publish the internal application port directly. Supply the project
   phone and operator key, upload the JSON below, and click **Запустить**, or use **Загрузить и запустить** to activate in
   one confirmed request. If uploading the managed manifest itself, enter
   its approved repository alias, ref, path and stable request key.
   Credentials are not saved in browser storage. Use a bounded private
   `intake-work` volume, resource limits, and the existing shared-artifact
   quota; the scratch free-space reserve is checked before preparation.
4. Commit the managed manifest in the approved repository. The same JSON
   can be uploaded from the operator web UI or sent as a JSON document in
   Telegram:
   ```json
   {
     "project_id": "9002",
     "request": {
       "repository_id": "main",
       "ref": "refs/heads/main",
       "manifest_path": "orchestration/sprint.json",
       "idempotency_key": "sprint-2026-12-28-01"
     }
   }
   ```
   An optional `manifest` object in the wrapper must match the manifest
   actually committed to Git. A request key must stay the same on retry;
   changing its payload is a conflict. You may provide the canonical
   four-field request directly to the project-scoped API as before.
   `POST /api/v1/projects/9002/sprints/start-from-git` activates immediately
   (201 initially, 200 for replay, unchanged v1 success schema).
   Managed JSON is also accepted on `/agents/import` and
   `/actors/import` under that project. All operator API routes require
   `Authorization: Bearer <project-operator-key>`.
   `POST /pending-sprints` stages; `GET /pending-sprints` lists;
   `GET /pending-sprints/{id}` shows a receipt;
   `POST /pending-sprints/{id}/start` activates;
   `GET /sprints` shows cluster sprint history (all project-scoped).
5. For Telegram configure `telegram.webhook_sha256` (digest of the
   webhook secret), `telegram.bot_token_file` (e.g.
   `/intake-config/bot-token`, readable only by the service), and
   each project's `telegram_senders` list of exact integer
   `{"chat_id":123,"user_id":456}` pairs. Register the bot's HTTPS webhook
   with the matching secret at `/api/v1/telegram/agents/sequential` or
   `/api/v1/telegram/agents/parallel` (historical parallel aliases accepted).
   The uploaded descriptor is staged; the bot returns the full
   `/start_sprint 9002 intake-…` command for explicit activation. Matching
   webhook and sender authorization are mandatory before document download;
   the Bot API uses a fixed TLS origin. Telegram retries cannot create a
   second sprint and update IDs cannot be rebound to different requests.
   Notifications are retried by replaying the webhook if delivery fails;
   Telegram message delivery itself is not exactly-once.

Preparation uses a private temporary directory and the existing strict
Git/schema/workspace preflight, pinned immutable manifest/source commit,
and history secret scan. It never runs a live v2 supervisor or exposes a
v2 queue. The shared PostgreSQL fenced activation atomically commits the
sealed sprint/package, initial assignment and branch leases, approved
native entry jobs and exact response. A competing activation of the same
project cannot create a second active sprint. An interrupted controller leaves an activating receipt; every intake
replica checks orphaned starts with a non-waiting PostgreSQL advisory lock
and a new durable generation, without stealing a live activation or
starting a merely uploaded sprint. A recoverable preparation error leaves
a retryable pending receipt for explicit replay; a changed Git ref after source pinning is blocked, not
silently imported. Unreferenced immutable bundles after a rolled-back
transaction are handled by the existing artifact GC. Local scratch is
removed after the attempt or on the next preparation by that replica.
Portable cluster snapshots retain intake receipts and update deduplication
records. Stop all writers, including intake replicas, before portable
export or policy reconfiguration.

The PostgreSQL integration tests exercise real Git repositories and
multiple operator replicas. The Compose qualification checks separate
operator services over real HTTP along with the existing native node
failover. Real Telegram/Bot credentials, organization Git repositories,
and physical multi-machine deployment acceptance remain environment
qualification gates; they are not required to run the automated tests.

## P0 — Kubernetes / K3s (additional distributed deployment profile)

The optional Kubernetes deployment uses the **same** v3 PostgreSQL authority,
artifact format, assignment leases, role/phone/session protocol, merge gates,
intake receipts, review quorum and GC as `compose.cluster.control.yaml`.
No migration, fallback to SQLite or new registry is performed by a Deployment.
The existing Docker Compose profiles and commands are unchanged.

```text
          existing agents / operator UI / Telegram webhook / API
                                |
                 authenticated TLS ingress (operator-owned)
                                |
               Kubernetes / K3s (trusted control namespace)
               agent gateway + private socket | intake replicas
               controller replicas            | optional publisher
                                |
                      HA PostgreSQL + shared RWX artifacts
                                |
           physical Linux host A             physical Linux host B
           compose.cluster.node.yaml         compose.cluster.node.yaml
           isolated native C++ slots         isolated native C++ slots
```

**Security boundary:** only the trusted control plane runs inside Kubernetes.
The C++ PID-1 executor/supervisor expects its own PID namespace, finite cgroup
CPU/memory/PID limits, zero swap and an isolated network namespace. A standard
Pod, or a NetworkPolicy alone, does not satisfy these proofs. Do not run native
slots as ordinary/privileged Pods, mount the Docker socket, relax the supervisor,
or execute a sprint in the trusted controller. Existing native node stacks
still register with the authority and are distributed/fenced/fail over exactly
as before. Existing external agents may run on other machines or in their own
properly isolated execution environments.

### Infrastructure and input contract

- A dedicated Kubernetes namespace with Pod Security Admission `restricted`;
  Linux nodes, functioning NetworkPolicy enforcement and CoreDNS using the
  standard `k8s-app=kube-dns` label. The qualification tests exercise actual
  kind Kubernetes and K3s via k3d (v1.32 API baseline). Deploy production on
  a maintained Kubernetes/K3s release; do not use the CI cluster for production.
- A pre-provisioned PostgreSQL HA endpoint, matching authority UUID/schema,
  TLS certificate validation and a private DSN file, as in distributed Compose.
  A pre-existing filesystem PVC with **ReadWriteMany** and resilient backing
  storage, mounted onto the same artifact filesystem on native execution
  hosts. The volume root must already be `root:10001`, mode `0770`.
  The init container verifies this without chown/chmod or fsGroup rewriting.
  K3s's default local-path storage is not a multi-node HA RWX filesystem.
  A per-Pod SQLite DB, emptyDir artifact store, independent disk copies, or
  production hostPath PV is not supported. Real infrastructure HA, backups,
  capacity and restoration remain operator responsibilities.
- Reviewed server image built from `Dockerfile.server` and the existing
  NGINX gateway image; pin image digests in production. The profile neither
  provisions the database nor changes existing data.
- File-backed Secrets / ConfigMaps below. Use immutable, versioned resource
  names and trusted operators; private source files outside Git. The server
  cannot read Secret objects via Kubernetes API. Credentials are materialized
  from kubelet projections into per-Pod private ordinary files (0400, containing
  dirs 0700), preserving the existing readers' anti-symlink checks. Changing a
  Secret/ConfigMap in place is not a live credential rollover; restart Pods
  from reviewed versioned references after applying the existing policy-change
  procedure.

| Reference in values | Required keys | Optional keys |
|---|---|---|
| authority_secret | authority.json, dsn | ca.pem, client.crt, client.key |
| workflow_config | workflow.json | — |
| scan_config | policy.json | — |
| agent_secret | roles.json | sessions.json |
| intake_secret (opt-in) | intake.json | bot-token, explicitly listed intake_files |
| publisher_secret (opt-in) | targets.json | explicitly listed publisher_files |

The authority JSON is unchanged: `authority`, `schema`, `dsn_file`
(`/cluster-config/dsn`). Any DSN TLS paths refer to the private files in
`/cluster-config`. The Telegram config's `bot_token_file` points to
`/intake-config/bot-token`. Publication credentials and known-hosts paths
refer to `/publication/<filename>`. For intake's existing env-backed Git
credential reference use `intake_env` with `QA_GIT_*` environment names and
Secret key references, never values. The operator must configure appropriate
HTTPS/SSH and Telegram destinations in `git_egress_cidrs`; only intake and
publisher receive TCP 443/22 egress. Specify database CIDRs and port explicitly.
The namespace has default-deny ingress/egress, plus scoped DNS, DB and
specified ingress namespace allowances. No internet egress to an LLM is
required by this profile.

### Deploy

From the checked-out reviewed commit, copy
`deploy/kubernetes/values.example.json` to a private operator config. Edit
image references, existing claim, Secret/ConfigMap names, database CIDRs,
ingress namespaces and opt-in components. The renderer is standard Python and
outputs deterministic Kubernetes JSON, with no Helm or cluster credentials.

```bash
# First verify the active kubeconfig/context; never run startup on an
# unintended cluster.
kubectl config current-context
python -m tools.render_managed_kubernetes --config values.json --phase namespace | kubectl apply -f -
# Use the namespace and versioned names from values.json.
kubectl -n nginx-qa get pvc qa-v3-artifacts
kubectl -n nginx-qa get pvc qa-v3-artifacts -o jsonpath='{.status.phase} {.spec.accessModes} {.spec.volumeMode}'
kubectl -n nginx-qa create secret generic qa-v3-authority \
  --from-file=authority.json=/private/authority.json --from-file=dsn=/private/dsn
kubectl -n nginx-qa create configmap qa-v3-workflow --from-file=workflow.json=/private/workflow.json
kubectl -n nginx-qa create configmap qa-v3-secret-policy --from-file=policy.json=/private/policy.json
kubectl -n nginx-qa create secret generic qa-v3-agent-auth --from-file=roles.json=/private/roles.json
# Optional intake profile as in the example:
kubectl -n nginx-qa create secret generic qa-v3-intake --from-file=intake.json=/private/intake.json
```

Include the additional key files when using their features. Mark the
Secret/ConfigMap objects immutable using your provisioning process; never
commit rendered secrets or use `kubectl apply` with plaintext Secret manifests
stored in last-applied annotations. The renderer emits references only.

**New empty authority only:** run the explicit bootstrap Job once, after
provisioning the claim and authority input. Skip this step entirely when using
an existing cluster authority.

```bash
python -m tools.render_managed_kubernetes --config values.json --phase bootstrap | kubectl apply -f -
kubectl -n nginx-qa wait --for=condition=complete job/qa-v3-bootstrap --timeout=180s
```

Bootstrap is a single-attempt Job; a failed or interrupted initialization
requires inspection of both DB and artifact marker before attempting any
repair. The existing authority is never reset or automatically adopted.

```bash
python -m tools.render_managed_kubernetes --config values.json --phase deploy | kubectl apply --dry-run=server -f -
python -m tools.render_managed_kubernetes --config values.json --phase deploy | kubectl apply -f -
kubectl -n nginx-qa rollout status deployment/qa-v3-controller
kubectl -n nginx-qa rollout status deployment/qa-v3-agent
kubectl -n nginx-qa rollout status deployment/qa-v3-intake  # if enabled
kubectl -n nginx-qa get pods -o wide
# Local operator access; ClusterIP only by default:
kubectl -n nginx-qa port-forward svc/qa-v3-intake 8027:8081
# In another terminal for the unchanged agent API:
kubectl -n nginx-qa port-forward svc/qa-v3-agent 8025:8080
```

The existing web UI, HTTP endpoints, role-token session flow and Telegram webhook
are unchanged. For remote clients use an operator-maintained authenticated TLS
reverse proxy in an explicitly permitted ingress namespace. Route the operator
and agent services separately; do not expose the private Unix-socket API or
bootstrap job. No NodePort, LoadBalancer or public Ingress is created by default.
Protect Kubernetes Secret storage with encryption at rest and restrict admin
access (namespace operators can ultimately access the trusted plane).

Controller and publisher readiness verifies the authority marker and pinned
policy digests. Agent and intake use the existing HTTP health checks; the
gateway has access to the socket and its own configuration only, not the
artifact mount, database DSN or agent credentials. All Pods use non-root
UID/GID 10001, disabled service-account token mounting, dropped capabilities,
read-only root, RuntimeDefault seccomp and CPU/RAM/ephemeral-storage limits.
Private scratch is removed with the Pod. These storage limits are scheduling/
eviction controls, not hard per-process disk quotas; native execution quotas
remain on the existing Compose execution hosts. The shared artifact budget is
the existing v3 quota and GC, not multiplied per replica.

Each enabled role defaults to two replicas, with a PodDisruptionBudget and
preferred host anti-affinity. For required distinct physical scheduling set
`require_distinct_hosts: true` and supply enough eligible nodes: a rolling
update then replaces at most one replica at a time without requesting a spare
node. A single-replica strict placement may briefly be unavailable during a
planned update. PDBs do not protect against involuntary failure. Multiple Pods
alone do not make the database, storage, API server or physical hosts HA.

### Upgrade, rollback and coexistence

Use identical reviewed policy content, authority UUID and artifact mount in
Kubernetes and Compose. The existing policy pins reject mismatches. Safe
scaling/Pod replacement does not move Git branches or reset assignments.
When changing pinned policies, stop all writers (including Compose nodes,
intake, publisher and external admission) and use the existing offline
`cluster-reconfigure`/snapshot procedures; then deploy the matched
configuration. Reverse rollout by stopping the Kubernetes Deployments and
starting the previous compatible Compose control services with the same
authority. Do not remove the PVC or DB. Skipping an optional service in a new
render does not delete a previously deployed service: explicitly scale/delete
that Deployment/Service/PDB if intentional. Never prune the namespace as a
migration/rollback mechanism.

### Qualification gate

`test_managed_v3_kubernetes.py` checks renderer and projected-file contracts
on the normal matrix. `.github/workflows/managed-kubernetes.yml` builds the
real server and native images and runs `tools.smoke_managed_kubernetes` on
both kind and K3s. The lab uses a disposable PostgreSQL instance and hostPath
PV shared by simulated nodes on one CI host, **not** a production HA storage
implementation. The smoke checks actual default-deny network enforcement,
the private gateway, credential isolation, cross-Pod intake idempotency
after abrupt Pod loss and real native Compose host failover while a controller
Pod is removed. The final Git result and review quorum must be preserved.
A physical multi-machine cluster, independent storage/database failover, real
Telegram credentials and the organization's Git remotes still require
environment-specific acceptance. No new external LLM API key is required.

## P0 — Temporal Digital Twin Engine (optional)

Temporal twins are an independent, additive subsystem. Existing Compose, native
workers, Coordinator, Git registry and Kubernetes managed-cluster entry points
are not replaced. The twin engine models a graph of independently deployable
modules; it is not a simulator of human physiology or a medical diagnostic tool.

### Authority, timeline and evidence

- The distributed authority is PostgreSQL, schema `qa_temporal_twin`, pinned to
  an explicitly generated authority UUID. Initialization is explicit and refuses
  an unrecognized existing schema. SQLite is available **only** as a local
  single-file development authority. No silent fallback or shared SQLite PVC.
- Each operation creates a SHA-256 content-addressed snapshot with parent ID,
  logical event time, recorded time, actor and graph. Reads verify the digest.
  Graph evolution requires the expected head, rejects dangling links and
  preserves the history, including retired modules and their artifact references.
- The `actual` branch accepts observations from authenticated, scoped sources.
  Observation time and ingestion time are distinct. Late observations are
  recorded, but cannot replace a newer measurement or resurrect a removed node.
  Ordering is deterministic by observation time, source ID and event ID.
  Retries with the same request/event identity return the original snapshot;
  conflicting reuse is rejected. The engine does not claim external source
  accuracy or authenticity beyond its credential and validation checks.
- Simulation branches fork a designated snapshot; forecasts create distinct,
  immutable branches. Neither can replace actual observations. The initial
  deterministic baseline is two-point linear extrapolation on numeric
  same-source, same-unit evidence from the same node incarnation. It uses at most
  16 requested targets, scans at most 64 ancestors per target, caps the future
  horizon at 30 days, reports the model and evidence IDs, and marks predictions
  unvalidated with unquantified uncertainty. Insufficient or incompatible data
  fails closed. It does not require an OpenAI key or claim biological accuracy.
- Per-twin snapshot, graph, branch and request limits bound operations. The
  append-only history does not silently delete evidence. Operators must plan
  database storage, backup/restore and retention externally; these limits are
  not a complete medical records retention or cryptographic audit-signing system.

### Local API and live ingestion

Set `TWIN_AUTHORITY_ID` (new UUID), `TWIN_SQLITE_PATH` (absolute path) or
`TWIN_DB_DSN_FILE` (absolute path containing PostgreSQL DSN), and
`TWIN_POLICY_FILE` (absolute path to policy JSON). Run:

```sh
python -m nginx_qa.temporal_twin_http init
python -m nginx_qa.temporal_twin_http serve --host 127.0.0.1 --port 8085
```

The policy contains an `actors` object. Each named actor has `role` (admin,
reader, source, operator or module), `enabled`, `twins` (explicit twin IDs)
and `sha256` (hash of a unique, random bearer token, not the plaintext token).
Optional `expires_at` is UTC. A source also requires a `scope` mapping node IDs
to allowed metric IDs; module credentials require one node in `scope` and
allowed `branches`. Tokens must be at least 32 characters. Do not put private
measurements, secrets or identifying medical information in Git, Kubernetes
spec/status, ConfigMaps, command lines or logs.

Authenticated API paths (relative to `/v1/twins/{twin}`):

| Method and path | Purpose |
| --- | --- |
| POST root | Create observed graph: request_id, time, graph |
| POST /branches/{branch}/evolve | CAS graph evolution: request_id, expected_head, time, graph |
| POST /observations | Source-scoped event: event_id, observed_at, node, measurements, optional expected_head |
| POST /fork | Create simulation branch: request_id, base, branch |
| POST /forecast | Create forecast branch: request_id, base, branch, time, targets |
| GET /branches/{branch}/head | Read current immutable snapshot ID |
| GET /branches/{branch}/history | Paginated lineage |
| GET /snapshots/{id} | Read snapshot |
| GET /branches/{branch}/plan | Operator-safe plan of module aliases and snapshot ID |
| GET /snapshots/{id}/nodes/{node} | Scoped model projection, not the full twin |

Example graph and observation (synthetic data only):

```json
{"nodes":[{"id":"sensor","kind":"model","module":"reference","params":{"version":1}},{"id":"analysis","kind":"model","module":"reference","params":{}}],"edges":[{"from":"sensor","to":"analysis","relation":"feeds"}]}
```

```json
{"event_id":"sample-001","observed_at":"2025-01-01T00:00:00Z","node":"sensor","measurements":{"signal":{"value":10,"unit":"units"}}}
```

Graph parameters and optional artifact/sprint refs describe input/provenance;
they are not code, commands, proof of review, or credentials. Existing agents
can publish approved graph revisions using an authorized admin adapter. Normal
source adapters may only submit observations, not mutate architecture.

The generic JSONL source adapter accepts one complete event per newline, resumes
from an atomically saved cursor, binds its cursor to the spool identity, twin
and endpoint, and replays safely after interruption. Partial lines wait for
completion; rotated/truncated spool files are blocked. Use a separate spool and
cursor per source stream; rotate offline with a verified delivery checkpoint.
The producer must be trusted, authenticated, consented and responsible for
format conversion, validation and anonymization of its sensor, text, visual or
medical-file inputs. No external source is configured by default.

```sh
python -m tools.sync_temporal_twin --watch --endpoint https://twin.example.invalid \
  --twin demo-001 --token-file /private/source-token \
  --spool /private/observations.jsonl --cursor /private/observations.cursor
```

Use TLS for any external link. There is no write-back/actuation path to the
original, no automatic treatment, no unreviewed ingestion of sensitive files,
and no automatic medical prediction. Use authorized data sources and protect
the database, backup storage, source spool and API with appropriate access
controls and encryption.

### Kubernetes Operator (Kubernetes and K3s)

The declarative `TemporalTwin` custom resource
(`twins.nginxqa.io/v1alpha1`) selects a twin, branch and optionally a pinned
snapshot. Without a pin, it follows the branch head. Reconciliation is
idempotent and converges after process loss. Deployments are namespaced,
owner-UID scoped, and each module receives its own least-data snapshot
projection and credential. Removed nodes cause their owned Deployments to be
deleted; old immutable snapshots remain queryable. Unrecognized module aliases
block reconciliation; observations cannot supply executable images, mounts,
commands or privilege flags. CR status reports target and active snapshot and
readiness; readiness is deployment health, not scientific validation.

Copy `deploy/temporal-twin/values.example.json` to a private site-specific
config, generate a fresh authority UUID, set reviewed image references
(prefer digest-pinned images), actual database/API CIDRs and ports, and select
the namespace. The database must be provisioned separately. Apply in phases:

```sh
python -m tools.render_temporal_twin --config values.json --phase namespace | kubectl apply -f -
# Provision immutable, versioned DB (dsn), policy (policy.json),
# operator (token), node (token) Secrets and catalog (modules.json) ConfigMap.
python -m tools.render_temporal_twin --config values.json --phase bootstrap | kubectl apply -f -
kubectl -n temporal-twin wait --for=condition=complete job/temporal-twin-bootstrap --timeout=180s
python -m tools.render_temporal_twin --config values.json | kubectl apply -f -
# Create the twin through authorized API first, then apply the CR.
kubectl apply -f deploy/temporal-twin/twin.example.json
```

The default names are in the renderer; each node Secret name is computed
by `credential_name(twin_id, node_id)` in `temporal_twin_operator.py`. The
catalog example describes a read-only reference worker. Its only function is
to fetch the pinned projected state and expose health; real model containers
must implement the desired simulation/model functionality, expose the approved
health endpoint and be reviewed before catalog admission. The catalog, CR write
permissions, namespace administrators and operator image are privileged trust
boundaries. RBAC alone does not sandbox a compromised Deployment creator; use
admission controls, trusted signed images and namespace isolation in production.
No operator direct Secret-list/read or arbitrary Pod-create permission; module
pods do not mount Kubernetes service account tokens. NetworkPolicy effectiveness
depends on CNI support; the renderer provides deny-by-default rules and explicit
allowed traffic. Internal API traffic uses plaintext in the private namespace;
use a properly configured authenticated encrypted ingress/service mesh for
production sensitive data. Policy/catalog changes require coordinated trusted
rollout (including all API replicas) for consistent revocation; drain in-flight
requests before changing authority credentials. API replicas share PostgreSQL;
DB high availability/backup and infrastructure capacity remain deployment
responsibilities. Operator is one reconciler replica restarted by Kubernetes,
not an independent consensus service.

### Qualification

`tests/test_temporal_twin.py`, `tests/test_postgres_temporal_twin.py`, and
`tests/test_temporal_twin_operator.py` cover ledger, concurrency/replay,
auditability, source scope, branch isolation, forecast bounds, spool and
reconciliation. `.github/workflows/temporal-twin.yml` includes a dedicated
real PostgreSQL job and disposable three-node Kubernetes (kind) and K3s (k3d)
jobs with the actual Server Edition image. The smoke exits on failed assertions,
including API replacement/replay, operator replacement, dynamic modules,
unapproved aliases, forecast separation, and restricted credentials. It never
uses real personal data or production credentials. Existing matrix and security
workflows remain required; record their results for the exact candidate SHA
before considering integration.

### Optional automatic time/state evolution

A trusted rules controller can follow the **observed logical clock** and
measurement conditions, without direct physical commands or AI-generated
execution. Copy `deploy/temporal-twin/rules.example.json` to private reviewed
configuration and specify the exact predecessor and successor graphs, minimum
logical timestamp, and conditions on a named source, metric, unit, freshness
and numeric comparison. Acyclic chains are checked in full. All conditions
must match current evidence; missing, old, incompatible or nonnumeric
measurements cannot trigger a change. A concurrent observation invalidates
the compare-and-swap, so decisions are reconsidered on the new head. A
successfully applied graph no longer matches its predecessor and will not
reapply following restart. Observations exactly at a node activation boundary
are retained but not applied, because their incarnation is ambiguous.
The rule controller does not grant source tokens structural write privileges;
use a separate trusted admin identity scoped to that twin and pre-provision
reviewed catalog entries and node credentials for all prospective graph nodes.

```sh
python -m tools.advance_temporal_twin --watch --endpoint https://twin.example.invalid \
  --rules /private/approved-rules.json --token-file /private/evolution-token
```

The clock advances with recorded observations or authorized evolution, not by
assuming that wall-clock time proves the original has changed. Rules execute
only approved topology transitions, not arbitrary code or clinical decisions.
The Kubernetes Operator follows the resulting observed snapshot and provisions
its graph independently. Forecasts remain separate, on-demand snapshots;
hypothetical new topology can be tested by forking a simulation branch.

### Windows regression hardening discovered during Temporal Twin qualification

The matrix exposed an intermittent legacy supervisor failure: the Windows
Toolhelp parent-ID snapshot can contain a cycle after reuse of an exited
parent's PID. Windows documents that a numeric parent ID can refer to a newer
process, and creation times distinguish that case. The supervisor still
rejects incomplete and unverifiable ancestry, including self-cycles; it now
accepts a multi-PID cycle only when all process objects are pinned by query
handles and exact creation FILETIMEs prove a parent younger than its child.
**Every PID visited in the original snapshot remains protected**; no signal
permission or protected PID is removed, and the Linux path is unchanged.
Tests cover missing/equal timestamps, self-cycles, the verified stale-ID
case, the unproven case, and real service ancestry. Reference:
https://learn.microsoft.com/windows/win32/cimwin32prov/win32-process#properties

### Synthetic organism continuity qualification

The integration branch descends from the existing distributed runtime and
Temporal Twin authority (commit `9db6cbd6b57caedfd7d9b0ed09c5d58267f41b0d`).
It deliberately does not replace the PostgreSQL authority or the production
Operator with the independently developed SQLite implementation in draft
PR #21. SQLite is limited to the standalone local qualification.

Run after installing `requirements-dev.txt`:

```sh
python -m tools.demo_temporal_twin_organism --directory ./synthetic-person-run
```

The output directory must not exist. The scenario uses real existing
authenticated API handlers, the JSONL spool bridge and the reviewed rule
controller over in-process test transport. Four synthetic observations drive
five software graph stages (1, 3, 5, 8 and 10 nodes), creating nine immutable
actual snapshots. SHA-256 artifact references are checked against local
synthetic files; replay, historical simulation fork, separate forecast,
least-privilege projections and reopening the local authority are checked.
The production workload compiler renders ten Deployment documents; it does
not apply them to a cluster. CI also executes the scenario against real
PostgreSQL through the inherited StoreContract, and retains the existing
kind/K3s production-image reconciliation and failover smoke.

The controller now exposes a read-only diagnostic through
`python -m tools.advance_temporal_twin --inspect --endpoint ... --rules ...
--token-file ...`. It reports `WAITING_TIME`, `WAITING_EVIDENCE`, `READY`,
`COMPLETE` or `UNPLANNED_GRAPH`; missing/incompatible/stale evidence is
described by required source, metric, unit and freshness, without returning
measurement values. The diagnostic is not authorization or automatic
notification delivery. `advance_once` uses the same evaluation and still
requires the compare-and-swap against the observed head.

Limitations: the named organ components and logical dates are illustrative,
not a model of human biology. The forecast is unvalidated synthetic
two-point extrapolation. No medical data or physical-world actuation is
used. A SHA reference is not an artifact storage service. A `sprint_ref`
is provenance, not evidence of two independent native Review decisions;
an automated proven native-sprint-to-twin publication gate, actual agents,
clinical validation (if ever applicable), real original data and protected
artifact delivery remain separate qualifications. No claim of production
readiness follows from this synthetic run.

## P0: Digital Twin Game and reviewed evolution

This is additive to the existing Temporal Twin and Managed Runtime v3;
it is not a second scheduler, Git registry or database authority. The P0 scope
includes the following four subsystems:

| Subsystem | Contract |
|---|---|
| Game Interface | Same-origin /game; scoped player and separate source; historical selection, structured model editing, scenario status |
| Evolution Sprint Controller | Deterministic Git task commit, existing cluster Intake, native agent identities/rework, exactly two decided distinct reviewers, terminal Git bundle verification |
| Organ Model Framework | Dimensionless synthetic genome/heart/lung/neural/liver/kidney/support response functions with synchronous feedback and pinned node projections |
| Evolution Scenario Registry | Immutable SHA-256 JSON artifacts in existing twin transactions, version lineage, bounded scenario count, approved selection, separate simulation branches |

### Activate

For an existing authority, run the additive migration explicitly:

```sh
python -m nginx_qa.temporal_twin_http init-game
TWIN_GAME_ENABLED=1 python -m nginx_qa.temporal_twin_http serve
```

Use the existing TWIN_AUTHORITY_ID, TWIN_DB_DSN_FILE and TWIN_POLICY_FILE
configuration. SQLite is a local lab only. The player policy role has exactly
one twin, an explicit enabled/expiry flag and no authority to write actual
observations or reviews. Source identities separately authorize exact nodes and
metrics. Give the player/source credentials only to the authorized person.
Serve the game behind trusted TLS and a restricted ingress. Tokens stay in
the browser memory, not cookies, local storage, Git or URL. Do not put
medical or personal data into this synthetic game or the task project.

For a new local, isolated demonstration (the correction queue remains pending
unless a real cluster Intake is configured):

```sh
python -m tools.demo_temporal_twin_game --directory ./synthetic-game
```

Open http://127.0.0.1:8085/game and read the local player.token / source.token
files. The game is not exposed publicly by this command.

### Evolution controller and approved private task repository

The bridge runs on the existing trusted control plane, with the same
/managed-v3, /managed-artifacts, /workflow, /agent-auth, /intake-config and
/intake-work mounts and cluster authority configuration as Intake. It needs
the twin authority configuration too. No network credential or model API key
is sent to a worker by the bridge. Configure a dedicated PRIVATE Git repository
with a reviewed immutable template commit and allowed repository alias in
Intake. Use the explicit publication credentials documented in the existing
publication section. Do not target the product repository or main. Copy
deploy/temporal-twin/evolution.example.json to a private config; replace all
placeholders. The template must contain orchestration/sprint.json, one
write-enabled build node with DONE terminal transition, two independent
reviewers with distinct IDs and phones, and the normal coordinator contract.
Use existing managed_workspace_v1 schema and approved native job/phone
configuration. The template must not already contain twin-evolution-task.json
or twin-evolution-result.json. The build task instruction must require reading
the task file, exercising the synthetic organ model and writing the reviewed
result file with the same scenario, request_sha256 and exact requested graph.
A review agent must check the artifact and model before authorizing it.

```sh
python -m tools.run_temporal_twin_evolution \
  --config /private/evolution.json --policy /private/twin-policy.json --watch
```

Each synthetic task is an immutable deterministic commit on
refs/heads/twin-evolution/<scenario digest>, based on the pinned template.
The importer uses the rewritten source ref, unique agent/reviewer branches
and pinned task-file SHA; existing history scanner and Intake fences remain
in force. Unknown commit outcomes replay the same request. A divergent branch
is not overwritten. Only bounded, structured synthetic organ IDs and numeric
parameters are exported; the original observation, actual snapshot, actor,
credentials and medical data are never written to the task repository.
Existing Managed Runtime has automatic rework on rejection. The bridge reads
the durable native intake receipt, terminal result, exact bundle digest,
distinct reviewer decisions and Git task/result marker before an atomic
simulation append. Revoked/expired player policies stop new dispatch and
publication; already started native work may finish but will not be published
by the bridge. As for existing policy, use synchronized rollout and drain
in-flight requests when revoking access.

A result must exactly match the requested graph. Arbitrary agent-produced code,
network destinations or images are never automatically executed by the twin
operator. A new model implementation needs separately reviewed code/image
qualification and trusted catalog admission. No clinical validity is claimed.

### Scenarios and models in Kubernetes/K3s

Set game_enabled=true in the existing render configuration. After bootstrap
(or against the preserved authority) render and apply phase game, wait for
the temporal-twin-game-migration Job, then render phase deploy. The game API
enables only when the migration is ready. A TemporalTwin CR with
spec: {twinId: synthetic-person, branch: game, followGame: true} follows only the
selected, approved simulation snapshot. Existing CRs keep their behavior.
Use approved catalog entries for each desired organ module, with the existing
server image and command python -m nginx_qa.temporal_twin_worker; the worker
recomputes its synthetic outputs before becoming ready. Preprovision each
node's credential, scoped to that twin and node with branches: [] and
game_scenarios: true for approved scenario projections only. All catalog and
credential provisioning is trusted operator work. Missing entries or secrets
block readiness; no user-supplied Pod specs are accepted. Selection replays an
older immutable scenario without overwriting history. The operator retains
its original ownership checks, resource quotas and retirement lifecycle.

### Qualification and limitations

The SQLite and real PostgreSQL suites test missing/invalid data, replay,
scope, revocation, two-review gate, immutable artifact integrity, lineage,
feedback cycles, and simulation/actual separation. The dedicated PostgreSQL
qualification drives a Chromium browser, real Git and real v3 Intake, phone
discovery and ACK, rejection/rework and two review approvals; worker outputs
are deterministic synthetic fixtures (no external LLM provider calls).
The kind/K3s smoke uses a separate explicit trusted test fixture for the
approved game scenario, then exercises actual operator/reconciler and organ
workers; this is separate from the native bridge test, not a single combined
production deployment. Inspect results for the exact commit. Real individual
data, real independent AI workers, clinical model validation, encrypted
medical-data storage and production network/identity/consent governance are
external qualifications, not established by this synthetic P0.


### Player dashboard and architect view (P0 interaction refinement)

The same `/game` entry point now offers an illustrated reference body with
interactive model hotspots, a model inspector and explicit simulation-only
editing; the illustration is a static educational guide, not a depiction of
the person's age, clinical state or actual deployed Pods. Presence indicators
are taken from the selected snapshot graph, not from the picture. The time
controls navigate the actual ledger in chronological order (up to the
existing history API's 100-record limit); reviewed simulations remain
separate. Compare two snapshots by model kind, parameters and edges.
The scenario view reports the authoritative pending/submitted/applied/blocked
states, and only applied scenarios can be selected for reconciliation.

The observation screen continues to use its separately scoped source key.
The architect view displays the selected immutable graph, branch, parent and
snapshot digest. Git result commit, bundle digest, native sprint binding and
reviewer IDs come from the existing admin-only proof artifact. The existing
plan endpoint returns desired Kubernetes state for an admin/operator, not
live Pod health. Active phone assignments and credentials remain in the
native Runtime interface and are not fabricated or disclosed by the game.
Keys stay in page memory, privileged key inputs are cleared after each
request, logout clears the session, and no third-party requests, analytics,
localStorage, or sessionStorage are used. All visual assets are bundled with
the application; `img-src 'self'` is added to the existing restrictive CSP.

The browser qualification now checks wrong credentials, origin isolation,
mobile width, timeline controls, a hotspot-driven proposal, a real native
review/rework cycle, comparison of the actual and approved snapshot,
privilege denial and authorized proof/plan inspection, selection and logout.
The same synthetic person and existing managed authority are used; clinical
validation, live independent LLM agents and real personal-data deployment
remain outside this interface qualification. Desktop/mobile screenshots
are emitted by the Temporal Digital Twin workflow.


### Educational life course from one cell to adulthood (P0)

The game now includes a `human-education-v1` course, with ten immutable
milestones: cell, division, early embryo, organ formation, fetus, birth,
infancy, child, teen, adult. The teaching dates are logical offsets after the
chosen observed single-cell snapshot; the stage labels, offsets, signal
graphs and dimensionless calculations are deliberately simplified. For broad
developmental context only, see MedlinePlus Fetal development:
https://medlineplus.gov/ency/article/002398.htm and NCBI Bookshelf
Embryology, Week 1: https://www.ncbi.nlm.nih.gov/books/NBK554562/.
Neither source validates this computational curriculum.

GET /v1/twins/{twin}/game/development/{snapshot} returns the server-owned
course, selected stage, immutable chosen ancestry, next-stage diff and
review status. POST /v1/twins/{twin}/game/development accepts ONLY request_id
and base from a scoped player; no stage, time, graph or reviewer authority
may be provided by a client. The course starts from an observed genome-only
organ-model snapshot. Only an applied native-reviewed stage can serve as
the next simulated milestone. Existing generic scenarios stay compatible;
manual parameter corrections that keep the curriculum topology, parent and
time window retain the stage, while other edits are separate free experiments.
Duplicate pending/applied transitions are rejected under the existing
authority write lock; exact request replay returns its original scenario.
A blocked transition can be retried with a fresh request. A course cannot
skip stages or advance beyond adult. Stage provenance is committed only in
the reviewed simulation snapshot and is revalidated before publication.
The original actual ledger is unchanged. The native task marker includes
course/stage/transition and the bounded synthetic graph; no original anchor
or real timeline/observations are exported to Git. Existing legacy task
markers remain byte-compatible when no development metadata is present.

The organ catalog expands to 17 distinct synthetic response models across
the course (maximum simultaneously 17, adult 16). The placental model and
incident edges retire at birth; lungs and other models retain their identity,
parameters and earlier history. Adult has 47 directed signal links, not a
physiological network. Continuing models inherit previous parameters with
a bounded maturation increment and preserve active_since. All quantities
stay in [0,1], no physical or clinical units, no predictions of health.
The player opens the Development tab, selects a saved stage, previews the
next models/edges, submits the existing managed sprint and refreshes to open
the next approved snapshot. Stage artwork is illustrative, not person data.

For a trusted Kubernetes catalog render:
`python -m tools.render_temporal_twin_life --image <trusted-server-image>`.
This produces only the public module catalog (use approved digest-pinned
image in real deployment); the existing operator's scoped per-node token
and Secret provisioning remains mandatory. Provide all 17 approved aliases
before enabling the course in a cluster. An operator following a game CR
reconciles each verified stage and retires the temporary component; it must
not create workloads for a pending or unapproved stage.

Qualification: SQLite and PostgreSQL exercise the full nine-transition path,
replay, concurrent duplicates, invalid scopes/skip, blocked retry, immutable
history, correction inheritance, all model outputs and catalogue. The real
native test drives the existing browser, Git, intake, phone worker and two
reviewers on every stage, including the original separate rejection/rework
experiment. kind/K3s qualification independently uses explicit trusted review
fixtures to reconcile scoped real workers at all ten stages and check
retirement and immutable actual history. Fixture agents do not call a real
LLM; clinical validation, real personal-data deployment, and independently
deployed LLM workers remain separate external qualifications. The local
demo can queue proposals but cannot approve them without the native Runtime.


### Reference physiology (P0 extension)

See [Temporal Twin reference physiology](TEMPORAL_TWIN_PHYSIOLOGY.md) for
source mappings, equation units, the adult reference laboratory, scientific
limitations and the external phone-agent qualification command. New game
scenarios bind an independent versioned physiology calculation to the
existing native task/commit/two-review gate; historical proposals and
snapshots remain replayable. The game distinguishes reviewed reference
artifacts from previews. The numerical models are educational reference
equations with synthetic inputs, not clinically validated patient models.


## P0 local Temporal Twin appliance

For the single-computer installer and launcher, including read-only import of an
existing game, dedicated PostgreSQL native authority, distinct phone roles,
loopback-only game, optional local Ollama and private backup, see
[Local Twin Launcher](LOCAL_TWIN_LAUNCHER.md). This is an additional deployment
profile; it does not change production transport, authentication or cluster
contracts. Qualification of real local models and the target desktop is separate
from reference-executor regression.
