# nginx-qa Server Edition (Docker Compose)

This deployment is separate from the [SQLite quickstart](DOCKER.md). It is a
single-host, multi-replica server installation: NGINX, two nginx-qa replicas
by default, PostgreSQL 16 (the **only** live authority), Redis 7.4 wakeup
streams and their SQL outbox relay, a native C++ execution authority and [isolated managed executor pool](MANAGED_POOL_SERVER.md), Prometheus and Grafana. No Docker socket,
host source tree or database port is exposed. All published ports bind only
to host loopback. Application containers run as UID 10001 with a read-only
root filesystem; the PostgreSQL application role is not a superuser.

It does **not** claim PostgreSQL/Redis will reduce RAM versus SQLite.
The current PostgreSQL adapter still serializes compound writes, and this
Compose stack shares host-local state/locks. It is not a high-availability
multi-host deployment. The new native Managed Process Supervisor executes
operator-allowlisted Linux jobs in its own container (see [native supervisor](MANAGED_SUPERVISOR_SERVER.md)).
The legacy Python managed sprint orchestration, its host-specific workspace/port/health
contracts, scope/independent prompt archive deployments, external Telegram/tunnels,
and host-native child execution are not enabled by this configuration.

## 1. Create credentials and run a fresh server

Use current Docker Engine/Desktop in Linux-container mode and Compose v2.
Clone the repository and execute commands from its root. The first build
downloads dependent images/packages. If Python 3 is available:

```sh
python tools/create_server_env.py
```

This creates `.env.server` (excluded from Git) with four independent random
passwords, a separate supervisor administrator token, and two replicas. It will not overwrite an existing file. Without
host Python, create `.env.server` manually with four different randomly
generated passwords, at least 24 characters each:

```dotenv
NGINX_QA_DB_ADMIN_PASSWORD=REPLACE_WITH_UNIQUE_RANDOM_SECRET
NGINX_QA_DB_PASSWORD=REPLACE_WITH_ANOTHER_RANDOM_SECRET
NGINX_QA_REDIS_PASSWORD=REPLACE_WITH_ANOTHER_RANDOM_SECRET
NGINX_QA_GRAFANA_PASSWORD=REPLACE_WITH_ANOTHER_RANDOM_SECRET
# Optional for HTTP control; use an independent random token (32+ characters).
NGINX_QA_SUPERVISOR_TOKEN=REPLACE_WITH_INDEPENDENT_RANDOM_TOKEN
NGINX_QA_REPLICAS=2
NGINX_QA_WORKERS=1
```

Protect this file (on Unix, `chmod 600 .env.server`); never commit it. Docker
operators can inspect container environments, so give Docker access only to
trusted administrators. For production use an external secret manager with
a separately reviewed deployment. Do not change the database password in
this file and expect an existing PostgreSQL volume to rotate credentials.

```sh
docker compose --env-file .env.server -f compose.server.yaml up -d --build --wait
```

- Application: http://localhost:8025 (proxied through NGINX).
- API documentation: http://localhost:8025/docs.
- Grafana: http://localhost:3000, login `admin`, password from `.env.server`.
  Open the **nginx-qa Server Edition** dashboard in the nginx-qa folder.
- Prometheus: http://localhost:9090.
- [Native supervisor](MANAGED_SUPERVISOR_SERVER.md): compatibility executor; empty job allowlist by default.
- [Native managed pool](MANAGED_POOL_SERVER.md): two independently limited, isolated executors and a C++ placement authority.

Ports may be changed with `NGINX_QA_SERVER_PORT`,
`NGINX_QA_GRAFANA_PORT` and `NGINX_QA_PROMETHEUS_PORT`. If the SQLite Lite
installation is active, choose another application port. Some older Git
mappings are associated with the HTTP request port; review them before
changing the public port on an established installation.

The server is accessible only on loopback by default. Legacy application API
routes are not universally authenticated. For remote clients, deploy a
separately reviewed, authenticated TLS gateway; **do not** change this file to
bind the raw API or Prometheus to a public address. Private repository
credentials must be provisioned separately, not placed in Git URLs/images.

## 2. Import an existing 434 MB legacy registry

**Actual production data is not shipped in this repository or the image.**
The import accepts a directory containing a consistent offline legacy snapshot
with `port_git_map.json` (required), optional `project_sprints.json`,
`pending_project_sprints.json`, `conversation_log.jsonl`,
`runtime_state/queues/*.json`, `runtime_state/scheduled_tasks.json`,
and recognized auxiliary files/directory bindings (agents, email routes,
specializations, attachments, screenshots, evidence). Host-specific prompt
settings are replaced with Linux-container defaults; old generated prompt
files outside the recognized paths, managed workspaces, scope control and
independent archives are not imported.

1. Stop **all** writers to the original registry and make a verified offline
   copy. Never mount the only production copy read-write.
2. Use a **new** Server Edition Compose project/volumes. Do not run the full
   stack before importing: initialization creates an empty authority, and
   the importer will refuse to overwrite it.
3. Start only the private database/cache and build the administration image:

```sh
docker compose --env-file .env.server -f compose.server.yaml build bootstrap
docker compose --env-file .env.server -f compose.server.yaml up -d --wait postgres redis
```

4. Supply the absolute path to the offline snapshot in a read-only mount
   (replace `/absolute/path/to/snapshot`; on Windows use an absolute
   Windows path, e.g. `D:/offline-snapshot`, with Docker Desktop access):

```sh
docker compose --env-file .env.server -f compose.server.yaml run --rm --no-deps -v "/absolute/path/to/snapshot:/import:ro" bootstrap import --source /import --writers-stopped
```

The import:
- Copies and hashes the original files in bounded chunks.
- Uses the existing **streaming** JSON/JSONL → SQLite v4 offline migrator.
- Uses the existing SQLite → PostgreSQL COPY migrator (ordered row-count
  and SHA-256 verification of all 14 authoritative tables).
- Activates the PostgreSQL marker only after validation. Source file
  identities and mandatory ACK v4 checks remain in force.
- Retains the intermediate SQLite file as a **pre-cutover snapshot** in
  `/data/registry.sqlite3` (never a live fallback). The import report is
  stored in `/data/import-report.json`.

Allow disk headroom for source copies, the SQLite intermediate, PostgreSQL,
WAL, and backups. The 434 MB size is not the post-migration database size or
RAM requirement. The user must confirm the actual snapshot is offline; the
volume lock independently excludes Compose-hosted app/relay writers.

5. Start the complete stack and inspect the status:

```sh
docker compose --env-file .env.server -f compose.server.yaml up -d --wait
docker compose --env-file .env.server -f compose.server.yaml run --rm --no-deps bootstrap status
```

If the source has an existing `.nginx-qa-registry-authority.json` marker,
it is **rejected**. It may be an already migrated SQLite/PostgreSQL authority
with newer changes than its legacy JSON. Do not delete/edit the marker to
force import. Use the existing [qualified SQLite → PostgreSQL
migration](POSTGRES_REDIS.md) on the original host with matching source
identities, or a Server Edition backup/restore if already using this edition.
A general portable export of an arbitrary previously migrated non-Compose
authority is not implemented here. Failed imports intentionally leave their
working state for investigation; use a different fresh target for retries,
not volume deletion on a production system.

## 3. Scale the server

Set `NGINX_QA_REPLICAS=2` (or more, after load testing) in `.env.server`.
Default one Uvicorn worker per container makes each replica's monitored RSS
meaningful. Reapply Compose:

```sh
docker compose --env-file .env.server -f compose.server.yaml up -d --wait
```

NGINX resolves the shared app service DNS dynamically and does not retry
requests (even GET task claims may mutate state). SQL owns queue payloads,
leases, ACK, schedules, history and checkpoints; Redis is a bounded,
authenticated wake-hint transport. Redis loss does not discard tasks.
Multiple replicas use the same PostgreSQL authority and local state volume.
Each worker has an up-to-eight-connection pool; size PostgreSQL connection
capacity and process count together. See [POSTGRES_REDIS.md](POSTGRES_REDIS.md)
for serialization and measured scaling limits. Do not put the state volume
on a network filesystem or distribute replicas across independent hosts.

## 4. Monitoring

Prometheus scrapes a bounded exporter every 15 seconds and discovers app
replica IPs through DNS. The Grafana dashboard shows:
- HTTP, PostgreSQL, Redis, NGINX availability and HTTP probe latency;
- SQL queue counter values (without reading task bodies);
- PostgreSQL database size and connections, Redis memory and wakeup stream
  entries, and pending SQL outbox hints;
- NGINX connections/request rate, app process RSS and CPU time.

No Docker socket or host cgroup access is needed. PostgreSQL database bytes
are not process RSS; Redis memory is Redis-reported used memory. If more than
one Uvicorn process is used per container the individual worker sampled by
an HTTP scrape can vary, so do not interpret it as aggregate container RSS.
Use `docker stats --no-stream` to inspect container memory. Prometheus data
is retained for up to seven days / 1 GB. Monitoring dashboards and retention
are operational data, not part of the application backup. The supervisor's
local job state, pool placements, manifest and work volumes are also separate from the registry backup;
restoring the registry does not automatically resume external process execution.

## 5. Backup and restore

Backups are **offline, consistent** snapshots, not a background live snapshot
or a high-availability replica. The initializer, app, relay, import, backup
and restore coordinate with a shared/exclusive kernel lock. No backup or
restore can proceed while any Compose app or relay process holds its lock.

Stop the service writers (scheduled jobs stop with app containers):

```sh
docker compose --env-file .env.server -f compose.server.yaml stop nginx app relay
docker compose --env-file .env.server -f compose.server.yaml run --rm --no-deps bootstrap backup --name nightly-001
docker compose --env-file .env.server -f compose.server.yaml up -d --wait
```

The backup is a new `nightly-001.tar.gz` in the dedicated `server-backups`
volume. A PostgreSQL **16** custom-format `pg_dump`, legacy state and generated
prompts, authority identity and per-file SHA-256/size manifest are included.
The stale intermediate SQLite snapshot and import report are not included.
Duplicate names and live writers are rejected. The printed archive SHA-256
can be recorded outside Docker. A local named volume is not disaster recovery:
export the archive to an independently protected disk/location, using a
shell that preserves binary stdout (bash or modern PowerShell; on older
Windows PowerShell use cmd.exe for binary redirection):

```sh
docker compose --env-file .env.server -f compose.server.yaml run --rm -T --no-deps bootstrap export nightly-001 > nightly-001.tar.gz
```

Backups may contain sensitive project information. Restrict archive
permissions, encrypt off-host backups, and protect credentials separately.
You may schedule the above stop/backup/start sequence in an OS scheduler
during an approved maintenance window, using unique names, failure alerts
and separate retention policies. Automatic downtime is intentionally **not**
scheduled by default.

### Restore test / disaster recovery

Restore **only to a fresh server-data volume and a fresh PostgreSQL schema**.
Use a separate Compose project name for a rehearsal. Never restore on top of
an active installation. The restore validates archive paths (no links,
traversal or duplicate members), every checksum and the authority identifier.
It applies the PostgreSQL dump in one transaction, copies validated state,
then rebinds only the recorded filesystem source identities to the newly
created files. It verifies both SQL authority gates before publishing the
marker. Application payloads, checkpoints, counters and receipts are not
rewritten. Trust only archives exported by your own installation: the
manifest detects corruption, not a malicious party who can replace the
archive and recompute its hashes.

Example (the archive is in an absolute host directory):

```sh
docker compose -p nginxqa-recovery --env-file .env.server -f compose.server.yaml up -d --wait postgres redis
docker compose -p nginxqa-recovery --env-file .env.server -f compose.server.yaml run --rm --no-deps -v "/absolute/path/to/backups:/import:ro" bootstrap restore --archive /import/nightly-001.tar.gz --confirm-empty
```

Stop the old gateway or choose a separate set of published ports using the
environment variables in section 1 before starting the recovery gateway:

```sh
docker compose -p nginxqa-recovery --env-file .env.server -f compose.server.yaml up -d --wait
```

Verify status, projects, queues, schedules, history and ACK before switching
traffic. A partial restore requires investigation and a fresh target; it is
never automatically adopted or overwritten. Redis and metrics are
recreated (Redis contains no exclusive task data). `docker compose down`
preserves volumes, but **`down -v` destroys all data and local backups**.

## 6. Qualification

The Server Edition GitHub Actions workflow builds the actual image and uses
real PostgreSQL/Redis/NGINX/Prometheus/Grafana containers. It generates
a 434,000,000-byte synthetic 100-project registry, plus independent JSONL,
queue and schedule fixtures; verifies the 14-table manifests and immutable
source hash; exercises HTTP with two replicas, mandatory ACK and retry after
restart, 1,000 POST/GET/ACK cycles and Redis outage; inspects the monitoring
dashboard; backs up and restores into a separate project/volumes, then
claims and acknowledges the original pending task. It does not use the
user's actual 434 MB production data. See the linked CI run for actual results.
