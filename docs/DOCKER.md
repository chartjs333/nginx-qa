# Docker Compose quickstart

This is a **new, single-host nginx-qa installation**, using the authoritative
SQLite registry and paged runtime v4 with mandatory ACK. It starts the browser
UI, HTTP API, queue scheduler and persistent history without installing Python,
Git, SQLite, PostgreSQL or Redis separately on the host.

## 1. Start

Install an up-to-date Docker Desktop (Windows/macOS) or Docker Engine with the
Compose v2 plugin (Linux). Docker must run **Linux containers**. The build uses
a multi-architecture Python base image and does not force x86-64; use a
supported x86-64 or ARM64 host. Internet access is needed for the first build.

From this checkout:

```sh
docker compose up -d --build --wait
```

Open **http://localhost:8025** (API documentation: http://localhost:8025/docs).
The first start initializes an empty registry, applies the existing offline
migration to schema v4, and sets the sequential prompt paths to Linux paths
inside the volume. Subsequent starts validate the authority rather than
recreating it. Use the UI to register your own project/Git context and agents.
No example project, user, credential or production registry is seeded.

The Compose port is published only on host loopback. The service has APIs
without universal authentication; **do not expose it directly to the LAN or
Internet**. An authenticated reverse proxy and an access-control review are
required for remote use. Telegram, external tunnels and email delivery are
not configured in this quickstart.

## 2. Everyday commands

```sh
docker compose ps
docker compose logs -f nginx-qa
docker compose stop
docker compose start
```

To update an existing checkout after reviewing the changes:

```sh
git pull
docker compose up -d --build --wait
```

`docker compose down` removes containers but keeps the named data volume.
**Do not use `docker compose down -v` unless you intend to permanently delete
all data in that installation.** Keep the same checkout/project name (Compose
uses it to name its volume), or explicitly use the original Compose project
name with `docker compose -p NAME ...`.

## 3. Configure

Optional Compose variables can be set in a local `.env` file next to
`compose.yaml` (do not commit secrets):

```dotenv
NGINX_QA_PORT=8025
NGINX_QA_WORKERS=1
```

The first changes the host port, not the internal container port. If the port
is occupied, choose another unused port and open that URL. Since some legacy
Git mappings are keyed by the request port, review such mappings before
changing ports on an established setup.

The second controls Uvicorn processes in the **same** container. Start with
one worker to minimize RAM; multiple processes share the same SQLite volume.
For example, set `NGINX_QA_WORKERS=2` and rerun
`docker compose up -d --build --wait`. Do not scale replicas with separate
SQLite volumes or share the SQLite database over a network filesystem.

Agents must use the existing lease/ACK transport: a claim without
`lease_seconds` returns HTTP 428; acknowledge with the returned receipt at
`/api/v1/queue-deliveries/ack`. Lease expiry permits redelivery.

## 4. Where your data lives

The Docker-managed `nginx-qa-data` volume is mounted at `/data`.

| Container location | Stored data |
|---|---|
| `/data/registry.sqlite3` | Registry, checkpoints, runtime queues, scheduled tasks and history |
| `/data/legacy/` | Authority marker, immutable migration inputs, configuration, agents, attachments and other mutable files |
| `/data/prompts/` | Generated sequential prompts and latest responses |

Application code/templates are packaged under `/app` and the container
filesystem is read-only. The service runs as a non-root user, UID/GID 10001.
It does not mount the host's Docker socket or host source trees.

The build context excludes root-level live data, environment files, Git
history and logs. Don't put secrets or live project documents inside the
packaged source directories (`prompts/`, `nginx_qa/`, `schemas/`).

### Existing installations and backups

This quickstart deliberately does **not** import data from your host checkout
or a real registry automatically. A nonempty volume without a valid authority
marker, a missing database, a changed migration source, or an older runtime
schema causes a startup failure rather than silent regeneration.

For a pre-existing registry (including the 434 MB registry), stop all writers,
make verified backups and rehearse the procedures in
[TRANSACTIONAL_REGISTRY.md](TRANSACTIONAL_REGISTRY.md) and
[POSTGRES_REDIS.md](POSTGRES_REDIS.md). The Docker authority requires its
exact container paths and source identities (including filesystem identity);
a raw copy of another installation's SQLite database and JSON files is not a
supported portable restore. Use the offline migration/recovery process against
copies and verify the resulting container-local data before switching traffic.
Do not copy a live SQLite database without its WAL or reset a failed volume.

## 5. Scope and limitations

- This quickstart uses SQLite (not a PostgreSQL/Redis cluster), optimized for
  a single computer. The existing PostgreSQL + Redis deployment and migration
  procedures are separate; see [POSTGRES_REDIS.md](POSTGRES_REDIS.md).
- The managed workspace/process supervisor is not enabled by this Compose
  configuration. Its staging/managed root isolation, dedicated HTTP endpoint,
  credentials, child port allocation and OS-specific process resource limits
  still require a separately qualified configuration. Linux-container mode
  does not provide Windows Job Object limits. Do not weaken those checks.
- Host files are not visible in the container unless explicitly mounted.
  For ordinary projects use Git remote URLs; private repositories require
  an independently configured credential mechanism. Do not embed tokens in
  URLs or bake them into the image.
- Compose health checks use a bounded database-backed queue listing, not
  just a TCP port.

The CI workflow builds the image, starts the actual Compose service, exercises
the browser/API and queue lease, recreates the container with the same volume
and two HTTP workers, then checks redelivery, rejection of stale ACK receipts
and successful ACK. The local bootstrap tests check concurrent initialization
and fail-closed recovery boundaries.
