# Remnexa / Brain Memory: local installation and operation

This is a local alpha delivery of Brain Memory, also named Remnexa. It is not a
hosted SaaS or a claim of production readiness. Python 3.14 and PostgreSQL 17
are required. The runtime database role must be neither SUPERUSER nor BYPASSRLS.
Use the existing repository's `brain-fabric` and `brain-data` sibling packages.

For application developers, use the [client quickstart](CLIENT_QUICKSTART.md),
[API reference](API_REFERENCE.md) and [authentication guide](AUTHENTICATION.md).
This page is the operator runbook.

## Install

From `brain-memory` in the monorepo:

```sh
uv sync --frozen --extra server
uv run --frozen remnexa init --directory /absolute/private/remnexa \
  --tenant your-organization --database-file /absolute/private/runtime-dsn
uv run --frozen remnexa init-db --directory /absolute/private/remnexa
uv run --frozen remnexa init-transport --directory /absolute/private/remnexa \
  --database-file /absolute/private/admin-dsn
```

DSN files contain PostgreSQL connection strings and must be private. `init`
creates private configuration, server-side key digests and `owner.token`. The raw
key is never printed. Existing installations are not reset. `init-db` is additive;
`init-transport` invokes the existing Fabric administrative schema installer.
The application uses the runtime credential only. No identity bootstrap SQL is run.

`serve` binds `127.0.0.1` by default. Any other `--host` is refused unless
`--public` is passed and every configured key has an issued credential; keep a
TLS reverse proxy in front of a public bind.

### Container (one command)

The compose installation enables both channels. The owner key gets content
rights (`content_*` with a binding to all objects). The `claims` worker runs
document claim extraction, then embeddings (`nomic-embed-text`, pulled in host
Ollama), then the vector sweep. To switch the vector channel off explicitly,
set `REMNEXA_EMBEDDING_MODEL=` (empty) before the first `up.sh`. Claim search
then stays lexical.

Requires Docker with Compose v2, `openssl`, `python3` (for the check), and Ollama
on the host with the configured model (`ollama list`; default
`qwen3.5:4b-q4_K_M`, override with `REMNEXA_MODEL`). From the monorepo root:

```sh
brain-memory/deploy/up.sh        # secrets, build, migrate, start, wait healthy
brain-memory/deploy/check.py     # live, ready, ingest → model → cited search → erase
```

`up.sh` generates the Postgres admin and runtime passwords once in
`deploy/secrets/` (0600, git-ignored). It builds `remnexa:local` from the monorepo
root, then runs these services:

- `postgres` (pgvector image). On first start it creates the `brain_app` role
  (NOSUPERUSER, NOBYPASSRLS) and the `vector` extension.
- `setup`, one shot. It runs `remnexa init` and writes `local_model` into the
  installation, then runs `init-transport` with the admin DSN and `init-db`.
  Re-running it keeps the existing installation.
- `api` and `worker`. They start only after `setup` succeeds. Each runs as a
  non-root user with a read-only root filesystem and no capabilities.
- `link`. It owns the network namespace shared by `api` and `worker`. It
  publishes the API on `127.0.0.1:${REMNEXA_PORT:-8811}` only, and forwards
  `127.0.0.1:11434` inside that namespace to the host's Ollama
  (`MODEL_UPSTREAM`, default `host.docker.internal:11434`). The engine accepts
  models only on loopback.

The owner key is copied to `deploy/secrets/owner.token`. Stop with
`docker compose -f brain-memory/deploy/compose.yaml down`. Add `-v` only to
destroy all data. Verified on macOS with Docker Desktop 29.4 against an empty
environment: volumes, secrets and image removed, then `up.sh` and `check.py`
passed. Not verified on Linux: there, host Ollama must listen on an address the
`host-gateway` reaches.

In `config.json`, configure `local_model` with a model reported by `ollama list`:

```json
"local_model": {
  "model": "qwen3.5:4b-q4_K_M",
  "url": "http://127.0.0.1:11434",
  "timeout_seconds": 90
}
```

That exact model was installed in the development environment; another machine
must verify its own installed models. No implicit download or paid provider is
used. Only loopback HTTP is accepted. Requests record the installed model digest.
Without this setting, originals still persist, lexical retrieval works, and
processing reports `memory.unavailable`; it does not pretend a template is AI.

The source API accepts UTF-8 text up to 20,000 characters per version. Current
semantic extraction accepts up to **4,000 UTF-8 bytes** to avoid silent model
context truncation; longer sources stay in the journal with a visible processing
error. Production chunking and multimodal extraction are pending. Markdown is
text. PDF, images, audio and video are not parsed by this delivery.

## Run

```sh
uv run --frozen remnexa serve --directory /absolute/private/remnexa --port 8811
uv run --frozen remnexa worker --directory /absolute/private/remnexa \
  --namespace default --key-file /absolute/private/remnexa/owner.token
```

Server: `http://127.0.0.1:8811`. Schema: `/openapi.json`. Liveness:
`/health/live`; authenticated readiness: `/health/ready`. Loopback, one process,
per-key rate limit and bounded request bodies. TLS and reverse proxy policy are
an operator responsibility before any network exposure.

Worker startup reconciles originals whose publication was interrupted. Completed
jobs do not call the model again. A failed job is retried explicitly by re-sending
the identical `PUT /journal/{source_id}` request, then processing it. Failed jobs
remain visible. A restored pending/running job is marked
`restore_requires_requeue`, so the operator explicitly queues it again.

### Consolidation (short-term → long-term)

```sh
W="python -m brain_memory.interfaces.work_cli --directory D --namespace work --key-file D/owner.token"
$W init                 # installs work, claim and consolidation storage (FORCE RLS)
$W consolidate          # queue one pass and run it now (no model)
$W consolidate --consolidation-model   # optional: local model proposes, grounding decides
$W decisions --after 0  # append-only decision log, JSON lines
$W longterm             # long-term records visible now, with open conflicts
```

Input: curated records of kind `raw`, `episode` and `intention` without a final
decision. Every record gets one closed decision (`promote`, `merge`, `keep`,
`expire`, `conflict`) and a closed reason. Short-term records are never changed.
An accepted Activity `task.completed` event queues a pass in the same
transaction once both storages are installed. `run` also handles queued passes.
There is no scheduler. The log is readable at
`GET /v1/namespaces/{ns}/consolidation/decisions`; there is no HTTP or MCP trigger.
Forgetting a source record hides every long-term record built from it, at every
`known_at`. Erasing a source removes its evidence, and records left without
evidence are deleted. The log keeps identifiers only. Its append-only trigger
rejects UPDATE/DELETE; removing a tenant's rows needs a superuser session with
`session_replication_role = replica`.

## API flow

Every private request uses `Authorization: Bearer <contents of owner.token>`.
All paths below start with `/v1/namespaces/default`.

1. `PUT /journal/session-1` with
   `{"revision":1,"text":"Mira owns Project Orion.","event_time":"2021-01-01T00:00:00Z"}`.
   The original is durable before model work; response includes job status.
2. Worker processes it, or call `POST /process` once for a controlled demo.
3. `GET /jobs` shows usage, source, result IDs and sanitized errors.
4. `POST /search` with `text`, `valid_at`, `known_at` and optional `semantic:true`.
   The answer contains quoted claims and exact source hashes, not an invented
   narrative. Model claims are labeled `reported_candidate`.
5. `GET /sources/session-1?revision=1` opens the original. `GET /history` pages
   through all revisions; pass the last `after_id` and `after_revision` to continue.
6. `POST /methods`, `POST /outcomes`, `POST /methods/select` demonstrate method
   candidates, explicit outcome feedback and condition-aware reuse.
7. `POST /resolutions` records an explicit choice between competing claims with
   a source and reason. The server owns resolution knowledge time.
8. `DELETE /sources/session-1` removes its live text and dependent projections and
   leaves a non-content tombstone against replay. It requires `forget` permission.

The older `/records`, `/recall`, `/remember` and `/records/{id}/forget` APIs remain.
Their 1000-record snapshot limit is separate from journal history.
`forget` excludes curated records from recall; it does **not** physically erase
originals. Use source deletion when erasure is intended.

## Credentials and shared applications

Add explicit namespace grants and a distinct `credential_ref` under a new key ID
in operator configuration, then restart the server. Different applications can
share a namespace only if deliberately granted access. Owner/workspace/scope are
server configuration, never document instructions or request-supplied permissions.

```sh
uv run --frozen remnexa issue-key --directory /absolute/private/remnexa \
  --key-id application --output /absolute/private/application.token
uv run --frozen remnexa rotate-key --directory /absolute/private/remnexa \
  --key-id application --output /absolute/private/application-new.token
uv run --frozen remnexa revoke-key --directory /absolute/private/remnexa --key-id application
```

Rotation and revocation are checked on every HTTP request and worker iteration.
Config-grant changes require restart. There is no billing or paid-key issuance.

## Recovery

```sh
uv run --frozen remnexa export --directory /absolute/private/remnexa \
  --namespace default --output /absolute/private/memory-backup.json
uv run --frozen remnexa import --directory /absolute/private/restore-target \
  --namespace default --input /absolute/private/memory-backup.json
```

Export needs `can_export`; import also needs write permission. Initialize the
fresh target schema first with the same namespace identity. Import is atomic and
rejects a populated target, mismatched identity, invalid source hashes or missing
claim evidence. This is a logical namespace backup, not a replacement for the
operator's PostgreSQL backups/WAL policy. Current import limit is 256 MiB; export
materializes the namespace, so very large archives need the planned streaming
format. Raw keys and database credentials are never in the archive.

Keep archives private and set backup retention deliberately. Deleting live data
cannot erase an old offline backup. Before serving a restoration from an older
backup, apply the latest erasure records; retain a separate current erasure export
under operator control. Automated backup tombstone reconciliation is pending.
The Fabric queue carries IDs and provenance, not original text; its immutable
operational audit has a separate retention policy.

## Backup and restore (compose stack)

The logical `export`/`import` above refuses namespaces with content (the compose
installation enables content), so the compose stack is backed up as a whole:

```sh
brain-memory/deploy/backup.sh [dir]   # pg_dump -Fc + /data/remnexa tar + secrets + SHA256SUMS
docker compose -f brain-memory/deploy/compose.yaml down -v   # only for a real restore
brain-memory/deploy/restore.sh <dir>  # empty stack only: checksums, pg_restore, data, up.sh
brain-memory/deploy/check.py
```

The backup directory (0700) contains every live original, the database
passwords and the installation directory with key digests. Store and retain it
as you would the database itself. `restore.sh` refuses to run while the stack's
volumes exist, and it stops on the first `pg_restore` error.

Verified with `examples/demo/restore_check.py`. Two journal sources and two
documents were seeded, one of each was erased, then each backup was restored
into an empty stack:

- **Backup taken after the erasure.** Kept records are back. Erased records stay
  gone from search and from their GET endpoints.
- **Backup taken before the erasure.** The erased records **come back**. There is
  no automatic erasure reapplication yet. After such a restore the operator must
  repeat every erasure issued since the backup:
  `DELETE /sources/{id}` and `DELETE /content/asset/{id}`. Keep that list
  outside the backup. Repeating the two DELETEs was verified to remove them
  again.
- **Vectors.** Erasure removes claims and their vector mappings at once. The
  pgvector rows are queued and deleted by the `claims` worker's sweep only 1 hour
  after erasure (fixed grace period). A backup taken inside that hour therefore
  contains the vectors, unreachable by search, until the restored worker sweeps
  them.


```sh
uv run --frozen ruff format --check .
uv run --frozen ruff check .
uv run --frozen mypy
uv run --frozen pytest
uv run --frozen pytest -m integration
```

The integration suite requires the local `fabric` database, runtime `brain_app`
role and local Ollama model. There are no skips hiding missing services. Data are
synthetic; each fixture uses a unique tenant. The test client currently reports
one upstream Starlette deprecation warning about its httpx compatibility path.

See `research/SOURCE_KIT_ANALYSIS.md` for mechanisms actually adopted, evidence and
limits. See `research/results/` for recorded runs. No five-year field operation,
unlimited capacity, automatic truth determination or competitor superiority is
claimed. Customer workload, security and reliability qualification remain before supported deployment.

## Recorded local demonstration

The development instance uses `.local-demo/` (ignored, private credentials) and
`http://127.0.0.1:8811`. To repeat the HTTP scenario after starting the server:

```sh
uv run --frozen python examples/local_memory_demo.py \
  --key-file .local-demo/owner.token \
  --output /private/tmp/remnexa-http-result.json
```

It performs a real local model call on first ingestion and reuses the completed
job on identical repeats. It then executes an exact Decimal check, records the
outcome as operator feedback, and selects the method for another currency task.
See `research/results/LOCAL_HTTP_DEMO.json` for the recorded extraction and usage.
No public port, hosted subscription or billing is enabled.
