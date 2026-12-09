# Brain Memory / Remnexa

The memory engine, REST server and `remnexa` CLI behind Remnexa.

- Start with the [customer integration documentation](docs/README.md).
- Installation and operations: [runbook](docs/OPERATIONS.md).
- Content API and CLI (versioned messages, resumable uploads, Unicode originals, exact quotes): [CONTENT_ORIGINALS.md](docs/CONTENT_ORIGINALS.md).
- React dashboard, TypeScript capture SDK and transactional outbox: [WEB_CAPTURE.md](docs/WEB_CAPTURE.md).
- Recording/upload, local ASR, transcript revisions and segment search: [VOICE.md](docs/VOICE.md).
- Source-kit findings: [SOURCE_KIT_ANALYSIS.md](research/SOURCE_KIT_ANALYSIS.md); provenance: [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

Features: source revisions, queued local-model extraction, quoted temporal retrieval,
method/outcome feedback and reuse, live erasure and private archive restoration.
This is an alpha; see the exact limits and unverified quality claims in the runbook.
Legacy v1 archives are blocked for namespaces containing activity/content until
archive v2 is implemented; they must not silently omit these originals.

## Curated-memory API

Python 3.14. Sourced immutable records; reported/observed/inferred/simulated separation;
working/episodic/fact/experience/intention forms; corrections and unresolved conflicts;
separate valid-time and knowledge-time; dependency freshness; bounded context; recall
tombstones; atomic PostgreSQL persistence and receipts; namespace RBAC/RLS; SearchService
candidate adapter.

```python
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_memory.application.service import MemoryService
from brain_memory.infrastructure.postgres import PostgresMemoryStore

# Composition root supplies trusted context, namespace, PermissionChecker,
# an EvidenceVerifier and Clock. Resolve credentials via the SecretStore.
store = PostgresMemoryStore(scoped_postgres)
store.initialize(namespace)  # explicit schema-v1 setup, not per-read DDL
memory = MemoryService(store, permission_checker, evidence_verifier, clock)
record = memory.capture(context, namespace, draft)
context_package = memory.recall(context, namespace, query)
```

Grant **exact** `namespace.permission("read"|"write"|"forget")` through the identity registry; `context.permissions` is not an authorization source. A namespace includes tenant/org/domain/environment and owner/workspace; callers share one only via explicit RBAC grants.

`FileEvidenceVerifier` is bound to an explicit `scope: TenantScope` and verifies only configured local files, pinned by revision and SHA-256. Source access is checked before and after reading; symlinks and files over budget fail closed. No file discovery, network transport, document-instruction execution or model calls.

`SearchMemoryAdapter` wraps the `SearchService.search(query, context)` contract. Hits must resolve to system `brain-memory`, table `brain_memory_state_v1`, primary key `{namespace_key, record_id}`. Old hits expand to current successors in the same namespace; source visibility is rechecked. The adapter does not build vector indexes.

## Verify

```sh
cd brain-memory
uv sync --frozen
uv run ruff format --check .
uv run ruff check .
uv run mypy
uv run pytest -v
uv run pytest -m integration -v
```

Integration requires PostgreSQL 17 database `fabric` and a non-superuser/non-BYPASSRLS role `brain_app` on localhost:5432. Tests use unique tenants and remove only their own rows. Driver/connect failures become `memory.unavailable`.

## Limits

- At most 1000 records and 8 MB per namespace snapshot; whole-snapshot CAS is a correctness baseline, not qualified at 100k/1M/10M scale.
- The curated API does not perform extraction; the journal API uses the configured local model.
- Namespace/source grants are current at their checks; this is not a production security certification.
- `known_at` is a memory query cut, not a storage snapshot/restore.
- Character budget bounds serialized returned records; it is not an LLM token count.
- `forget` prevents recall and reuse, including historical queries; physical erasure uses the source-deletion API. Offline backup cleanup and model unlearning are not claimed.
