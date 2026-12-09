# Brain Memory / Remnexa

The local journal delivery extends the original curated-memory foundation.
A runnable React dashboard, bounded TypeScript capture SDK and transactional host
outbox are available in the [Web/CLI guide](docs/WEB_CAPTURE.md).
Versioned messages, resumable file upload/download, complete Unicode originals
and exact source quotes are available through the [content API and CLI](docs/CONTENT_ORIGINALS.md).
Explicit recording/upload, real local ASR, original playback, transcript revisions
and lexical segment search are available in the [voice guide](docs/VOICE.md).
Start with the [customer integration documentation](docs/README.md) and
[delivery roadmap](../BRAIN_MEMORY_CLIENT_DELIVERY_PLAN_RU.md).
Read the [installation and API runbook](docs/OPERATIONS.md),
[source-kit findings and coverage](research/SOURCE_KIT_ANALYSIS.md), and
[third-party provenance](THIRD_PARTY_NOTICES.md).

New: source revisions, queued local-model extraction, quoted temporal retrieval,
method/outcome feedback and reuse, live erasure and private archive restoration.
The existing Memory ports and curated APIs remain compatible. This is an alpha;
see the exact limits and unverified quality claims in the runbook. Legacy v1
archives are blocked for namespaces containing activity/content until archive v2
is implemented; they must not silently omit these originals.

## Compatible curated-memory API (earlier foundation)

# Brain Memory — Hy foundation

Python 3.14, opt-in foundation. Adapted from the owner-supplied Hy-Memory snapshot through Brain Fabric/Data contracts. This package does **not** replace the running investor-demo memory or enable an autonomous LLM writer.

Implemented: sourced immutable records; reported/observed/inferred/simulated separation; working/episodic/fact/experience/intention forms; corrections and unresolved conflicts; separate valid-time and knowledge-time; dependency freshness; bounded context; recall tombstones; atomic PostgreSQL persistence and receipts; namespace RBAC/RLS; active Hy MemoryNode import; SearchService candidate adapter.

## Verify

```sh
cd brain-memory
uv sync --frozen
uv run ruff format --check .
uv run ruff check .
uv run mypy
uv run pytest -v
uv run pytest -m integration -v
uv run python research/verify_hy_parity.py Hy-Memory-main
```

Integration requires the project's PostgreSQL 17 database `fabric` and non-superuser/non-BYPASSRLS role `brain_app` on localhost:5432. Tests use unique tenants and remove only their own rows; no skips. The fixture grants schema creation to the existing app role via the local test administrator. Runtime receives the existing `ScopedPostgres` factory rather than reading credentials from records. The `postgres` extra supplies the binary driver; base psycopg is already a transitive dependency of Brain Data/Fabric. Driver/connect failures become `memory.unavailable`.

## Compose with existing services

```python
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_memory.application.service import MemoryService
from brain_memory.infrastructure.postgres import PostgresMemoryStore

# Composition root supplies trusted context, namespace, current PermissionChecker,
# an EvidenceVerifier and Clock. Resolve credentials via the existing SecretStore.
store = PostgresMemoryStore(scoped_postgres)
store.initialize(namespace)  # explicit schema-v1 setup, not per-read DDL
memory = MemoryService(store, permission_checker, evidence_verifier, clock)
record = memory.capture(context, namespace, draft)
context_package = memory.recall(context, namespace, query)
```

Register/grant **exact** `namespace.permission("read"|"write"|"forget")` through the existing identity registry. `context.permissions` is not an authorization source. Namespace includes tenant/org/domain/environment and owner/workspace. Callers may share a namespace only via explicit canonical RBAC grants.

`FileEvidenceVerifier` is bound to an explicit `scope: TenantScope` and verifies only configured local files, pinned by revision and SHA-256. Source access is checked with the same PermissionChecker before and after reading; symlinks and files over budget fail closed. No file discovery, network transport, document-instruction execution or model calls. Other source owners implement `EvidenceVerifier` with their current revision/access rules.

`SearchMemoryAdapter` wraps the unchanged `SearchService.search(query, context)` contract. An authorized search hit must resolve to system `brain-memory`, table `brain_memory_state_v1`, primary key `{namespace_key, record_id}` and an entity ID matching record_id. Old hits expand to current successors inside the same namespace; canonical source visibility is rechecked. This adapter does not create/publish vector indexes. The existing Data projection/index pipeline must supply them; historical semantic recall also needs its replay index. Its test checks the seam and static Protocol compatibility, not a live embedding provider.

`HyNode` / `import_node` import an explicit active MemoryNode export subset (L0, L1, L2, L3, L7), not a full SDK database. User/workspace must match. Timestamp ambiguity, unsupported status/layer, or missing foundations are refused. Imported facts are reported; inferred/composite remains inferred. Import never backdates local knowledge-time. Superseded/negated/shadow records, graph schemas and WorkingFact/diff-chain bulk migration require a separate reviewed migration.

## Limits

- At most 1000 records and 8 MB per namespace snapshot; whole-snapshot CAS is a correctness baseline, not qualified at 100k/1M/10M scale.
- Recall is structured by topic/kind and optional authorized search candidates. This curated API does not perform extraction. The separate journal API above uses the configured local model; neural consolidation and unrestricted reflection remain unimplemented.
- Namespace/source grants are current at their checks. File proofs have no distributed snapshot transaction with an external source; this is not a production security certification.
- `known_at` is a memory query cut, not Brain Storage snapshot/restore or Enterprise Epoch admission. Context/provenance preserve existing epoch references; full CH-020a remains open.
- Character budget bounds the sum of serialized returned records; envelope metadata is additional. It is not an LLM token count. Unverified/withheld/truncated states remain explicit. Expired intentions never execute actions.
- `forget` prevents recall and reuse by dependent memories, including historical queries. Original storage is retained for the receipt/history; physical erasure requires the new source-deletion API. Offline backup cleanup and model unlearning are not claimed.
- Activity strength is a tested candidate ranking utility, not enabled ranking feedback or fact confidence. No accuracy/latency improvement is claimed from parity tests.

See [source study](research/SOURCE_STUDY.md) and the OpenSpec report in `openspec/changes/add-hy-memory-foundation/CODEX_REPORT.md`. Full CH-017/018/019/020 research and production integration remain open.
