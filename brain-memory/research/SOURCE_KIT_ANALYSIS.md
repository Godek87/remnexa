# Source kit findings and implementation decision

Scope: targeted code, schema and test inspection at the revisions in
[source-kit-manifest.json](source-kit-manifest.json). This is not a claim to have
read or executed all 12,013 files. Reference snapshots remain unchanged in the
main project's `memory-source-kit`. The implementation stays in `brain-memory`.

| Reference | Concrete evidence inspected | Useful mechanism | Decision for this delivery |
|---|---|---|---|
| Hindsight `48bd16e8` | `hindsight-api-slim/hindsight_api/engine/retain/types.py`, `retain/fact_storage.py`; `engine/consolidation/triage.py`; `hindsight-system-tests/tests/test_31_mental_model_staleness.py` | Separate originals/chunks/facts; invalidate derived observations; watermarks for stale mental models; typed triage before costly rewriting | Separate durable original and rebuildable projection; explicit source revisions; durable processing. Automatic multi-document mental-model consolidation is a later experiment, not implemented here. The inspected runtime code exists, not just a README; model/embedding infrastructure must be configured. The system test uses scripted model responses and is not quality evidence. |
| Graphiti `8e320f88` | `graphiti_core/edges.py`, `utils/maintenance/temporal_edge_utils.py`, `tests/utils/maintenance/test_temporal_edge_utils.py` | Distinct created/valid/invalid/expired times, episode provenance and named relationships; a promised future event is not an observed completed event | Preserve event and observed time; reconstruct source versions on both cuts; retain named subject/predicate/value claims and exact quotes. No Neo4j/Kuzu cluster or Graphiti entity resolver is bundled. Current relationships use normalized explicit names; general entity resolution remains open. |
| Letta Code `c25f091d` | `src/memory-constraints.ts`, `backend/local-backend-context-pressure.test.ts`, `agent/memory-conflict-repair.ts` | Bounded working context vs persistent memory; compaction persisted before dispatch; repair-attempt tokens prevent late workers from overwriting newer attempts | Keep bounded context separate from history; fence projection completion with the existing Fabric lease token. Do not embed the whole coding-agent runtime. Local backend code and tests are present in this snapshot; this does not establish parity with hosted services. |
| Mem0 `2c81af3b` | `mem0/memory/main.py` extraction, update/history and deletion paths, notably 944–1010 and 1829–1904; pinned evaluation submodule in manifest | Simple application API, additive extraction, source/session history, explicit errors on model failure, metadata identity fields are immutable | Add REST intake/search/history/outcome APIs, validate JSON and quotations before commit, expose failed/pending states. Do not silently turn provider failure into an empty successful result. OSS SDK and hosted client are different; no Mem0 cloud service is a dependency. |
| Hy-Memory `e3b5a1bc` | `hy_memory/coding/types.py`, `coding/fact_reconciler.py` test contract, `tests/coding/test_fact_reconciler.py`; prior pinned study of `pipelines/_retrieval/bm25.py`, `rrf.py`, `candidate_guards.py` | Working facts vs reusable methods, applicability boundaries, correction chains; uncertainty must survive compression; lexical/rank fusion | Existing Hy-inspired foundation is retained. Add explicit method versions, outcome feedback, failure blocking and evidence links. Unlike a permissive model-driven overwrite, originals are retained and conflicts need an explicit resolution. No confidence-to-truth conversion or automatic promotion based on model wording. |
| MemoryLake | Supplied `MEMORYLAKE_NOTES_RU.txt`, with public documentation links | Shared scoped memory, source-backed conflict handling, read-before-call/write-after-call gateway | Share one authorized namespace across apps through API keys. Gateway is **not implemented**. Its closed core was not available and is not represented as copied code. |

No five-engine stack is installed. Reusing all engines would duplicate identity,
source truth and persistence, introduce conflicting deletion semantics, and make
recovery harder to test. Brain Fabric remains the authority for scope and
transport. The existing `MemoryStore`/`EvidenceVerifier` signatures are unchanged.

## Structure

- `domain/models.py`, `selection.py`: compatible curated-memory contracts.
- `domain/source_ledger.py`, `learning.py`, `retrieval.py`: originals, claims,
  methods, outcomes, jobs, erasure records and bounded context contracts.
- `application/journal.py`: capture, event publication and idempotent consumer.
- `application/learning_ports.py`: additive projection/model/source protocols.
- `application/journal_reader.py`: keyword, optional semantic query expansion and
  bounded explicit entity links; temporal filtering precedes selection.
- `application/learning.py`: condition matching, feedback and negative transfer.
- `infrastructure/source_ledger.py`, `projection_store.py`, `archive.py`:
  PostgreSQL history, projections, erasure and portable restoration.
- `infrastructure/journal_transport.py`: adapter to the existing Fabric transport.
- `infrastructure/local_model.py`: optional local-only Ollama adapter.
- `interfaces/`: authenticated HTTP, private configuration, CLI and worker.
- `evaluation/`: deterministic replay separate from product semantics.

The legacy 1000-record/8 MB curated snapshot stays bounded for compatibility.
The normalized journal does not use that snapshot as its history limit. This
removes an architectural cap, **not** proof of million-record performance.

## Requirements coverage and remaining work

| Prompt requirement | Delivered behavior | Remaining qualification |
|---|---|---|
| Originals and recovery | Immutable source revisions, original hashes, private export/import, atomic restore to an empty matching namespace, live erasure tombstones | Streaming very large archives; automatic backup retention and tombstone reconciliation after restoring an older backup |
| Time and evidence | Source event/observed time, separate projection time, explicit quoted candidate status, conflicting claims and operator resolution | General interval extraction and entailment validation; historical projection queries reconstruct what source evidence existed, not what a model had inferred at that exact historical instant |
| Retrieval | PostgreSQL full text, BM25/RRF in curated reader, optional real-model query expansion, bounded explicit-name links and citations | Vector ANN and neural reranking, semantic entity resolution, large-scale relevance benchmark |
| Learning from work | Candidate method versions, conditions, task actions, explicit operator feedback, successful reuse and blocking after failure | Automatic signed tool-result ingestion and controlled held-out method promotion; no model-weight training |
| Reconsideration | Exact batch deduplication, immutable correction versions, source freshness checks, recoverable jobs and visible retries; event/operator-triggered consolidation of curated records into long-term memory with a decision log (2026-12-02, `add-memory-consolidation`) | Scheduled consolidation (no scheduler exists), live model tier, learned importance, summary watermarks and coordinated reindexing |
| Agent integration | REST, operator CLI worker, shared namespaces, canonical BrainEvent intake | Transparent model gateway and automatic hooks in all Brain Engine producers |
| Access | Server-configured namespaces, canonical RBAC bridge, per-key grants/revocation, FORCE RLS, scoped searches and exports | Hosted identity/billing, independent security review, least-privilege DB roles per namespace if required |
| Scale | Paginated history; indexed row projections; measured 1201-source regression | 100k/1M/10M tests, archive tiers, cost measurements, multi-worker pressure/fault campaign |

## Measurement rules

`test_j02_extract` calls the installed local model, validates actual quotations and
records the reported token counts and model digest. It is a small smoke test,
not proof that the model always extracts correctly. Typed invalid-model fixtures
exercise rejection only. `evaluation/replay.py` uses explicit synthetic facts and
is labeled as a storage/retrieval regression, not a model evaluation.

Time histories of 14/365/1825 days are simulated. The small archive-keyword and
no-memory comparisons disclose all inputs and raw measurements. No complete
Hindsight/Graphiti/Letta/Mem0/Hy engine benchmark has run in this delivery;
comparative superiority and confidence intervals are therefore **not claimed**.
The next quality milestone needs frozen tuning/test datasets, equal models and
budgets, repeated task transfer, ablations and uncertainty estimates.

Ollama schema handling follows its official
[structured-output documentation](https://docs.ollama.com/capabilities/structured-outputs)
and [chat API](https://docs.ollama.com/api/chat); local model availability was
verified, not inferred from a marketing name.
