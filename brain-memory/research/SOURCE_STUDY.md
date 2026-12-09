# Hy-Memory source study and disposition

2026-10-16. Source is the owner's local `Hy-Memory-main`, not an online release claim. File-level SHA-256 pins are in `hy-source-pins.json`. The README declares 2.0.1; benchmark/production-grade statements there were not treated as measured Brain Engine results. Per owner instruction there is no separate license review; the supplied license notice is retained for the small adapted rules.

## Existing Brain state

`brain-core` contains contracts/docs, not an executable memory runtime. `brain-memory` did not exist in the checked-out implementation. CH-017 and ADR-0004 are still research/Draft; CH-018–020 are plans. The investor demo has a separate JavaScript operational memory. Existing applicable seams are BrainContext/TenantScope/BrainProvenance, PermissionChecker, ScopedPostgres, Data SearchService/VectorBackend and Brain Durability. They were retained. This new package is an opt-in candidate behind those seams, with no automatic product promotion or demo-memory replacement.

## Mechanisms reviewed

| Hy source / mechanism | Decision and Brain mapping |
|---|---|
| `models/memory.py`: raw/fact/summary/intention, source type, validity, supersedes | Adopt typed records and explicit evidence kinds. No confidence-based fact promotion. Brain supports additional decision/outcome/failure/procedure kinds without claiming their producers are wired. |
| `agent/reconciler.py`, `pipelines/writer.py`: ADD/UPDATE/EVOLVE/DELETE, version chains, per-user lock, post-write checks | Adopt append/correction/idempotency, exact topic/kind/evidence-class guards, durable CAS and receipts. LLM reconcile is deferred as a proposal producer; in-process lock is not substituted for database concurrency. |
| `pipelines/_retrieval/evolution.py`: batched bidirectional chains and de-duplication | Adopt bounded canonical successor expansion on old search hits; recheck every candidate/source/support in current namespace. Preserve valid-time/knowledge-time; do not pick a head merely by largest timestamp when conflicts remain. |
| `utils/source_filter.py`: include AND NOT exclude; mixed-source guard | Small adapted rule active in source/support checks, with origin notice. 180 normal-input comparisons against pinned original pass. |
| `_retrieval/strength.py`: idle rather than absolute-age decay, logarithmic frequency | Port typed pure helper, 16 comparisons pass. Not active feedback ranking until relevance/negative-transfer evaluation. Reject invalid tau/naive timestamps instead of defaulting silently. |
| `coding/types.py`: session fact vs reusable experience, source_fact_ids, exact details, boundary_envs | Adopt separate episode/experience forms, supporting IDs, exact details and applicability metadata. Missing support is rejected. Applicability is metadata, not an automatic execution permission. |
| `coding/chain_store.py`: exact code diffs, branch/workspace scoping, decorator over recall | Preserve as planned CH-019/architecture-memory extension. Do not import its git/tool-trace side effects into a general business memory service. |
| Hybrid reader: vector+keyword, channels, query rewriting/rerank | Reuse existing SearchService candidate seam, not a second Qdrant/Chroma index. Simultaneous hybrid fusion and learned reranking are not implemented by this slice. |
| L7 intentions with expiry | Adopt required expiry and exclusion after expiry. No autonomous notifications/execution. A future consumer must use Action Registry and Brain Durability. |
| L6 schema induction, reflector, cross-domain sweeper | Retain in CH-020 research; requires independent evidence, evaluation and LLM-last compatibility. It is not needed for current capture/recall. |
| MemHub architecture: evidence-before-model, one durable intake, current permissions, write verification | Adopt evidence gating, one canonical namespace store and atomic receipts. Queue/model integration should use existing Brain Durability/ModelRun, not copy a second desktop daemon/queue. |
| `memory_evidence_freshness.py`: exact revision checks and batch budgeting | Adopt exact revision/hash checks and explicit unknown on exhaustion. Do not adopt its documented fallback that treats over-budget/no-proof as current. |
| MemHub UI/Electron/host scanners | Do not copy: they are a separate end-user product and would duplicate Brain's client UI/infrastructure. No personal conversation scanning enabled. |
| Hy model/embeddings/provider overrides | Deferred behind existing ML/provider/SecretStore boundaries. No weights downloaded, no keys copied, no external inference called. |

## Evidence and scope

Inspected README, model shapes, writer/reconciliation paths, retrieval evolution and strength, source filters, coding data/diff-chain mechanics, MemHub architecture/freshness, and relevant source tests (strength, supersede recall, candidate user scope). This is a targeted architecture/code review, not a line-by-line review or test run of the entire monorepo. The selected original pure functions were executed with hash verification; the full SDK suite, model-dependent tests, LoCoMo/LongMemEval and load benchmarks were not run.

Observed compatibility differences are concrete: Hy source uses user/agent/workspace semantics and multiple stores; Brain requires canonical tenant/domain scope, current RBAC and source ownership. Hy pro/ultra paths invoke model extraction/reconciliation; Brain normal capture/recall must remain executable with model imports blocked. Some documented freshness fallbacks are deliberately more permissive than Brain's boundary.

## Remaining integration sequence

1. Extend CH-017 comparison with Hy as an additional candidate alongside Metronix/legacy/hybrid; pin corpus/metrics/budgets before independent holdout.
2. Connect existing Data projections and source owner revision verifiers to the foundation; qualify the chosen storage layout and epoch snapshot/restore before production admission.
3. Add extraction/reconcile proposal adapter through existing model registry/routing, with bounded calls, provenance, current policy and version checks. Model output cannot directly mutate canonical records or execute actions.
4. Connect Execution/Failure/Recovery/Decision/Outcome events using Brain Durability and CH-019; support full WorkingFact and exact diff-chain migration under explicit manifests.
5. Evaluate hybrid retrieval, activity ranking, consolidation, temporal conflicts, negative transfer and long-horizon memory; then enable only measured improvements. Independent UI integration follows the backend capability state.

The steps above retain useful directions without calling them already implemented. ADR-0004 is not closed and no benchmark performance is inferred from structural tests.
