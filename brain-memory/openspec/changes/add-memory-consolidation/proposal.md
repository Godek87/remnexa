# Consolidation: short-term records → long-term memory

Idea (Sakana AI, Continuous Memory Machines): a separate memory processor
decides at each step what to write from short-term into long-term memory, what
to keep and what to ignore. Only the idea is taken; no external code.
`SOURCE_KIT_ANALYSIS.md` lists "scheduled cross-document consolidation" as open.

## Terms (names from the code)

- **Short-term input**: curated `MemoryRecord`s (`MemoryState`, the legacy
  snapshot) of kind `raw`, `episode` (written by `EpisodeIntake`) or `intention`
  (working context with mandatory expiry). Revision = `MemoryDraft.fingerprint`.
- **Long-term record**: new row (`fact` or `experience`), separate from the
  snapshot, so the 1000-record / 8 MB snapshot limits are untouched.
- **Interval**: every short-term record present when the pass starts that has no
  terminal decision (`promote`, `merge`, `expire`, `conflict`) yet for its
  current revision. `keep` is reconsidered on the next pass.

## Change

1. Work kind `memory.consolidate` (subject `namespace`). It is enqueued:
   - in the transaction that accepts an Activity `task.completed` event, when
     the work ledger and consolidation storage are installed;
   - by the operator: `remnexa-work consolidate`.
   No scheduler exists in the code base; none is built.
2. Decisions, one per record, closed lists:
   `promote | merge | keep | expire | conflict`; reasons
   `repeated_across_sources`, `model_grounded`, `same_statement`,
   `exact_duplicate`, `single_source`, `ungrounded_quote`,
   `evidence_kind_differs`, `not_promotable_kind`, `valid_until_passed`,
   `contradicts_active_fact`. No free text.
3. Deterministic tier (default, no model): expiry; exact duplicates (same
   statement and same sources); the same statement (normalized topic + content)
   from different sources → `promote` (first) + `merge` (others); a statement
   whose topic already has an active long-term fact with a different statement
   → `conflict`. Optional model tier (off by default, `--consolidation-model`):
   proposes a statement with quotes for single-source records. Every proposal
   goes through `ground_claim`; a proposal without an exact quote is never
   promoted (`keep` / `ungrounded_quote`).
4. Provenance: evidence rows link a long-term record to source record id +
   revision + its source refs. Short-term records are never changed or deleted
   by consolidation. `evidence_kind` is copied; a merge needs the same
   `evidence_kind` (else `keep` / `evidence_kind_differs`).
5. Decision log: append-only table (UPDATE/DELETE rejected by a trigger),
   FORCE RLS: record, revision, decision, reason, target, rules version, model
   version, DB time. Idempotency key = sha256 of (rules, model, record,
   revision, decision, reason, target) → a repeat pass inserts nothing.
6. Forget / erasure: a long-term record is hidden from every read (current and
   historical) when any of its source records is forgotten. When a source
   record is erased (source erasure removes it from the snapshot), its evidence
   rows go in the same transaction. A long-term record left without evidence is
   deleted.
7. Time: `valid_from`/`valid_until` come from the source record(s);
   `known_from` is the DB time of the consolidation commit (evidence too). A read
   with `known_at` before it does not see the record or that evidence.
8. Failure handling: existing ledger lease, retries, dead letter; all effects
   and the fenced `complete_in` commit in one transaction.
9. Surfaces: `remnexa-work consolidate|longterm|decisions` (+ `status`);
   `GET /v1/namespaces/{ns}/consolidation/decisions` (read grant, read-only).
   No MCP tool.
10. Not in scope: entity merge, automatic conflict resolution, neural memory,
    changes to legacy snapshot limits.

## Acceptance criteria (written before code; each is a test)

1. Same statement from two sources → one long-term record with two evidence rows.
2. Model proposal without a verifiable quote → not promoted; log reason
   `ungrounded_quote`.
3. Contradiction with an active long-term fact → `conflict`; the readout shows
   the fact and the conflicting short-term statement; nothing replaced.
4. Repeat pass → zero new long-term rows, evidence rows and log rows.
5. Forgetting a source record → the promoted record disappears from reads,
   including reads with a historical `known_at`.
6. Erasing a source → derived records without other evidence are deleted; with
   other evidence they stay.
7. `known_at` before the consolidation commit → record not visible;
   `valid_from` equals the source's.
8. `inferred` stays `inferred`, `reported` stays `reported`.
9. Worker failure in the middle of a pass (before commit) and restart → no
   partial effects, then exactly one complete result; a stale lease cannot commit.
10. Another namespace sees neither records nor log (FORCE RLS, live PostgreSQL).
11. `task.completed` enqueues `memory.consolidate` in the accepting transaction.
12. REST decisions endpoint is GET-only; the MCP tool list is unchanged.
13. Capture/recall do not call a model; ruff, strict mypy and the full suite pass.
