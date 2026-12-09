# Report: memory consolidation

Date: 2026-12-02. macOS, local PostgreSQL 5432 with FORCE RLS, no model calls
in the default path.

## Delivered

- `domain/consolidation.py`: `plan()` with closed `Decision`/`Reason` lists,
  deterministic tier (expiry, exact duplicate, repeat across sources, topic
  conflict) and optional model tier gated by `ground_claim`. `RULES_VERSION`
  goes into every log line.
- `infrastructure/consolidation_store.py`: `remnexa_longterm_v1`,
  `remnexa_longterm_evidence_v1`, append-only `remnexa_consolidation_log_v1`
  (trigger rejects UPDATE/DELETE), all under the shared `OptionalSchema`
  (FORCE RLS + checksum). A pass plans and applies under an advisory lock, and
  `complete_in` fences it in the same transaction. Reads hide records with
  forgotten sources at every `known_at`. `purge_derived` runs inside source
  erasure (`projection_store._erase_curated`).
- `application/consolidation.py`: `ConsolidationWork` (model asked outside the
  write transaction, only with an explicit proposer). `OllamaMemory.propose`.
- Queueing: `memory.consolidate` on Activity `task.completed` (same
  transaction) and `work_cli consolidate`; `run` handles it too.
- Surfaces: `work_cli consolidate|decisions|longterm`; `GET
  /v1/namespaces/{ns}/consolidation/decisions` (read grant). No MCP tool.
- Docs: OPERATIONS.md, API_REFERENCE.md, openapi.json (additive only).

## Acceptance criteria → tests (`tests/integration/test_consolidation.py` unless noted)

| # | Test |
|---|---|
| 1 two sources → one record, two evidence | `test_duplicate_from_two_sources_is_one_record`; unit `test_same_statement_from_two_sources_is_one_record` |
| 2 no verifiable quote → not promoted | `test_unverifiable_quote_is_not_promoted` (also: the model is not asked again); unit `test_model_tier_passes_the_grounding_gate` |
| 3 conflict, both visible | `test_conflict_keeps_both_versions_visible` (long-term fact + conflicting statement in readout; the record is still in `/recall`) |
| 4 repeat → zero new rows | `test_repeat_run_adds_nothing` (all three tables, two extra passes) |
| 5 forget → hidden, also historically | `test_forgotten_source_hides_record_even_historically` |
| 6 erasure | `test_erasure_removes_records_without_other_evidence` |
| 7 times | `test_knowledge_time_is_the_consolidation_commit` (known_at before commit → hidden; valid_at before source valid_from → hidden) |
| 8 evidence kind | `test_inferred_stays_inferred`; unit `test_evidence_kind_is_inherited_never_raised` |
| 9 crash / stale lease | `test_crash_mid_pass_leaves_no_partial_effects` (failure before commit → 0 rows, retry → one result; superseded lease → `LeaseLostError`, no rows) |
| 10 other namespace | `test_other_namespace_sees_nothing` (store API and raw `SELECT count(*)` under the other tenant) |
| 11 task.completed | `test_task_completed_enqueues_consolidation` (real Activity HTTP intake) |
| 12 surfaces | `test_rest_decisions_are_read_only` (POST → 405), `test_operator_commands` (CLI), existing `test_mcp` tool set unchanged, `test_log_is_append_only` |
| 13 checks | ruff, format, strict mypy (187 files), full pytest 196 passed; SDK Python tests passed |

## Limits (not claimed)

- The model tier was tested with a fake proposer only. `OllamaMemory.propose`
  was not run against a live model in this change.
- Deterministic promotion needs the same normalized statement under the same
  topic from different sources. Paraphrases are not recognised without the model.
- Conflict detection is topic-level: a different statement under the topic of
  an active long-term fact. It does not use subject/predicate semantics and does
  not resolve conflicts.
- Long-term records are readable by the operator CLI and stored for later
  readers. They are not yet merged into `/recall` or `/search` answers.
- The 1000-record / 8 MB legacy snapshot limits are unchanged, and the input
  comes from that snapshot.
- Hiding on forget is evaluated against the current tombstones, so a
  historical read made after a forget also hides the record.
