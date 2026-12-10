# Report: claim search relevance floor

Date: 2026-12-02. Local PostgreSQL (localhost:5432), Python 3.14, no model calls.

## Delivered

- `ClaimQuery.min_score` (optional, 0–1), `ClaimAnswer.dropped_by_threshold`,
  outcome `below_threshold` — `domain/claim_search.py` (`assemble`).
- REST `POST /v1/namespaces/{ns}/content/claims/search` accepts `min_score`
  (the body is `ClaimQuery`); `api/openapi.json` regenerated (additive only).
- Python `claims.search(min_score=)`, TypeScript `claims.search({minScore})`,
  MCP `memory_claims(min_score=)`. All send the field only when set.
- `evaluation/relevance_floor.py`: floor table (library + CLI over a configured
  namespace: `python -m brain_memory.evaluation.relevance_floor --directory D
  --output out.json`).
- `AGENT_SKILL.md` (developer docs): "When not to call memory", the `below_threshold` rule
  and what the floor can and cannot do. API_REFERENCE, MCP.md, llms.txt updated.

## Acceptance criteria → tests

| # | Test |
|---|---|
| 1 old answer unchanged | `test_old_request_shape_is_unchanged`, `test_relevance_floor_counts_cut_candidates` (floor 0 == no floor), `test_http_min_score_is_optional`; existing SDK/MCP tests still assert the old request bodies |
| 2 hits ≥ floor, cut counted | `test_relevance_floor_counts_cut_candidates`, `test_relevance_floor_on_live_postgres` |
| 3 `below_threshold` | `test_below_threshold_is_its_own_outcome`, live + HTTP tests |
| 4 other outcomes unchanged | `test_floor_without_candidates_keeps_existing_outcomes` (known_empty, boundary, stale → boundary with 0 cut), unknown_entity takes precedence |
| 5 hidden documents | `test_floor_never_counts_hidden_documents` (live PG; hints for a hidden document give 0 nominated, 0 cut) |
| 6 budgets after floor | `test_budgets_apply_after_the_floor` |
| 7 SDK/MCP forward only when set | `test_claims_min_score_is_sent_only_when_set`, `test_claims_tool_forwards_min_score`, TS `claims.search sends minScore only when given` |
| 8 checks | ruff, ruff format, strict mypy (178 files), full pytest: 167 passed; TS SDK 31 passed + typecheck |

## Floor table (measured)

Run: `REMNEXA_FLOOR_REPORT=/tmp/floor.json pytest tests/integration/test_claim_search.py -k floor_table`.
Fixtures: the repository's integration documents `contract` and `memo`
(synthetic, 3 claims each, extracted by the test `FakeModel`). Six questions:
four on topic, one general-knowledge ("what is the capital of France?"), one
nonsense ("zebra"). The second table adds a fixed hint channel (3 hints) in
place of a vector index. **Synthetic and tiny: no relevance claim follows.**

Lexical channel only:

| min_score | hits | cut | outcomes |
|---|---|---|---|
| none | 13 | 0 | found 5, known_empty 1 |
| 1/80 = 0.0125 | 13 | 0 | found 5, known_empty 1 |
| 1/65 = 0.0154 | 13 | 0 | found 5, known_empty 1 |
| 1/62 = 0.0161 | 9 | 4 | found 5, known_empty 1 |
| 1/61 = 0.0164 | 5 | 8 | found 5, known_empty 1 |
| 2/70 = 0.0286 | 0 | 13 | below_threshold 5, known_empty 1 |

Lexical + hint channel:

| min_score | hits | cut | outcomes |
|---|---|---|---|
| none | 23 | 0 | found 6 |
| 0.0125 | 23 | 0 | found 6 |
| 0.0154 | 23 | 0 | found 6 |
| 0.0161 | 20 | 3 | found 6 |
| 0.0164 | 15 | 8 | found 6 |
| 0.0286 | 8 | 15 | below_threshold 2, found 4 |

## Conclusion and default

The default stays **unset** (`None`): old behaviour.

- RRF scores depend only on rank, so a single channel's top hit always scores
  1/61. The general-knowledge question returned `found` at every floor that
  keeps any on-topic answer (the `simple` text config matches "what", "is",
  "the"). A floor on fused RRF cannot separate a relevant top hit from an
  irrelevant one on one channel.
- Above 1/61 the floor keeps only multi-channel agreement. With lexical alone
  that empties every answer (`below_threshold` for 5/6 questions, including the
  on-topic ones). That is not a usable default.
- With a second channel a floor above 1/61 behaves as "require agreement". That
  is a meaningful option, but it was measured only with fixed hints, not with a
  live embedding model.

## Open

- Measure with a live embedding channel on a larger, labelled question set before
  recommending a value.
- A semantic or lexical-score floor (not rank-based) would be needed to reject
  irrelevant top-1 hits. That is out of scope here (the task fixes the floor to
  the fused RRF score).
- `below_threshold` takes precedence over `boundary` when some nominations went
  stale and all confirmed ones fell under the floor (by the stated rule
  "candidates existed before the floor").
