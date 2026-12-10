# Claim search: optional relevance floor

Idea (Sakana AI, Continuous Memory Machines): a reader may decline to read memory
when nothing in it is relevant. Our analogue: do not hand weak matches to the
caller's context. Only the idea is taken; no external code is used.

## Change

- `ClaimQuery.min_score: float | None` (default `None`, `0 <= x <= 1`).
  Applied to the fused RRF score (`fuse`), deterministically, before the count
  and character budgets.
- `ClaimAnswer.dropped_by_threshold: int` — confirmed, visible candidates that
  scored below the floor. Always `0` when `min_score` is absent.
- New outcome `below_threshold`: no hits remain after the floor, but at least
  one confirmed candidate existed before it.
- Passed through REST `POST /v1/claims/search` (body field), Python and
  TypeScript SDK `claims(...)`, MCP tool `memory_claims`.
- `evaluation/relevance_floor.py`: prints, for the repository fixtures, how many
  results each floor cuts. Its output is recorded in `REPORT.md`; the default stays
  `None` (no floor).
- `AGENT_SKILL.md` (developer docs): "When not to call memory" and the rule for
  `below_threshold`.

## Acceptance criteria (written before code)

1. Without `min_score` the answer is field-for-field identical to the previous
   answer, plus `dropped_by_threshold: 0` (additive only).
2. With a floor, every returned hit has `score >= min_score`; candidates below it
   are counted in `dropped_by_threshold` and not returned.
3. Floor applied, all confirmed candidates below it → `outcome == "below_threshold"`,
   `hits == ()`.
4. Floor applied, no candidates at all → existing outcomes unchanged
   (`known_empty`, `unknown_entity`, `boundary`).
5. Candidates dropped by hydration (stale/hidden) are never counted in
   `dropped_by_threshold`; a document hidden from the caller contributes neither
   hits nor any counter (live PostgreSQL test).
6. Budgets (`limit`, `max_chars`, `truncated`) apply only to hits above the floor.
7. REST, both SDKs and MCP forward `min_score` only when set; old callers send
   the same request as before.
8. Ruff, strict mypy and the existing suite pass.
