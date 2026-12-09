# Adoption plan: strongest RememberStack mechanisms in Brain Memory

Owner decision 2026-11-29: keep what Brain Memory already does better (activity
capture, voice, desktop/connectors, immutable originals, FORCE RLS namespaces);
adopt from RememberStack (Apache-2.0, `../remember-stack-main`) whatever we lack.
Never reuse the names "RememberStack"/"remember"; attribution lives in
`third_party/NOTICE.md`.

## Steps (status)

1. **Passages** — deterministic blocks, heading sections, anchor-stabilized
   chunks, content hashes, extraction reuse key. `domain/passages.py`. DONE.
2. **Grounding gate** — quotes must be exact target substrings; every claim
   token must be in the source union; numbers never allowlisted.
   `domain/grounding.py`. DONE.
3. **Claim extraction** — Selection (keep/drop with closed reasons) then
   Claimify (standalone claims + quotes) via the local model port; every
   decision in an append-only ledger; reuse by `extraction_input_hash`.
   `application/claim_extraction.py`, `infrastructure/claim_{schema,store}.py`
   (FORCE RLS; asset erasure also erases claims and orphaned extractions).
   DONE. Open: model leaves `valid_from/until` empty; run after finalize
   via the work ledger (step 4).
4. **Work ledger** — Postgres queue: lease + renew, attempts, backoff,
   dead letter, operator replay, readiness per version with defer reason.
   `infrastructure/work_store.py` (SKIP LOCKED via MATERIALIZED CTE, DB clock,
   fenced completion in the effect's transaction), `application/work.py`,
   `python -m brain_memory.interfaces.work_cli init|status|replay|run`.
   Text/markdown `finalize` enqueues `claims.extract` keyed by sha256. DONE.
   Open: defer reasons, metrics export.
5. **Retrieval** — claims: lexical (GIN `to_tsvector('simple')`) plus any
   outside nominator (hints only), RRF k=60 with per-channel ranks and
   (document, ordinal) tie-break; confirm in one REPEATABLE READ read-only
   snapshot against the ready original's sha256 (`dropped_by_hydration`);
   envelope with citations (document, version, spans), count/char budgets,
   `truncated`, negative = unknown_entity | known_empty | boundary.
   `domain/claim_search.py`, `application/claim_search.py`,
   `infrastructure/claim_reader.py`, `work_cli search --query`. DONE.
   Vector channel: `claims.embed` work after extraction, loopback Ollama
   `/api/embed` (`local_model.embedding_model`), brain-data `VectorBackend`
   (pgvector default, Qdrant-compatible UUID ids), namespace mapping under
   RLS, outbox + grace-period sweep so erasure and re-extraction delete
   vectors. `infrastructure/claim_vectors.py`. DONE.
   Open: HTTP/MCP surface (step 6); not yet run against a live embedding model.
6. **Developer surfaces** — one error envelope (`code`, `retryable`,
   `agent_action`), one tool catalogue driving MCP/CLI/docs, readOnly and
   destructive hints, `--read-only`, `remnexa setup` for Claude Code/Cursor/
   Codex, agent skill text, `llms.txt`, 3-command quickstart.
   **DONE (core):** `POST /content/claims/search` (content_read, limited to the
   key's object binding: hidden documents leave no hits, hints or counts);
   one envelope `{error, retryable, agent_action, detail?}` for every HTTP
   error incl. transport (`interfaces/errors.py`); SDK `claims.search` (Py/TS)
   with `retryable`/`agent_action` on errors; MCP `memory_claims` (read-only by
   default, errors carry the guidance); `remnexa-mcp setup` for claude-code/
   cursor/codex/claude-desktop (key in a 0600 file, never in host config);
   `docs/AGENT_SKILL.md`, `docs/llms.txt`, 3-command quickstart in MCP.md.
   Open: single tool catalogue generating MCP + CLI + docs; `llms.txt` not yet
   published by the site build; PyPI/npm release.
7. **Time model** — world time (valid_from/until + precision, half-open),
   said-on, belief time; read modes current/at/overlap/history with
   confirmed/possible match.
8. **Facts** — immutable claims, mutable facts with one window; adjudication
   add/confirm/adjust/supersede/contradict with fail-safe coexist under
   0.75 confidence; contradiction groups never returned one-sided;
   evidence_count = distinct source lineages.
9. **Entities** — T0 exact, T1 pg_trgm, T3 profile embedding, T4 one closed
   model call; redirect merge with snapshot undo; auto-merge off; review queue.
   Only after a golden set exists.
10. **Converters** — office/html/email/notebook via markitdown; spreadsheets
    as profiles (no rows to the model); file cards for media.
11. **Production** — hashed bearer keys with read/ingest/write scopes,
    fail-closed public bind, container + one-shot migrate, shared rate limits,
    cost ledger + budgets that park work, forget sweep + reapply after restore,
    tested backups, queue/DLQ alerts.
    Done: sha256 key digests with per-namespace scopes (pre-existing),
    per-key rate limit (per process), fail-closed `serve --host/--public`,
    compose stack (`deploy/up.sh`, `check.py`), backup/restore drill
    (`deploy/backup.sh`/`restore.sh`; see READINESS.md). Open: erasure
    reapplication after restoring an older backup, shared rate limits, cost
    ledger/budgets, alerts.
12. **Evaluation** — pinned protocol, stored traces, separate answer/judge,
    regrade without re-ingest, paired non-inferiority gate, replay of
    recorded provider requests. LoCoMo is CC BY-NC: no public commercial
    numbers without legal review.

## CMM-inspired additions (Sakana AI, ideas only, 2026-12-02)

13. **Relevance floor** — optional `min_score` on fused RRF, counter
    `dropped_by_threshold`, outcome `below_threshold`; REST, Py/TS SDK, MCP
    `memory_claims`; "when not to call memory" in AGENT_SKILL. DONE, default
    unset. Measured (`evaluation/relevance_floor.py`): a rank-based floor
    cannot reject an irrelevant top-1 hit on one channel. Open: live vector
    channel, a labelled question set. `openspec/changes/add-claim-relevance-floor`.
14. **Paired with/without memory** — `remnexa eval-paired`: same model, options
    and instruction; context from journal search vs. empty; JSONL traces,
    regrade, report. DONE on a synthetic 16-question set (qwen3.5 4b/9b: 1.00
    vs 0.25, memory worse 0; no significance claimed). Open: claim-search path
    with model extraction, a non-synthetic set, a separate judge.
    `openspec/changes/add-paired-memory-eval`.
15. **Consolidation** — `memory.consolidate` work (Activity `task.completed`,
    operator CLI): curated raw/episode/intention records → long-term facts or
    experience with evidence links; closed decisions and reasons; append-only
    RLS log; grounding gate for the optional model tier; forget hides and
    erasure purges derived records. DONE (deterministic tier on live
    PostgreSQL; model tier with a fake proposer only). Open: live model tier,
    paraphrase detection, long-term records in `/recall`/`/search`, conflict
    resolution (manual by design). `openspec/changes/add-memory-consolidation`.

## Do not adopt

SQL sandbox for agents (later, if ever), pg_textsearch, model-built document
structure, Mistral OCR/OpenRouter routing, corpus filesystem/Plane-K pages,
cloud account/device login, in-process rate limits, transitive-closure merges.
