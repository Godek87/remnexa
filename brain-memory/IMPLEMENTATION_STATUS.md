# Brain Memory activity implementation status

Owner task: [2026-10-22 implementation prompt](../brain-memory-implementation-codex-prompt-2026-10-22.md).
Current continuation: **main**, in `the monorepo root`,
by the owner's explicit instruction on 2026-10-25. Earlier branch restrictions
and task queues are no longer active. See the root `AGENTS.md`.
All committed connector/MV3 work and the desktop slice are on main. The real
macOS → CLI → PostgreSQL path was qualified on 2026-10-25; it remains an explicit,
bounded experimental adapter: see [DESKTOP.md](https://remnexa-site.davletvm.workers.dev/developers).
The Python engineering standard remains mandatory.

## Audit baseline

Existing source history, journal, scoped HTTP/CLI, Fabric transport and local
model extraction work. Customer docs and Bearer schema were completed at
68cb326. New baseline: 33 tests passed; Ruff clean, 76 files formatted, mypy
61 files. One upstream TestClient/httpx deprecation warning remains.

No activity store, person directory, Web SDK, asset upload or ASR adapter was
found in brain-memory. Existing /events feeds the bounded curated snapshot.
Brain Storage has Rust/ZFS backup ports, not a ready Memory blob/S3 interface;
integration must be separately measured on a suitable runtime.

Preserved constraints: Python standard, existing ports and legacy REST, no raw
keys in browser, no local source-kit or ZIP publication. Current development and
reviewed commits use main as directed by the owner.

## CMM-inspired slice (2026-12-02)

Ideas from Sakana AI "Continuous Memory Machines"; no external code or data.
Three commits on main, each with an openspec change (criteria before code) and
a REPORT.md:

| Part | Delivered | Verified by | Open |
|---|---|---|---|
| A relevance floor (`369f233`) | `min_score`, `dropped_by_threshold`, `below_threshold` through REST/SDKs/MCP; AGENT_SKILL rules | unit + live PostgreSQL tests (hidden documents give no counts), SDK/MCP tests, floor table on fixtures | default stays unset; measure with a live vector channel |
| B paired evaluation (`fb9d073`) | `remnexa eval-paired`, traces, regrade, report | unit/integration tests; real runs from an empty install with qwen3.5 4b and 9b (16 synthetic questions: 1.00 vs 0.25) | claim-search path, real question set, judge model |
| C consolidation (`c5dfc41`) | `memory.consolidate`, long-term records, evidence, append-only decision log, CLI, read-only REST log | 13 acceptance tests on live PostgreSQL (duplicate, ungrounded, conflict, repeat, forget, erasure, time, evidence kind, crash/stale lease, RLS, task.completed, surfaces) | live model tier, paraphrases, long-term in recall/search |

Checks after part C: Ruff and format clean, strict mypy 187 files, pytest
196 passed (one upstream TestClient deprecation warning), Python SDK tests
passed, TypeScript SDK 31 passed. The commit for part A also carried earlier
uncommitted claim-search/MCP/deploy work it depends on. Backup dumps under
`deploy/deploy/backups` stay uncommitted.

## Full implementation sequence

| Stage | Status | Evidence / next result |
|---|---|---|
| 0 Audit | Complete for first slice | Baseline 33 tests; current 122 Python tests; previously qualified 21 browser scenarios (15 workspace + 6 MV3), not rerun in this backend slice |
| 1 Activity foundation | Implemented and locally tested | add-memory-activity-ledger; E01–E08 passed, real HTTP/CLI/restart/erasure |
| 2 Web/dashboard and CLI producer | Implemented and locally tested | B01–B06: real host outbox/session/task flow, CLI, 9 browser scenarios; guide and report linked below |
| 3 Messages/large text/assets | Implemented and locally tested | C01-C08: immutable revisions, resumable originals, Unicode spans, exact quotes, explicit SDK messages |
| 4 Voice | Implemented; bounded local qualification | V01–V07: real CPU ASR, browser recording/upload, immutable corrections, lexical search and original segment playback |
| 5 Additional connectors | In progress | GitHub metadata, MV3 task capture, real macOS foreground qualification, signed hint inbox; explicit Activity object quarantine/erasure fences implemented; automatic reconciliation and propagation pending |
| 6 Memory/reports | Planned | Sourced episodes, full-range metrics, temporal/correction and ACL |
| 7 Long-term archive | Planned | Streaming v2, cold index, current erasure restore gate and real restore |
| 8 Prevention/compensation | Planned | Version-checked authorized undo, no replayed external effects |
| 9 Qualification/release | Planned | Load/quality matrix and exact external limits |

## Owner acceptance matrix

All A01–A25 are **not yet qualified for the complete product**. Stage-1 tests
provide partial evidence only. Full browser/media/archive coverage stays open.

| Owner IDs | Implementation/qualification stages |
|---|---|
| A01, A02, A03, A04 | 1 identity/scope; repeat at 2–7 for all channels |
| A05, A06, A07, A08 | 1 receipts/recovery/coverage; extend to assets/connectors |
| A09, A10 | 2 SDK and 5 extension; stage 1 server capture gates |
| A11, A12 | 3 messages/assets, 4 voice |
| A13, A14, A15 | 4 real ASR, 6 extraction; deterministic no-model path in 1 |
| A16, A17 | 2 operation correlation and 6 temporal/report/ACL |
| A18, A19, A20 | 7 erasure/cold/archive/restore |
| A21 | 6 reports from all authorized records and explicit gaps |
| A22, A23 | 8 authorized compensation; replay never executes external actions |
| A24, A25 | 9 load, 7 migrations/restore; additive baseline in 1 |

Next concrete step: finish stage 5 with reconciliation against current provider
access and policy-controlled propagation. Signed hints are persisted, deduplicated
and marked pending/review-required. Explicit Activity object quarantine, bounded
purge and replay fences now have an [operator CLI](https://remnexa-site.davletvm.workers.dev/developers), but
no reconciliation worker or public webhook endpoint is claimed. The inbox is not
automatically acknowledged by those commands. See [notifications](https://remnexa-site.davletvm.workers.dev/developers).
Then implement stage 6: sourced episodes and full-range, ACL-filtered reports.
Memory remains the root agent's priority alongside separately owned ML/MetaModel/
World work; UI Engine E05 is queued. The bounded MV3 adapter uses the current
authenticated host; see [installation and limits](https://remnexa-site.davletvm.workers.dev/developers). Preserve current
host identity, content and durable receipt boundaries. Missing provider credentials
must remain explicit, not replaced by a mock support claim. Do not start MCP or
metamodel integration instead. Full-stream pointer/scroll/dwell and
replay coverage is not delivered by the current semantic capture profile; retain
it explicitly in later connector/asset qualification rather than claiming it works.

Stage-4 evidence: [report](../openspec/changes/add-memory-voice-transcripts/CODEX_REPORT.md),
[voice integration](https://remnexa-site.davletvm.workers.dev/developers), and [ASR measurements](research/SPEECH_QUALIFICATION.md).
Criteria commit `9eefdda` precedes backend commits `9c8425f`/`270faaa` and browser
commit `029f6b6`. Real PostgreSQL, pinned CPU Whisper and Chrome were used. Full
checks: 63 Python tests, 39 integration tests (subset), 15 browser scenarios,
Ruff and strict mypy (114 files). WAV EN/RU and Chrome WebM EN were qualified on
small synthetic fixtures. This does not qualify spontaneous speech, MP3, diarization,
production authentication, semantic episode integration, or long-term scale.

Stage-5 S08-B evidence: [report](../openspec/changes/add-memory-source-connectors/S08B_REPORT.md)
and [object-control runbook](https://remnexa-site.davletvm.workers.dev/developers). Criteria commit `bb78b28`
precedes implementation. Full regression: 122 passed, no skips, one existing
TestClient deprecation; strict mypy 149 files, Ruff and wheel/sdist passed.
New checks cover scoped quarantine, terminal erasure, current authority,
pagination, delayed pointers, competing commands, 105-record bounded purge/rebuild,
process restart and migration-marker compatibility. Real PostgreSQL and CLI
processes; synthetic event fixtures, no external provider mutation or new browser
qualification. Migration 2 requires stopping/draining old Activity services.

Stage-3 evidence: [report](../openspec/changes/add-memory-content-originals/CODEX_REPORT.md)
and [originals/messages guide](https://remnexa-site.davletvm.workers.dev/developers). Commit `7502b44`;
52 Python tests, 11 browser scenarios, Ruff and strict mypy passed. The reference
workspace exposes Messages with real PostgreSQL persistence and immutable revisions.
Message submission is online with explicit retry, not a durable offline queue.
Large-file upload/download is available through the authenticated API and CLI.
Semantic search over these new originals remains stage 6.

Stage-2 evidence: [report](../openspec/changes/add-memory-client-capture/CODEX_REPORT.md)
and [Web/CLI guide](https://remnexa-site.davletvm.workers.dev/developers). Reference app: loopback HTTP on configured
port 8822. Synthetic identities/tasks; real database commits, receipt protocol,
per-person timeline, persistent bounded browser queue and server outbox. Source
SDK is not published to a registry. Production host authentication remains an
integration requirement. 44 Python tests and 9 Chrome browser scenarios passed.
SDK: 13,455 bytes / gzip 4,373 bytes; measured bounded capture documented in guide.

Stage-1 evidence: [report](../openspec/changes/add-memory-activity-ledger/CODEX_REPORT.md)
and [client integration](https://remnexa-site.davletvm.workers.dev/developers). Checks: 41 tests; 28 live
integration tests; strict mypy 72 files; Ruff. Real loopback HTTP plus operator
CLI worker verified accepted/duplicate/process/restart/erase/rejected replay.
One upstream TestClient/httpx deprecation warning remains.

Important remaining limits: activity/content/transcripts do not feed semantic
episode search yet. Voice has separate lexical search; other binary extraction
is unavailable. Speech requires operator-installed pinned model/runtime files;
strict timestamp failures retain the original and show an error.
Capture is limited to the explicit task allowlist and opt-in submitted messages;
no activity/content v2 archives or cold restore; throughput not
qualified. Config ACL updates require process restart. Privileged identity/audit/
process/erase grants are namespace-wide. Processing failure requires operator
repair/restart; no claim of managed job retry scheduling or HA.

Owner steering (2026-10-22): finish the complete implementation prompt first.
Only afterwards read `brain-memory-metamodel-integration-analysis-2026-10-22.md`
and `JEV_JEPA_NACE_RESEARCH_RU.md`; these are read/consider-only, not authorization
to implement their proposed integration. They have not been read in this slice.
`memory-source-kit`, `GLiNER2-main`, `Jeva-main` and ZIP files
stay local and are not included in commits. Current continuation follows the
owner's main-branch instructions. The MV3 slice received limited independent
read-only agent review; three findings were fixed and covered by browser regressions. This is not a complete
security audit. Reports distinguish that review from implementation checks and
measured limitations.
