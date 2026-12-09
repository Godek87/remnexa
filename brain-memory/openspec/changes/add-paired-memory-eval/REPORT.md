# Report: paired evaluation with and without memory

Date: 2026-12-02. macOS, local PostgreSQL 5432, Ollama on loopback.

## Delivered

- `evaluation/paired.py`: fixture loader (quotes validated), idempotent ingest,
  retrieval via `JournalReader`, interleaved paired run, traces, report and
  regrade, `remnexa eval-paired` (`--model`, `--input` to regrade).
- `evaluation/fixtures/paired_v1.json`: synthetic, `"synthetic": true`.
- `OllamaMemory.answer` + `ModelAnswer`; the request options moved into
  `local_model.MODEL_OPTIONS` (same values as before) so the report can state them.

## Acceptance criteria → evidence

| # | Evidence |
|---|---|
| 1 same answerer, empty vs. real context | `test_both_modes_share_answerer_and_differ_only_in_context`; live `test_paired_run_writes_traces_and_report` (no_memory context `[]`, memory context non-empty for every memory question) |
| 2 traces + regrade | `test_report_counts_and_regrade_from_traces` (tampered stored grades are ignored), `test_cli_regrades_stored_traces` |
| 3 report fields | unit tests above; `report.json` in the runs below |
| 4 honest failure | `test_unavailable_model_is_an_error_not_a_skip` (fault and closed port 9), `test_cli_fails_honestly_without_model` (no model configured; model not installed); no output directory created |
| 5 idempotent ingest | second `evaluate` on the same namespace gives identical model calls; the 9b run reused the 4b install |
| 6 real run from scratch | below |
| 7 checks | see the commit: ruff, format, strict mypy, full pytest |

## Real runs

`remnexa init` → `init-db` → `eval-paired --model …` on a new tenant; the 4b run
took 22 s wall time for 32 model calls.

| Model (digest prefix) | Questions | Memory | No memory | Difference | Memory worse | Memory better |
|---|---|---|---|---|---|---|
| qwen3.5:4b-q4_K_M (d8b0f5e9) | 16 | 1.00 | 0.25 | +0.75 | 0 | 12 |
| qwen3.5:9b-q4_K_M (56671c2a) | 16 | 1.00 | 0.25 | +0.75 | 0 | 12 |

By kind: 12 memory questions 1.00 vs 0.00; 4 control questions 1.00 vs 1.00.
Without memory, 4b answered "unknown" 10/12 times and invented 2 answers (m04,
m12); 9b answered "unknown" 12/12. Control questions received 3–5 unrelated
facts in memory mode (keyword search matches common words) without harming the
answers. Options: temperature 0, num_predict 2500, num_ctx 8192. Traces:
`run-qwen3.5-4b/`, `run-qwen3.5-9b/`.

**Limits.** 16 synthetic questions; no significance estimated. The questions are
built so that the model cannot know the answers, so a large difference is
expected by design: the run shows the context reaches and is used by the
model, not that Remnexa improves real tasks. Extraction by model, vector search
and the claim-search path are not part of this run. Grading is substring
match. It can accept an answer that mentions the right value next to a wrong
one; the traces allow regrading with a stricter rule.

## Open

- Paired run over the claim-search path (`memory_claims`) with model extraction.
- A non-synthetic, owner-approved question set; a separate judge model.
