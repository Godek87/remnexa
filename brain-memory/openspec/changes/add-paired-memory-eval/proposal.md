# Paired evaluation: the same questions with and without Remnexa context

Idea (Sakana AI, Continuous Memory Machines): check that a memory mechanism is
actually used by switching it off and comparing results. Only the idea is
taken; no external code or datasets are used.

## Change

- `evaluation/paired.py`: one question set, two modes, one answering model.
  - `memory`: context = Remnexa journal search (`JournalReader.search`, the same
    reader as `POST /search`) over the fixture sources, rendered as quoted facts.
  - `no_memory`: context is empty. Everything else is identical: model, options
    (temperature 0, `num_predict`, `num_ctx`), instruction text and character budget.
- Traces: one JSON line per (mode, question) with question, context given, answer,
  accepted answers, grade and model usage. `regrade(traces)` rebuilds the report
  without calling the model.
- Report (`report.json` + `REPORT.md`): accuracy per mode, difference, number of
  questions, share where memory made the answer worse (and better), model name and
  digest, parameters, fixture version. No significance claim unless computed.
- Default set: `evaluation/fixtures/paired_v1.json`, marked `"synthetic": true`.
  Fictional entities, so the model cannot know the answers, plus a few control
  questions that need no memory. Facts are given explicitly by the fixture (with
  quotes that must exist in the source). Model extraction is **not** part of this
  measurement.
- CLI: `remnexa eval-paired --directory D --output DIR [--model NAME]`, and
  `remnexa eval-paired --directory D --input DIR/traces.jsonl --output DIR` to regrade.
- `OllamaMemory.answer(question, context)`: a short structured answer, loopback only.

## Acceptance criteria (written before code)

1. Both modes use the same answering callable, the same model identity and
   options. The `no_memory` context is exactly empty; the `memory` context is
   non-empty for memory questions (test with a recording fake model).
2. Traces hold question, context, answer, accepted answers and grade for both
   modes; `regrade(traces)` gives the same report as the run (unit test).
3. The report contains `questions`, `accuracy.memory`, `accuracy.no_memory`,
   `difference`, `memory_worse_share`, `memory_better_share`, `synthetic: true`
   and a significance field that says it was not estimated.
4. Unreachable or missing local model: the command exits non-zero with a message
   naming the cause; no report file is written and nothing is skipped silently
   (test against a closed loopback port).
5. Fixture ingestion is idempotent: a second run on the same namespace succeeds
   and gives the same contexts (live PostgreSQL).
6. One real run from an empty install (`remnexa init`, `init-db`, `eval-paired`)
   produces the report. Its real numbers and conditions go into this change's
   REPORT.md and READINESS.md.
7. Ruff, strict mypy and the full suite pass.
