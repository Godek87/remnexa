# LongMemEval benchmark

Retrieval evaluation of the Remnexa journal on [LongMemEval](https://github.com/xiaowu0162/LongMemEval)
(ICLR 2025): 500 questions over long chat histories, six question types plus abstention.

Pipeline per question: fresh tenant → every haystack turn stored as a source
(split at 3,500 bytes) → local-model extraction → `/search` with the question →
retrieved facts mapped back to turns/sessions by source id.

```bash
cd brain-memory
ollama serve &                       # extraction model, default qwen3.5:4b-q4_K_M
mkdir -p benchmarks/longmemeval/data && curl -L -o benchmarks/longmemeval/data/longmemeval_oracle.json \
  https://huggingface.co/datasets/xiaowu0162/longmemeval-cleaned/resolve/main/longmemeval_oracle.json
uv run python benchmarks/longmemeval/run.py benchmarks/longmemeval/data/longmemeval_oracle.json \
  --limit 5 --out benchmarks/longmemeval/results/oracle.jsonl     # 5 questions per type, resumable
uv run python benchmarks/longmemeval/report.py benchmarks/longmemeval/results/oracle.jsonl
```

Requires the local PostgreSQL 17 `fabric` database and `brain_app` role (as for integration tests).

Metrics (abstention questions excluded, as in the paper): `session_any@k` / `session_all@k`
— any/all evidence sessions among the top-k retrieved sessions; `turn_any@k` — any
evidence turn (`has_answer`) among the top-k turns. Each output row also stores the
retrieved quotes (`context`) for the QA stage.

Cost: extraction is one local-model call per source (~17 s on an M-series laptop with
the 4B model). `oracle` has ~11k turns; `s` has ~50 sessions per question. Use
`--limit` and `--types` for stratified subsets. QA scoring (reader LLM + judge) is the next stage.
