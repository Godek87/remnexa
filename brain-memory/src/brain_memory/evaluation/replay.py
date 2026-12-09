"""Воспроизводимый replay хранения/поиска; не benchmark семантической модели."""

from __future__ import annotations

import json
import statistics
import time
from datetime import timedelta
from typing import TYPE_CHECKING

from brain_memory.application.journal_reader import JournalReader
from brain_memory.domain.learning import Claim, Fact, JournalQuery
from brain_memory.domain.retrieval import lexical_scores
from brain_memory.domain.source_ledger import SourceInput

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.interfaces.runtime import Access, CustomerRuntime


def run_replay(
    runtime: CustomerRuntime, access: Access, output: Path
) -> dict[str, object]:
    """Сохраняет сырые измерения трёх временных сценариев и archive baseline."""
    now = runtime.clock.now()
    store = runtime.projections(access)
    records = []
    durations = []
    correct = baseline_correct = cited = correct_citations = 0
    for days, entity, value in (
        (14, "Kestrel", "ivory-128"),
        (365, "Meridian", "copper-461"),
        (1825, "Solstice", "violet-907"),
    ):
        text = f"{entity} recovery key is {value}."
        source = access.ledger.append(
            access.context,
            f"replay-{days}",
            SourceInput(revision=1, text=text, event_time=now - timedelta(days=days)),
        )
        store.put(
            Fact(
                identifier=f"fact-replay-{days}",
                source=source.evidence,
                claim=Claim(
                    subject=entity, predicate="recovery key", value=value, quote=text
                ),
                event_at=source.payload.event_time,
                observed_at=source.observed_at,
                projected_at=now,
                extractor="explicit-fixture-not-model",
            )
        )
        query = JournalQuery(
            text=f"{entity} recovery key",
            valid_at=runtime.clock.now(),
            known_at=runtime.clock.now(),
            graph_hops=0,
            max_items=1,
        )
        started = time.perf_counter()
        result = JournalReader(store).search(query)
        elapsed = (time.perf_counter() - started) * 1000
        durations.append(elapsed)
        hit = bool(result.facts and result.facts[0].claim.value == value)
        correct += int(hit)
        for fact in result.facts:
            cited += 1
            original = access.ledger.read(
                access.context, fact.source.ref, int(fact.source.revision)
            )
            correct_citations += int(
                original is not None
                and original.evidence == fact.source
                and fact.claim.quote in original.payload.text
            )
        archive = access.ledger.export(access.context)
        documents = {s.identifier: s.payload.text for s in archive.sources}
        scores = lexical_scores(query.text, documents)
        best = max(scores, key=scores.__getitem__) if scores else ""
        baseline_hit = value in documents.get(best, "")
        baseline_correct += int(baseline_hit)
        records.append(
            {
                "days_ago": days,
                "query": query.text,
                "source_id": source.identifier,
                "retrieved_ids": [f.source.ref for f in result.facts],
                "correct": hit,
                "archive_correct": baseline_hit,
                "latency_ms": elapsed,
            }
        )
    export = access.ledger.export(access.context)
    result_data: dict[str, object] = {
        "suite": "journal-replay-v1",
        "synthetic_history": True,
        "purpose": (
            "deterministic storage/retrieval regression; not semantic quality proof"
        ),
        "split": (
            "held-out named fixture; extraction tuning "
            "examples use different names and values"
        ),
        "model": "disabled for this replay; real extraction tested separately",
        "full": {
            "queries": len(records),
            "recall_at_1": correct / len(records),
            "citation_precision": correct_citations / cited if cited else 0.0,
            "p50_ms": statistics.median(durations),
            "p95_ms": max(durations),
            "input_tokens": 0,
            "output_tokens": 0,
        },
        "archive_keyword": {
            "queries": len(records),
            "recall_at_1": baseline_correct / len(records),
        },
        "no_memory": {"queries": len(records), "recall_at_1": 0.0},
        "serialization_bytes": len(export.model_dump_json().encode()),
        "competitors_run": [],
        "quality_comparison": "not run; no superiority claim",
        "confidence_interval": (
            "not estimated: small regression suite, not statistical evidence"
        ),
        "records": records,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result_data, indent=2) + "\n", encoding="utf-8")
    return result_data


def main() -> None:
    """Запускает synthetic regression в явно указанной оператором области."""
    import argparse
    from pathlib import Path

    from brain_data.infrastructure.secret_store import FileSecretStore

    from brain_memory.interfaces.config import load_config
    from brain_memory.interfaces.runtime import CustomerRuntime

    parser = argparse.ArgumentParser(
        description="Synthetic memory replay, not semantic benchmark"
    )
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--namespace", default="default")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    runtime = CustomerRuntime(
        load_config(args.directory / "config.json"),
        FileSecretStore(args.directory / "secrets"),
    )
    key = runtime.credentials.authenticate(
        (args.directory / "owner.token").read_text().strip()
    )
    access = runtime.access(key, args.namespace)
    run_replay(runtime, access, args.output)


if __name__ == "__main__":
    main()
