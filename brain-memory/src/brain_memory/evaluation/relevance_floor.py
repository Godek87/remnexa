"""How many claim-search results each relevance floor cuts; not a quality score.

The floor compares the fused RRF score (k=60). One channel scores at most
1/61, so a floor above that keeps only claims nominated by several channels;
at or below it the floor acts as a per-channel depth cut. This script prints
what each floor does to a fixed question set so a default is chosen from
measurements, not by eye.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from brain_memory.application.claim_search import search_claims
from brain_memory.domain.claim_search import RRF_K, ClaimQuery

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence
    from pathlib import Path

    from brain_memory.application.claim_search import ClaimNominator, ClaimReader
    from brain_memory.domain.claim_search import ClaimAnswer

FLOORS: tuple[float | None, ...] = (
    None,
    1 / (RRF_K + 20),
    1 / (RRF_K + 5),
    1 / (RRF_K + 2),
    1 / (RRF_K + 1),
    2 / (RRF_K + 10),
)
# Deliberately unrelated wording next to on-topic questions for the fixtures.
QUESTIONS: tuple[str, ...] = (
    "when is payment due?",
    "who signs the contract with Dana?",
    "can either party terminate?",
    "Dana approves the budget",
    "what is the capital of France?",
    "zebra",
)

type Search = Callable[[ClaimQuery], ClaimAnswer]


def floor_table(
    search: Search,
    questions: Sequence[str] = QUESTIONS,
    floors: Sequence[float | None] = FLOORS,
) -> dict[str, object]:
    """Run every question at every floor with budgets wide enough to see all."""
    rows = []
    for floor in floors:
        kept = cut = 0
        outcomes: dict[str, int] = {}
        for text in questions:
            answer = search(
                ClaimQuery(text=text, limit=50, max_chars=100_000, min_score=floor)
            )
            kept += len(answer.hits)
            cut += answer.dropped_by_threshold
            outcomes[answer.outcome] = outcomes.get(answer.outcome, 0) + 1
        rows.append(
            {
                "min_score": floor,
                "hits": kept,
                "dropped_by_threshold": cut,
                "outcomes": dict(sorted(outcomes.items())),
            }
        )
    return {
        "suite": "claim-relevance-floor-v1",
        "synthetic": True,
        "purpose": "counts what each floor removes; not a relevance benchmark",
        "rrf_k": RRF_K,
        "single_channel_max": 1 / (RRF_K + 1),
        "questions": list(questions),
        "rows": rows,
    }


def reader_search(
    reader: ClaimReader, nominators: Mapping[str, ClaimNominator] | None = None
) -> Search:
    """Bind a namespace reader (and optional hint channels) as a search."""
    return lambda query: search_claims(query, reader, nominators)


def write(table: Mapping[str, object], output: Path) -> None:
    """Persist the raw table as JSON."""
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(table, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    """Measure an operator-chosen namespace through the authorized runtime."""
    import argparse
    from pathlib import Path

    from brain_data.infrastructure.secret_store import FileSecretStore

    from brain_memory.interfaces.config import load_config
    from brain_memory.interfaces.runtime import CustomerRuntime

    parser = argparse.ArgumentParser(description="Claim relevance floor table")
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--namespace", default="default")
    parser.add_argument("--questions", type=Path, help="JSON list of strings")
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
    questions = (
        tuple(json.loads(args.questions.read_text())) if args.questions else QUESTIONS
    )
    table = floor_table(lambda q: runtime.search_claims(access, q), questions)
    write(table, args.output)
    print(json.dumps(table["rows"], indent=2))


if __name__ == "__main__":
    main()
