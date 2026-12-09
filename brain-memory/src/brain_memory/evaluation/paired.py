"""Paired run: the same questions answered with and without Remnexa context.

Both modes call the same answerer with the same instruction and options; the
only difference is the context list (journal search results vs. empty). Traces
keep everything needed to regrade without calling the model again. The default
question set is synthetic and small: the report states its size and does not
claim statistical significance.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Protocol, Self

from brain_fabric.domain.fault import FaultError
from pydantic import AwareDatetime, Field, model_validator

from brain_memory.application.journal_reader import JournalReader
from brain_memory.domain.learning import Claim, Fact, JournalQuery
from brain_memory.domain.models import MemoryModel
from brain_memory.domain.source_ledger import SourceInput

if TYPE_CHECKING:
    import argparse
    from collections.abc import Iterable, Mapping, Sequence

    from brain_memory.application.learning_ports import ProjectionStore
    from brain_memory.domain.learning import ModelAnswer, ModelUsage
    from brain_memory.interfaces.runtime import Access, CustomerRuntime

type Mode = Literal["memory", "no_memory"]
type Trace = dict[str, object]

FIXTURE = Path(__file__).parent / "fixtures" / "paired_v1.json"
MODES: tuple[Mode, ...] = ("memory", "no_memory")
CONTEXT_ITEMS = 5
CONTEXT_CHARS = 4000
FIXTURE_EXTRACTOR = "explicit-fixture-not-model"


class EvaluationUnavailableError(Exception):
    """The answering model cannot be used; no report is written."""


class Answerer(Protocol):
    """One model, one instruction; only the context differs between modes."""

    @property
    def version(self) -> str:
        """Adapter and model identity."""

    def answer(
        self, question: str, context: tuple[str, ...]
    ) -> tuple[ModelAnswer, ModelUsage]:
        """A short answer to the question."""


class FixtureFact(MemoryModel):
    """An explicit fact whose quote must occur in its source."""

    subject: str
    predicate: str
    value: str
    quote: str


class FixtureSource(MemoryModel):
    """One synthetic original."""

    id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,100}$")
    text: str
    facts: tuple[FixtureFact, ...]

    @model_validator(mode="after")
    def quotes_exist(self) -> Self:
        """Every fact is quoted verbatim from its own source."""
        if any(fact.quote not in self.text for fact in self.facts):
            raise ValueError("fixture quote not in source")
        return self


class FixtureQuestion(MemoryModel):
    """A question with the substrings that count as a correct answer."""

    id: str
    kind: Literal["memory", "control"]
    question: str
    accepted: tuple[str, ...] = Field(min_length=1)


class PairedFixture(MemoryModel):
    """A labelled question set; ``synthetic`` must be stated explicitly."""

    suite: str
    synthetic: bool
    note: str
    event_time: AwareDatetime
    sources: tuple[FixtureSource, ...]
    questions: tuple[FixtureQuestion, ...] = Field(min_length=1)


def load_fixture(path: Path = FIXTURE) -> PairedFixture:
    """Read and validate a question set."""
    return PairedFixture.model_validate_json(path.read_text(encoding="utf-8"))


def ingest(runtime: CustomerRuntime, access: Access, fixture: PairedFixture) -> None:
    """Store sources and their explicit facts; a repeat run changes nothing."""
    store = runtime.projections(access)
    for source in fixture.sources:
        entry = access.ledger.append(
            access.context,
            source.id,
            SourceInput(revision=1, text=source.text, event_time=fixture.event_time),
        )
        for index, fact in enumerate(source.facts):
            store.put(
                Fact(
                    identifier=f"fact-{source.id}-{index}",
                    source=entry.evidence,
                    claim=Claim(
                        subject=fact.subject,
                        predicate=fact.predicate,
                        value=fact.value,
                        quote=fact.quote,
                    ),
                    event_at=fixture.event_time,
                    observed_at=entry.observed_at,
                    projected_at=entry.observed_at,
                    extractor=FIXTURE_EXTRACTOR,
                )
            )


def retrieve(store: ProjectionStore, question: str, at: datetime) -> tuple[str, ...]:
    """Remnexa journal search rendered as quoted facts (no model involved)."""
    readout = JournalReader(store).search(
        JournalQuery(
            text=question,
            valid_at=at,
            known_at=at,
            max_items=CONTEXT_ITEMS,
            max_chars=CONTEXT_CHARS,
            graph_hops=0,
        )
    )
    return tuple(
        f'{f.claim.subject} | {f.claim.predicate} | {f.claim.value} | "{f.claim.quote}"'
        for f in readout.facts
    )


def grade(answer: str, accepted: Iterable[str]) -> bool:
    """Correct when any accepted string occurs in the answer (case-insensitive)."""
    text = " ".join(answer.casefold().split())
    return any(" ".join(a.casefold().split()) in text for a in accepted)


def run_paired(
    fixture: PairedFixture,
    contexts: Mapping[str, tuple[str, ...]],
    answerer: Answerer,
) -> list[Trace]:
    """Ask every question in both modes, interleaved, with identical settings."""
    traces: list[Trace] = []
    for question in fixture.questions:
        for mode in MODES:
            context = contexts[question.id] if mode == "memory" else ()
            try:
                result, usage = answerer.answer(question.question, context)
            except FaultError as error:
                msg = f"{error.fault.type}: {error.fault.message}"
                raise EvaluationUnavailableError(msg) from error
            traces.append(
                {
                    "suite": fixture.suite,
                    "synthetic": fixture.synthetic,
                    "mode": mode,
                    "question_id": question.id,
                    "kind": question.kind,
                    "question": question.question,
                    "context": list(context),
                    "answer": result.answer,
                    "accepted": list(question.accepted),
                    "correct": grade(result.answer, question.accepted),
                    "answerer": answerer.version,
                    "model": usage.model,
                    "model_digest": usage.model_digest,
                    "input_tokens": usage.input_tokens,
                    "output_tokens": usage.output_tokens,
                    "elapsed_ms": round(usage.elapsed_ms, 1),
                }
            )
    return traces


def _share(count: int, total: int) -> float:
    return round(count / total, 4) if total else 0.0


def report(traces: Sequence[Trace]) -> dict[str, object]:
    """Accuracy per mode from stored answers; grades are recomputed (regrade)."""
    graded: dict[tuple[str, str], bool] = {}
    kinds: dict[str, str] = {}
    for trace in traces:
        qid, mode = str(trace["question_id"]), str(trace["mode"])
        accepted = trace["accepted"]
        if not isinstance(accepted, list):
            raise TypeError("trace accepted must be a list")
        graded[qid, mode] = grade(str(trace["answer"]), map(str, accepted))
        kinds[qid] = str(trace["kind"])
    ids = sorted(kinds)
    if any((qid, mode) not in graded for qid in ids for mode in MODES):
        raise ValueError("traces are not paired")

    def summary(selected: list[str]) -> dict[str, object]:
        memory = sum(graded[q, "memory"] for q in selected)
        bare = sum(graded[q, "no_memory"] for q in selected)
        worse = sum(
            graded[q, "no_memory"] and not graded[q, "memory"] for q in selected
        )
        better = sum(
            graded[q, "memory"] and not graded[q, "no_memory"] for q in selected
        )
        return {
            "questions": len(selected),
            "accuracy": {
                "memory": _share(memory, len(selected)),
                "no_memory": _share(bare, len(selected)),
            },
            "difference": _share(memory - bare, len(selected)),
            "memory_worse": worse,
            "memory_better": better,
            "memory_worse_share": _share(worse, len(selected)),
            "memory_better_share": _share(better, len(selected)),
        }

    models = sorted({str(t["model"]) for t in traces})
    return {
        "suite": str(traces[0]["suite"]),
        "synthetic": all(t["synthetic"] is True for t in traces),
        **summary(ids),
        "by_kind": {
            kind: summary([q for q in ids if kinds[q] == kind])
            for kind in sorted(set(kinds.values()))
        },
        "answerer": sorted({str(t["answerer"]) for t in traces}),
        "model": models,
        "model_digest": sorted({str(t["model_digest"]) for t in traces}),
        "same_model_both_modes": len(models) == 1,
        "significance": (
            f"not estimated: {len(ids)} paired questions, no confidence interval "
            "or test computed"
        ),
    }


def markdown(result: Mapping[str, object], conditions: Mapping[str, object]) -> str:
    """Human-readable summary of one report."""
    accuracy = result["accuracy"]
    if not isinstance(accuracy, dict):
        raise TypeError("report accuracy must be a mapping")
    lines = [
        f"# Paired memory evaluation: {result['suite']}",
        "",
        f"Synthetic fixture: {result['synthetic']}. {result['significance']}.",
        "",
        "| | value |",
        "|---|---|",
        f"| questions | {result['questions']} |",
        f"| accuracy with memory | {accuracy['memory']} |",
        f"| accuracy without memory | {accuracy['no_memory']} |",
        f"| difference | {result['difference']} |",
        f"| memory made it worse | {result['memory_worse']} "
        f"({result['memory_worse_share']}) |",
        f"| memory made it better | {result['memory_better']} "
        f"({result['memory_better_share']}) |",
        "",
        "Conditions: `" + json.dumps(conditions, sort_keys=True) + "`",
        "",
    ]
    return "\n".join(lines)


def write_outputs(
    output: Path,
    traces: Sequence[Trace],
    result: Mapping[str, object],
    conditions: Mapping[str, object],
) -> None:
    """Traces (JSON lines), report.json and REPORT.md."""
    output.mkdir(parents=True, exist_ok=True)
    (output / "traces.jsonl").write_text(
        "".join(json.dumps(t, ensure_ascii=False) + "\n" for t in traces),
        encoding="utf-8",
    )
    (output / "report.json").write_text(
        json.dumps({**result, "conditions": conditions}, indent=2) + "\n",
        encoding="utf-8",
    )
    (output / "REPORT.md").write_text(markdown(result, conditions), encoding="utf-8")


def read_traces(path: Path) -> list[Trace]:
    """Load stored traces for regrading."""
    traces: list[Trace] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            item = json.loads(line)
            if not isinstance(item, dict):
                raise TypeError("trace line must be an object")
            traces.append(item)
    return traces


def evaluate(
    runtime: CustomerRuntime,
    access: Access,
    answerer: Answerer,
    output: Path,
    fixture: PairedFixture | None = None,
) -> dict[str, object]:
    """Ingest, retrieve, answer twice, then write traces and report."""
    chosen = fixture or load_fixture()
    ingest(runtime, access, chosen)
    store = runtime.projections(access)
    now = datetime.now(UTC)
    contexts = {q.id: retrieve(store, q.question, now) for q in chosen.questions}
    traces = run_paired(chosen, contexts, answerer)
    result = report(traces)
    from brain_memory.infrastructure.local_model import MODEL_OPTIONS

    conditions = {
        "run_at": now.isoformat(),
        "fixture": chosen.suite,
        "retrieval": "JournalReader keyword search, graph_hops=0",
        "context_items": CONTEXT_ITEMS,
        "context_chars": CONTEXT_CHARS,
        "facts": FIXTURE_EXTRACTOR,
        "model_options": dict(MODEL_OPTIONS),
    }
    write_outputs(output, traces, result, conditions)
    return result


def command(args: argparse.Namespace) -> None:
    """``remnexa eval-paired``: run, or regrade stored traces with ``--input``."""
    if args.output is None:
        raise SystemExit("eval-paired: --output DIR is required")
    if args.input is not None:
        traces = read_traces(args.input)
        result = report(traces)
        write_outputs(args.output, traces, result, {"regraded_from": str(args.input)})
        print(json.dumps(result, indent=2))
        return
    from brain_data.infrastructure.secret_store import FileSecretStore

    from brain_memory.infrastructure.local_model import LocalModelConfig, OllamaMemory
    from brain_memory.interfaces.config import load_config
    from brain_memory.interfaces.runtime import CustomerRuntime

    config = load_config(args.directory / "config.json")
    configured = config.local_model
    if args.model is None and configured is None:
        raise SystemExit(
            "eval-paired: no local model configured; pass --model NAME "
            "or set local_model in config.json. No report written."
        )
    model = (
        LocalModelConfig(model=args.model, url=configured.url)
        if args.model and configured
        else LocalModelConfig(model=args.model)
        if args.model
        else configured
    )
    if model is None:  # pragma: no cover - narrowed above
        raise SystemExit("eval-paired: no local model")
    runtime = CustomerRuntime(config, FileSecretStore(args.directory / "secrets"))
    key_file = args.key_file or args.directory / "owner.token"
    access = runtime.access(
        runtime.credentials.authenticate(key_file.read_text().strip()), args.namespace
    )
    try:
        result = evaluate(runtime, access, OllamaMemory(model), args.output)
    except EvaluationUnavailableError as error:
        raise SystemExit(
            f"eval-paired: local model unavailable ({error}). No report written."
        ) from error
    print(json.dumps(result, indent=2))
