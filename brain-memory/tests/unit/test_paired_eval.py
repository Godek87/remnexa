from datetime import UTC, datetime

import pytest
from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.learning import ModelAnswer, ModelUsage
from brain_memory.evaluation.paired import (
    EvaluationUnavailableError,
    PairedFixture,
    grade,
    load_fixture,
    report,
    run_paired,
)
from brain_memory.infrastructure.local_model import LocalModelConfig, OllamaMemory


class Recording:
    """Echoes the context; remembers every call to prove both modes match."""

    version = "recording-1"

    def __init__(self, *, fail: bool = False) -> None:
        self.calls: list[tuple[str, tuple[str, ...]]] = []
        self.fail = fail

    def answer(
        self, question: str, context: tuple[str, ...]
    ) -> tuple[ModelAnswer, ModelUsage]:
        if self.fail:
            raise_fault("memory.unavailable", "local model request failed")
        self.calls.append((question, context))
        if "France" in question:
            return ModelAnswer(answer="Paris"), ModelUsage(model="fake")
        return ModelAnswer(answer=" ".join(context) or "unknown"), ModelUsage(
            model="fake"
        )


def fixture() -> PairedFixture:
    return PairedFixture.model_validate(
        {
            "suite": "unit",
            "synthetic": True,
            "note": "unit",
            "event_time": datetime(2026, 1, 1, tzinfo=UTC),
            "sources": [],
            "questions": [
                {
                    "id": "a",
                    "kind": "memory",
                    "question": "rent?",
                    "accepted": ["18400"],
                },
                {
                    "id": "b",
                    "kind": "control",
                    "question": "France?",
                    "accepted": ["Paris"],
                },
                {"id": "c", "kind": "memory", "question": "who?", "accepted": ["Ines"]},
            ],
        }
    )


CONTEXTS = {"a": ("rent | 18400",), "b": ("noise",), "c": ("Bastien",)}


def test_both_modes_share_answerer_and_differ_only_in_context() -> None:
    model = Recording()
    traces = run_paired(fixture(), CONTEXTS, model)
    assert [(t["question_id"], t["mode"]) for t in traces] == [
        ("a", "memory"),
        ("a", "no_memory"),
        ("b", "memory"),
        ("b", "no_memory"),
        ("c", "memory"),
        ("c", "no_memory"),
    ]
    assert [ctx for _, ctx in model.calls[1::2]] == [(), (), ()]
    assert [ctx for _, ctx in model.calls[0::2]] == list(CONTEXTS.values())
    assert {t["answerer"] for t in traces} == {"recording-1"}
    for key in ("question", "context", "answer", "accepted", "correct"):
        assert all(key in t for t in traces)


def test_report_counts_and_regrade_from_traces() -> None:
    traces = run_paired(fixture(), CONTEXTS, Recording())
    result = report(traces)
    assert result["questions"] == 3
    assert result["accuracy"] == {"memory": 0.6667, "no_memory": 0.3333}
    assert result["difference"] == 0.3333
    assert (result["memory_better"], result["memory_worse"]) == (1, 0)
    assert result["synthetic"] is True
    assert result["same_model_both_modes"] is True
    assert "not estimated" in str(result["significance"])
    # regrade: a changed stored grade is ignored, answers are graded again
    tampered = [{**t, "correct": not t["correct"]} for t in traces]
    assert report(tampered) == result
    with pytest.raises(ValueError, match="not paired"):
        report(traces[:-1])


def test_memory_worse_is_counted() -> None:
    traces = run_paired(fixture(), {**CONTEXTS, "b": ("Lyon",)}, Recording())
    bad = [
        {**t, "answer": "Lyon"}
        if (t["question_id"], t["mode"]) == ("b", "memory")
        else t
        for t in traces
    ]
    result = report(bad)
    assert (result["memory_worse"], result["memory_worse_share"]) == (1, 0.3333)


def test_unavailable_model_is_an_error_not_a_skip() -> None:
    with pytest.raises(EvaluationUnavailableError, match=r"memory\.unavailable"):
        run_paired(fixture(), CONTEXTS, Recording(fail=True))
    closed = OllamaMemory(LocalModelConfig(model="x", url="http://127.0.0.1:9"))
    with pytest.raises(EvaluationUnavailableError, match="unavailable"):
        run_paired(fixture(), CONTEXTS, closed)


def test_default_fixture_is_marked_synthetic_and_quoted() -> None:
    data = load_fixture()
    assert data.synthetic is True
    assert {q.kind for q in data.questions} == {"memory", "control"}
    assert grade("It is 18,400 euros.", ("18400", "18,400"))
    assert not grade("unknown", ("Tallinn",))
