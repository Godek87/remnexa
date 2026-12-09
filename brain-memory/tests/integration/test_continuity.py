from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError

from brain_memory.application.intake import EpisodeIntake
from brain_memory.application.understanding import (
    MemoryCandidateSearch,
    UnderstandingMemory,
)
from brain_memory.domain.retrieval import CandidateBatch, MemoryQuestion
from brain_memory.domain.source_ledger import SourceInput
from tests.support import NOW, Harness

if TYPE_CHECKING:
    from pathlib import Path

    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.models import MemoryNamespace
    from tests.customer_support import Customer


def test_h01_retrieval(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("old", content="Orion service port 7521"))
    h.clock.tick()
    h.capture(h.draft("new", content="Orion service port 8137", supersedes=("old",)))

    class Search:
        def candidates(
            self, context: BrainContext, namespace: MemoryNamespace, text: str
        ) -> CandidateBatch:
            return CandidateBatch(
                ids=("old", "foreign"), provider="test", index_version="1"
            )

    search: MemoryCandidateSearch = Search()
    reader = UnderstandingMemory(h.store, h.service, h.verifier, h.clock, search)
    question = MemoryQuestion(text="Orion", query=h.query())
    result = reader.remember(h.context, h.namespace, question)
    assert [r.draft.id for r in result.entries] == ["new"]
    h.service.forget(h.context, h.namespace, "new")
    assert not reader.remember(h.context, h.namespace, question).entries
    h.permissions.allowed.clear()
    with pytest.raises(FaultError):
        reader.remember(h.context, h.namespace, question)


def test_h02_experience(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("decision", kind="decision", content="Use a transaction"))
    h.capture(
        h.draft(
            "failure",
            kind="failure",
            content="Missing rollback",
            supporting_ids=("decision",),
        )
    )
    h.capture(
        h.draft(
            "repair",
            kind="episode",
            content="Rollback and retry",
            supporting_ids=("failure",),
        )
    )
    h.capture(
        h.draft(
            "lesson",
            kind="experience",
            evidence_kind="inferred",
            content="Retry transaction after rollback",
            supporting_ids=("repair",),
            applicability=("PostgreSQL",),
        )
    )
    reader = UnderstandingMemory(h.store, h.service, h.verifier, h.clock)
    question = MemoryQuestion(
        text="transaction", query=h.query(kinds=("experience",)), graph_hops=4
    )
    result = reader.remember(h.context, h.namespace, question)
    assert [r.draft.id for r in result.entries] == ["lesson"]
    assert {r.draft.id for r in result.supporting_entries} == {
        "repair",
        "failure",
        "decision",
    }
    h.service.forget(h.context, h.namespace, "failure")
    assert not reader.remember(h.context, h.namespace, question).entries


@pytest.mark.integration
def test_h03_intake(customer: Customer) -> None:
    c = customer
    payload = SourceInput(revision=1, text="Original event", event_time=NOW)
    c.access.ledger.append(c.access.context, "interrupted", payload)
    intake = EpisodeIntake(c.access.ledger, c.access.memory)
    first = intake.ingest(c.access.context, c.access.namespace, "interrupted", payload)
    second = intake.ingest(c.access.context, c.access.namespace, "interrupted", payload)
    assert first == second
    assert len(c.access.ledger.export(c.access.context).sources) == 1
    assert len(c.access.ledger.export(c.access.context).memory.receipts) == 1


def test_h04_replay(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.clock.at = NOW - timedelta(days=365 * 5)
    h.capture(h.draft("old", content="rare copper key", valid_from=h.clock.at))
    oldtime = h.clock.now()
    h.clock.at = NOW
    h.capture(
        h.draft("new", content="rare silver key", valid_from=NOW, supersedes=("old",))
    )
    reader = UnderstandingMemory(h.store, h.service, h.verifier, h.clock)
    past = reader.remember(
        h.context,
        h.namespace,
        MemoryQuestion(text="key", query=h.query(valid_at=oldtime, known_at=oldtime)),
    )
    assert past.entries[0].draft.id == "old"
    present = reader.remember(
        h.context, h.namespace, MemoryQuestion(text="key", query=h.query())
    )
    assert present.entries[0].draft.id == "new"
    tiny = reader.remember(
        h.context, h.namespace, MemoryQuestion(text="key", query=h.query(max_chars=1))
    )
    assert tiny.truncated and tiny.insufficient_evidence
