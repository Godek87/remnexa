from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from brain_memory.domain.models import MemoryState
from tests.support import Harness

if TYPE_CHECKING:
    from pathlib import Path


def test_m01_evidence(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("episode", kind="episode", evidence_kind="observed"))
    h.clock.tick()
    h.capture(
        h.draft(
            "lesson",
            kind="experience",
            evidence_kind="inferred",
            supporting_ids=("episode",),
            applicability=("outpatient",),
        )
    )
    state = MemoryState.model_validate_json(h.store.load(h.namespace).model_dump_json())
    lesson = state.records[-1]
    assert lesson.draft.evidence_kind == "inferred"
    assert lesson.provenance.inputs == ("source-1", "episode")
    assert lesson.context.enterprise_epoch == "epoch-42"
    assert lesson.context.causation_id == "episode-source"
    assert lesson.draft.applicability == ("outpatient",)
    with pytest.raises(ValidationError):
        h.draft("unsupported", evidence_kind="inferred")
    assert len(state.receipts) == 2
