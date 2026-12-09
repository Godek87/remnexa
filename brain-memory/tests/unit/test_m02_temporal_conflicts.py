from datetime import timedelta
from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError

from tests.support import NOW, Harness

if TYPE_CHECKING:
    from pathlib import Path


def test_m02_temporal_conflicts(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("a"))
    h.clock.tick(10)
    h.capture(
        h.draft(
            "b",
            content="Location B",
            valid_from=NOW + timedelta(days=5),
            supersedes=("a",),
        )
    )
    assert h.recall(valid_at=NOW + timedelta(days=3)) == ("a",)
    assert h.recall(known_at=NOW + timedelta(days=8)) == ("a",)
    assert h.recall() == ("b",)
    h.capture(h.draft("c", content="Conflicting report C"))
    result = h.service.recall(h.context, h.namespace, h.query())
    assert result.conflict_topics == ("patient-location",)
    assert {r.draft.id for r in result.entries} == {"b", "c"}
    with pytest.raises(FaultError, match="версия уже исправлена"):
        h.capture(h.draft("stale", supersedes=("a",)))
    with pytest.raises(FaultError, match="другого предмета"):
        h.capture(h.draft("cross", topic="another patient", supersedes=("b",)))
    with pytest.raises(FaultError, match="класс доказательства"):
        h.capture(
            h.draft(
                "promoted",
                evidence_kind="inferred",
                supporting_ids=("b",),
                supersedes=("b",),
            )
        )
