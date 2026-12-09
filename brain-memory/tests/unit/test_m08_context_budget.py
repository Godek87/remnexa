from datetime import timedelta
from typing import TYPE_CHECKING

from brain_memory.domain.selection import source_allowed
from tests.support import NOW, Harness

if TYPE_CHECKING:
    from pathlib import Path


def test_m08_context_budget(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("fact"))
    h.capture(
        h.draft("reminder", kind="intention", valid_until=NOW + timedelta(days=1))
    )
    assert not h.recall(exclude_sources=("business",))
    assert not source_allowed("mixed", (), ("secret",))
    assert not source_allowed("allowed", ("allowed",), ("allowed",))
    h.clock.tick(2)
    result = h.service.recall(h.context, h.namespace, h.query())
    assert [r.draft.id for r in result.entries] == ["fact"] and result.expired == 1
    tiny = h.service.recall(h.context, h.namespace, h.query(max_chars=1))
    assert tiny.truncated and not tiny.entries
    h.capture(
        h.draft(
            "derived",
            kind="experience",
            evidence_kind="inferred",
            supporting_ids=("fact",),
        )
    )
    limited = h.service.recall(h.context, h.namespace, h.query(support_budget=1))
    assert limited.unverified >= 1 and "derived" not in {
        r.draft.id for r in limited.entries
    }
    h.capture(h.draft("corrected", content="B", supersedes=("fact",)))
    assert "derived" not in h.recall()
    bounded = h.service.recall(h.context, h.namespace, h.query(evidence_budget=1))
    assert bounded.unverified > 0
