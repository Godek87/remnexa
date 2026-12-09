from typing import TYPE_CHECKING

from brain_memory.application.service import MemoryService
from brain_memory.infrastructure.file_evidence import EvidenceFile, FileEvidenceVerifier
from tests.support import Harness

if TYPE_CHECKING:
    from pathlib import Path


def test_m04_freshness_forget(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("a"))
    h.capture(
        h.draft(
            "lesson", kind="experience", evidence_kind="inferred", supporting_ids=("a",)
        )
    )
    h.path.write_text("changed revision")
    result = h.service.recall(h.context, h.namespace, h.query())
    assert not result.entries and result.withheld == 2
    h.path.write_text("Synthetic source: location A, then B. Episode and outcome.")
    h.permissions.allowed.remove("source.read")
    assert not h.recall()
    h.permissions.allowed.add("source.read")
    tiny = FileEvidenceVerifier(
        tmp_path,
        {("business", "source-1"): EvidenceFile("evidence.txt", "1", "source.read")},
        h.permissions,
        scope=h.namespace.scope,
        max_bytes=1,
    )
    service = MemoryService(h.store, h.permissions, tiny, h.clock)
    unknown = service.recall(h.context, h.namespace, h.query())
    assert not unknown.entries and unknown.unverified == 2
    link = tmp_path / "link.txt"
    link.symlink_to(h.path)
    verifier = FileEvidenceVerifier(
        tmp_path,
        {("business", "source-1"): EvidenceFile("link.txt", "1", "source.read")},
        h.permissions,
        scope=h.namespace.scope,
    )
    assert verifier.verify(h.context, h.source) == "unknown"
    h.service.forget(h.context, h.namespace, "a")
    h.service.forget(h.context, h.namespace, "a")
    assert not h.recall()
    state = h.store.load(h.namespace)
    assert len(state.records) == 2 and state.generation == 3
    assert state.receipts[-1].action == "forget"
