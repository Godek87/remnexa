from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError
from pydantic import ValidationError

from brain_memory.infrastructure.hy_import import HyNode, import_node
from tests.support import NOW, Harness

if TYPE_CHECKING:
    from pathlib import Path


def test_m07_hy_import(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("support", kind="raw"))
    node = HyNode(
        node_id="hy-1",
        user_id="alice",
        workspace_id="work",
        layer="l2_fact",
        source_type="inferred",
        content="A hypothesis",
        valid_from=NOW,
    )
    draft = import_node(
        node, h.namespace, topic="topic", source=h.source, supporting_ids=("support",)
    )
    h.capture(draft)
    h.capture(
        import_node(
            node,
            h.namespace,
            topic="topic",
            source=h.source,
            supporting_ids=("support",),
        )
    )
    assert len(h.store.load(h.namespace).records) == 2
    assert draft.evidence_kind == "inferred"
    for field in ("user_id", "workspace_id"):
        with pytest.raises(FaultError):
            import_node(
                node.model_copy(update={field: "foreign"}),
                h.namespace,
                topic="topic",
                source=h.source,
            )
    with pytest.raises(ValidationError):
        HyNode.model_validate({**node.model_dump(), "layer": "l6_schema"})
    with pytest.raises(ValidationError):
        HyNode.model_validate({**node.model_dump(), "status": "shadow"})
    with pytest.raises(ValidationError):
        import_node(node, h.namespace, topic="topic", source=h.source)
