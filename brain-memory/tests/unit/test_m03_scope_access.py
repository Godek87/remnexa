from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError

from brain_memory.domain.models import MemoryNamespace
from tests.support import Harness

if TYPE_CHECKING:
    from pathlib import Path


def test_m03_scope_access(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft())
    for field, value in (("tenant_id", "other"), ("domain_id", "dental")):
        context = h.context.model_copy(update={field: value})
        assert h.verifier.verify(context, h.source) == "denied"
        with pytest.raises(FaultError):
            h.service.recall(context, h.namespace, h.query())
        with pytest.raises(FaultError):
            h.service.capture(context, h.namespace, h.draft("other"))
    for field in ("owner", "workspace"):
        ns = MemoryNamespace.model_validate(
            {**h.namespace.model_dump(), field: "other"}
        )
        with pytest.raises(FaultError):
            h.service.recall(h.context, ns, h.query())
    h.permissions.allowed.remove(h.namespace.permission("read"))
    with pytest.raises(FaultError):
        h.service.recall(h.context, h.namespace, h.query(known_at=h.clock.now()))
    assert h.store.load(h.namespace).generation == 1
