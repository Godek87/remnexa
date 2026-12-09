"""Тест fix-раунда 1 CH-015 (m3): tombstone ПЕРВЫМ — закреплено сбоем delete.

Рулинг 2 (порядок цикла удаления) закрепляется fault-injection'ом, а не только
порядком строк кода: ``VectorBackend.delete`` падает — но tombstone уже выписан
(PG — авторитет видимости), осиротевший chunk невидим; повтор чистки после
восстановления идемпотентен.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _revectorization_fixtures import (
    COLLECTION,
    build_harness,
    build_initial,
    make_request,
)

from brain_data import (
    DataDelta,
    InMemoryVectorBackend,
    VectorSourceVersion,
    revectorization_entity_id,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

pytest.importorskip("pyarrow")


class _FailingDeleteBackend(InMemoryVectorBackend):
    """Бэкенд с управляемым сбоем delete (fault-injection порядка рулинга 2)."""

    def __init__(self) -> None:
        super().__init__(metric="cosine")
        self.fail_delete = False

    def delete(self, collection: str, backend_ids: Sequence[str]) -> None:
        if self.fail_delete:
            msg = "delete упал (симуляция частичного сбоя после tombstone)"
            raise RuntimeError(msg)
        super().delete(collection, backend_ids)


def test_tombstone_written_before_delete_failure(tmp_path: Path) -> None:
    """Fix m3: при сбое delete tombstone уже выписан — chunk невидим.

    WHEN ``VectorBackend.delete`` падает при применении дельты с удалением —
    THEN tombstone записи И её chunks уже выписаны (tombstone ПЕРВЫМ, рулинг 2):
    осиротевший chunk физически остался в бэкенде, но невидим по компаратору —
    AND повтор чистки после восстановления идемпотентен: chunks удалены,
    видимость не изменилась.
    """
    failing = _FailingDeleteBackend()
    harness = build_harness(backend=failing)
    service = harness.service
    artifact = build_initial(harness, tmp_path)

    entity = revectorization_entity_id(("order_id",), {"order_id": "2"})
    chunk_ids = [
        record.vector_id
        for record in failing.records(COLLECTION)
        if record.source.primary_key == {"order_id": "2"}
    ]
    assert len(chunk_ids) == 1

    delta = DataDelta(source_epoch="epc_2", deleted=({"order_id": "2"},))
    request = make_request("source_record_changed")

    # Сбой между tombstone и delete: операция падает, но tombstone уже выписан.
    failing.fail_delete = True
    with pytest.raises(RuntimeError, match="delete упал"):
        service.apply_delta(artifact, delta, request, harness.context)
    # Chunk физически в бэкенде (чистка не прошла)...
    assert failing.count(COLLECTION) == 3
    # ...но запись и её chunk уже невидимы (tombstone — авторитет видимости).
    version = VectorSourceVersion(snapshot_id="epc_1")
    assert (
        harness.tombstones.is_visible(harness.scope, COLLECTION, entity, version)
        is False
    )
    assert (
        harness.tombstones.is_visible(harness.scope, COLLECTION, chunk_ids[0], version)
        is False
    )

    # Повтор чистки после восстановления идемпотентен: chunks удалены,
    # видимость та же, дублей нет.
    failing.fail_delete = False
    service.apply_delta(artifact, delta, request, harness.context)
    assert failing.count(COLLECTION) == 2
    assert not any(
        record.source.primary_key == {"order_id": "2"}
        for record in failing.records(COLLECTION)
    )
    assert (
        harness.tombstones.is_visible(harness.scope, COLLECTION, entity, version)
        is False
    )
