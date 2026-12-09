"""Тест fix-раунда 2 CH-015 (F3): crash до publish — повтор допубликовывает.

Fault-injection: ``publish`` падает после применения инкремента. Снимки строк
фиксируются в row_state ПОСЛЕ publish (порядок F3), поэтому повтор той же
дельты не скипает строки как «подлинные дубликаты», честно повторяет инкремент
(идемпотентный upsert по ``vector_id``) и завершает публикацию — маркер
``index_version``/lineage продвинут, провенанс видимой версии отражает
применённый снапшот.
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

from brain_data import DataDelta, InMemoryPublishedIndexPointer

if TYPE_CHECKING:
    from pathlib import Path

    from brain_fabric import TenantScope

    from brain_data import IndexVersion

pytest.importorskip("pyarrow")


class _FailingOncePointer(InMemoryPublishedIndexPointer):
    """Указатель с управляемым сбоем publish (crash между refresh и publish)."""

    def __init__(self) -> None:
        super().__init__()
        self.fail_publish = False

    def publish(self, scope: TenantScope | None, version: IndexVersion) -> None:
        if self.fail_publish:
            msg = "publish упал (симуляция crash до публикации версии)"
            raise RuntimeError(msg)
        super().publish(scope, version)


def test_repeat_after_publish_crash_completes_publication(tmp_path: Path) -> None:
    """Fix F3: повтор дельты после crash до publish завершает публикацию.

    WHEN инкремент применён (upsert прошёл), но ``publish`` упал — THEN снимок
    состояния записи НЕ зафиксирован (record_row идёт после publish), и повтор
    той же дельты не скипается как дубликат: инкремент идемпотентно
    повторяется и версия ПУБЛИКУЕТСЯ — маркер видимой версии несёт причину §18
    и снапшот дельты — AND содержимое индекса не задублировано (upsert по
    ``vector_id``), состояние записи зафиксировано.
    """
    failing = _FailingOncePointer()
    harness = build_harness(pointer=failing)
    artifact = build_initial(harness, tmp_path)
    request = make_request("source_record_changed")
    delta = DataDelta(
        source_epoch="epc_2",
        rows=(
            {
                "order_id": 1,
                "customer": "alicia",
                "note": "loves orders",
                "email": "alice@example.com",
            },
        ),
    )

    # Crash между применённым инкрементом и публикацией версии.
    failing.fail_publish = True
    with pytest.raises(RuntimeError, match="publish упал"):
        harness.service.apply_delta(artifact, delta, request, harness.context)
    # Инкремент применён (вектор epc_2 в бэкенде), но снимок НЕ зафиксирован
    # (record_row после publish) и версия НЕ опубликована.
    assert any(
        record.source_version.snapshot_id == "epc_2"
        for record in harness.backend.records(COLLECTION)
    )
    assert (
        harness.row_state.latest_row(harness.scope, COLLECTION, {"order_id": "1"})
        is None
    )

    # Повтор той же операции: не скипается, идемпотентно повторяет инкремент и
    # ДОПУБЛИКОВЫВАЕТ версию.
    failing.fail_publish = False
    retried = harness.service.apply_delta(artifact, delta, request, harness.context)
    visible = failing.visible(harness.scope)
    assert visible.index_version.startswith("idx_")
    assert any(
        marker.startswith("revectorization:source_record_changed")
        for marker in visible.lineage
    )
    assert "snapshot:epc_2" in visible.lineage

    # Без дублей: у записи 1 ровно один вектор (upsert по vector_id);
    # снимок состояния теперь зафиксирован.
    records_1 = [
        record
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "1"}
    ]
    assert len(records_1) == 1
    snapshot = harness.row_state.latest_row(
        harness.scope, COLLECTION, {"order_id": "1"}
    )
    assert snapshot is not None
    assert snapshot.source_epoch == "epc_2"
    assert retried.version == artifact.version + 1
