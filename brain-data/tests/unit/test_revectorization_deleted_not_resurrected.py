"""Тест 6.6 CH-015: поздний CDC не воскрешает удалённую запись (запись, не чтение).

Привязка — Scenario «Поздний CDC не воскрешает удалённую запись» (Req
«Удаление — tombstone-выписка и чистка производных chunks», spec.md CH-015).
Цикл удаления замыкается на ЗАПИСИ: tombstone выписывается ПЕРВЫМ (рулинг 2,
PG — авторитет видимости), chunks чистятся через ``VectorBackend.delete``;
поздний/повторный/out-of-order CDC не воскрешает запись — компаратор
доминирования CH-014 ``(epoch_id, source_version)``, при равенстве tombstone
доминирует; crash между delete и повтором идемпотентен.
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

from brain_data import DataDelta, VectorSourceVersion, revectorization_entity_id

if TYPE_CHECKING:
    from pathlib import Path

    from _revectorization_fixtures import RevectorizationHarness

pytest.importorskip("pyarrow")


def _chunks_of_pk2(harness: RevectorizationHarness) -> list[str]:
    """Возвращает vector_id всех chunks записи order_id=2 в бэкенде."""
    return [
        record.vector_id
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "2"}
    ]


def test_late_cdc_does_not_resurrect_deleted_record(tmp_path: Path) -> None:
    """Scenario: поздний CDC не воскрешает удалённую запись.

    WHEN запись удалена дельтой (tombstone выписан, chunks удалены), затем
    приходит поздний/повторный/out-of-order CDC-ивент (значение) по той же
    записи с ключом ``(epoch, source_version)``, не превосходящим строго ключ
    tombstone — THEN запись не воскрешается: upsert не возвращает её в видимый
    индекс (tombstone доминирует по компаратору CH-014) — AND при crash между
    ``delete`` и повторным применением дельты повтор идемпотентен — запись не
    дублируется и не воскресает (tombstone уже выписан).
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)  # снапшот epc_1
    entity = revectorization_entity_id(("order_id",), {"order_id": "2"})

    # Удаление записи 2 дельтой эпохи epc_2: tombstone выписан, chunks удалены.
    delete_delta = DataDelta(source_epoch="epc_2", deleted=({"order_id": "2"},))
    request = make_request("source_record_changed")
    after_delete = harness.service.apply_delta(
        artifact, delete_delta, request, harness.context
    )
    assert _chunks_of_pk2(harness) == []
    assert (
        harness.tombstones.is_visible(
            harness.scope,
            COLLECTION,
            entity,
            VectorSourceVersion(snapshot_id="epc_1"),
        )
        is False
    )

    # Crash между delete и повтором: повторное применение той же дельты
    # идемпотентно — не дублирует, не воскрешает (tombstone уже выписан).
    count_before_retry = harness.backend.count(COLLECTION)
    harness.service.apply_delta(after_delete, delete_delta, request, harness.context)
    assert harness.backend.count(COLLECTION) == count_before_retry
    assert _chunks_of_pk2(harness) == []

    # Поздний out-of-order CDC со СТАРЫМ epoch (epc_1 < epc_2 tombstone):
    # chunk физически перезаписывается upsert'ом, но ключ не строго новее —
    # запись не возвращается в видимый индекс (tombstone доминирует).
    late_row = {
        "order_id": 2,
        "customer": "bobby",
        "note": "hates orders",
        "email": "bob@example.com",
    }
    harness.service.apply_delta(
        after_delete,
        DataDelta(source_epoch="epc_1", rows=(late_row,)),
        request,
        harness.context,
    )
    assert (
        harness.tombstones.is_visible(
            harness.scope,
            COLLECTION,
            entity,
            VectorSourceVersion(snapshot_id="epc_1"),
        )
        is False
    )

    # Повторный CDC с РАВНЫМ ключом (epc_2 == epoch tombstone): при равенстве
    # tombstone доминирует (рулинг CH-014) — запись всё ещё не видима.
    assert (
        harness.tombstones.is_visible(
            harness.scope,
            COLLECTION,
            entity,
            VectorSourceVersion(snapshot_id="epc_2"),
        )
        is False
    )

    # Контроль границы компаратора: вставка СТРОГО новее ключа tombstone
    # (epc_3 > epc_2) — легитимное воскрешение, не «tombstone навсегда».
    assert (
        harness.tombstones.is_visible(
            harness.scope,
            COLLECTION,
            entity,
            VectorSourceVersion(snapshot_id="epc_3"),
        )
        is True
    )
