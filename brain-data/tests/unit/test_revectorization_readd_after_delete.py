"""Тест fix-раунда 2 CH-015 (F1): переввод исходных значений после удаления.

Репро ревьюера (рантайм-подтверждённая дыра fallback'а): запись удалена дельтой
(tombstone, chunks сняты, снимок состояния снят), затем строго более новый
легитимный переввод со значениями, РАВНЫМИ исходной строке датасета (типовой
случай «запись восстановили»). До фикса fallback читал исходный Parquet (запись
там есть) → «ничего не изменилось» → ложный skip → запись навсегда
отсутствовала в индексе, хотя компаратор воскрешение разрешает. Рулинг F1:
fallback убран, нет снимка → изменение ЗНАЧИМО.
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
    VectorProjectionArtifact,
    VectorSourceVersion,
    revectorization_entity_id,
)

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def test_readd_with_original_values_after_delete_revectorizes(
    tmp_path: Path,
) -> None:
    """Fix F1: переввод исходных значений после удаления перевекторизуется.

    WHEN запись 2 удалена дельтой epc_2 (tombstone, chunks сняты, снимок
    состояния снят), затем строго более новый переввод epc_3 несёт значения,
    РАВНЫЕ исходной строке датасета — THEN перевекторизация ПРОИСХОДИТ (нет
    снимка в row_state → изменение значимо, консервативно; исходный Parquet не
    опрашивается) — AND запись присутствует в индексе: chunk снапшота epc_3 в
    бэкенде и видим по компаратору (воскрешение, которое разрешает компаратор,
    реально исполнено).
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)  # запись 2: bob @ epc_1
    request = make_request("source_record_changed")

    # Удаление записи 2 (снимок состояния снят — forget_row).
    after_delete = harness.service.apply_delta(
        artifact,
        DataDelta(source_epoch="epc_2", deleted=({"order_id": "2"},)),
        request,
        harness.context,
    )
    assert not any(
        record.source.primary_key == {"order_id": "2"}
        for record in harness.backend.records(COLLECTION)
    )

    # Строго более новый переввод с ИСХОДНЫМИ значениями датасета (epc_3 > epc_2).
    original_row = {
        "order_id": 2,
        "customer": "bob",
        "note": "hates orders",
        "email": "bob@example.com",
    }
    readded = harness.service.apply_delta(
        after_delete,
        DataDelta(source_epoch="epc_3", rows=(original_row,)),
        request,
        harness.context,
    )

    # Перевекторизация произошла: версия выросла, ложного skip нет.
    assert isinstance(readded, VectorProjectionArtifact)
    assert readded.version == after_delete.version + 1
    assert not any(
        record.after is not None and record.after.get("decision") == "skip"
        for record in harness.audit.records
    )

    # Запись в индексе: ровно один chunk снапшота epc_3, видимый по компаратору
    # (ключ вставки строго новее tombstone epc_2 — легитимное воскрешение).
    records_2 = [
        record
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "2"}
    ]
    assert len(records_2) == 1
    assert records_2[0].source_version.snapshot_id == "epc_3"
    version = VectorSourceVersion(snapshot_id="epc_3")
    entity = revectorization_entity_id(("order_id",), {"order_id": "2"})
    assert (
        harness.tombstones.is_visible(harness.scope, COLLECTION, entity, version)
        is True
    )
    assert (
        harness.tombstones.is_visible(
            harness.scope, COLLECTION, records_2[0].vector_id, version
        )
        is True
    )
