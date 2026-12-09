"""Тест fix-раунда 1 CH-015 (C1): прежнее состояние = ТЕКУЩАЯ версия проекции.

Сценарий ревьюера (рулинг контроллера): две последовательные дельты и возврат
значения (alice → alicia → alice). До фикса детектор сравнивал вторую дельту с
ИСХОДНЫМ Parquet-снапшотом датасета, видел «ничего не изменилось» и давал
ложный skip — устаревший вектор ``alicia`` навсегда оставался в видимом
индексе. После фикса прежнее состояние записи — последнее применённое к записи
представление (``ProjectionRowState``), и вторая дельта НЕ скипается.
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

from brain_data import DataDelta, VectorProjectionArtifact

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def test_value_return_after_applied_delta_is_not_skipped(tmp_path: Path) -> None:
    """Fix C1: возврат значения после применённого инкремента не скипается.

    WHEN к проекции (датасет epc_1, ``customer=alice``) применена дельта epc_2
    (``alicia``), а затем дельта epc_3 возвращает ``alice`` — THEN вторая
    дельта НЕ скипается (прежнее состояние — ТЕКУЩАЯ версия проекции, т. е.
    ``alicia``, а не stale-снапшот исходного датасета): запись перевекторизуется,
    в индексе остаётся вектор снапшота epc_3 — AND устаревший вектор ``alicia``
    (epc_2) удалён из бэкенда, версия артефакта выросла дважды.
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)  # customer=alice @ epc_1
    request = make_request("source_record_changed")

    base = {
        "order_id": 1,
        "note": "loves orders",
        "email": "alice@example.com",
    }
    # Дельта epc_2: alice → alicia (применена, вектор alicia).
    v2 = harness.service.apply_delta(
        artifact,
        DataDelta(source_epoch="epc_2", rows=({**base, "customer": "alicia"},)),
        request,
        harness.context,
    )
    assert isinstance(v2, VectorProjectionArtifact)
    assert v2.version == artifact.version + 1

    # Дельта epc_3: возврат alicia → alice. Против ИСХОДНОГО датасета (alice)
    # изменений «нет» — но прежнее состояние ТЕКУЩЕЙ версии — alicia, поэтому
    # изменение семантично и дельта НЕ скипается.
    v3 = harness.service.apply_delta(
        v2,
        DataDelta(source_epoch="epc_3", rows=({**base, "customer": "alice"},)),
        request,
        harness.context,
    )
    assert isinstance(v3, VectorProjectionArtifact)
    assert v3.version == v2.version + 1

    # В индексе — ровно один вектор записи, снапшота epc_3 (не stale epc_2).
    records_1 = [
        record
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "1"}
    ]
    assert len(records_1) == 1
    assert records_1[0].source_version.snapshot_id == "epc_3"

    # Ложного skip не было: ни одной skip-записи аудита по этой записи.
    skips = [
        record
        for record in harness.audit.records
        if record.after is not None and record.after.get("decision") == "skip"
    ]
    assert skips == []

    # Контроль детектора: подлинный дубликат (то же состояние, что применено
    # последним) по-прежнему скипается — состояние ведётся по ТЕКУЩЕЙ версии.
    v3_again = harness.service.apply_delta(
        v3,
        DataDelta(source_epoch="epc_4", rows=({**base, "customer": "alice"},)),
        request,
        harness.context,
    )
    assert v3_again is v3  # версия не выросла — пайплайн не запускался
    assert any(
        record.after is not None and record.after.get("decision") == "skip"
        for record in harness.audit.records
    )
