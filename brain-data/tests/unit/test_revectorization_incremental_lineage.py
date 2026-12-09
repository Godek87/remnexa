"""Тест 6.5 CH-015: инкремент векторизует только дельту и обновляет lineage.

Привязка — Scenario «Инкремент векторизует только дельту и обновляет lineage»
(Req «Инкрементальный upsert с обновлением lineage», spec.md CH-015).
Инкремент переиспользует refresh-путь CH-012 (mode=incremental) только над
изменившимися записями; векторы остальных записей не переписываются по
значению; новый артефакт версии+1 несёт lineage до снапшота дельты.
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


def test_increment_vectorizes_only_delta_and_updates_lineage(
    tmp_path: Path,
) -> None:
    """Scenario: инкремент векторизует только дельту и обновляет lineage.

    WHEN к существующей векторной проекции применён инкремент с ``DataDelta``
    из K=1 изменившейся записи — THEN пересчитывается вектор только этой записи
    (upsert по ``vector_id``), векторы остальных записей не переписываются по
    значению — AND новый артефакт версии ``version+1`` несёт обновлённый
    провенанс (lineage до снапшота источника дельты), прежняя версия
    иммутабельна.
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)
    before = {
        record.vector_id: record for record in harness.backend.records(COLLECTION)
    }
    assert len(before) == 3

    changed = {
        "order_id": 2,
        "customer": "bob",
        "note": "now loves orders",
        "email": "bob@example.com",
    }
    delta = DataDelta(source_epoch="epc_2", rows=(changed,))
    refreshed = harness.service.apply_delta(
        artifact, delta, make_request("source_record_changed"), harness.context
    )
    assert isinstance(refreshed, VectorProjectionArtifact)

    records = harness.backend.records(COLLECTION)
    # Записи вне дельты (1, 3) не переписаны по значению: те же vector_id и
    # побайтно те же записи, что до инкремента.
    for pk in ("1", "3"):
        untouched = [
            record
            for record in records
            if record.source.primary_key == {"order_id": pk}
        ]
        assert len(untouched) == 1
        assert untouched[0].vector_id in before
        assert untouched[0] == before[untouched[0].vector_id]
        assert untouched[0].source_version.snapshot_id == "epc_1"

    # Запись дельты (2) пересчитана: новый vector_id со снапшотом дельты.
    changed_records = [
        record for record in records if record.source.primary_key == {"order_id": "2"}
    ]
    assert len(changed_records) == 1
    assert changed_records[0].vector_id not in before
    assert changed_records[0].source_version.snapshot_id == "epc_2"

    # Новый артефакт версии+1 с lineage до снапшота дельты; прежний иммутабелен.
    assert refreshed.version == artifact.version + 1
    assert "epc_2" in refreshed.provenance.inputs
    assert artifact.version == 1
    assert "epc_2" not in artifact.provenance.inputs
