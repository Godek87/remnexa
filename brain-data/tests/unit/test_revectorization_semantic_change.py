"""Тест 6.2 CH-015: изменение семантической колонки вызывает перевекторизацию.

Привязка — Scenario «Изменение семантической колонки вызывает перевекторизацию»
(Req «Семантический детектор изменений — пропуск незначимого», spec.md CH-015).
Колонка ``customer`` входит в представление ``schema_aware_row_embedding`` —
её изменение значимо: запись перевекторизуется инкрементально (upsert по
``vector_id``), версия артефакта монотонно растёт, прежняя иммутабельна.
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


def test_semantic_column_change_revectorizes_incrementally(tmp_path: Path) -> None:
    """Scenario: изменение семантической колонки вызывает перевекторизацию.

    WHEN в ``DataDelta`` изменена колонка ``customer`` (входит в представление
    ``schema_aware_row_embedding``) — THEN детектор возвращает ``True`` и
    запись перевекторизуется инкрементально (upsert по ``vector_id``) с новым
    провенансом — AND новая версия артефакта монотонно следует за прежней,
    прежняя иммутабельна.
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)
    assert artifact.version == 1

    changed = {
        "order_id": 1,
        "customer": "alicia",
        "note": "loves orders",
        "email": "alice@example.com",
    }
    delta = DataDelta(source_epoch="epc_2", rows=(changed,))
    refreshed = harness.service.apply_delta(
        artifact, delta, make_request("source_record_changed"), harness.context
    )

    # Инкрементальный upsert по vector_id: у записи 1 ровно один вектор — со
    # снапшотом дельты (прежний chunk эпохи epc_1 заменён новым набором).
    assert isinstance(refreshed, VectorProjectionArtifact)
    records_1 = [
        record
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "1"}
    ]
    assert len(records_1) == 1
    assert records_1[0].source_version.snapshot_id == "epc_2"

    # Новая версия монотонно следует за прежней; прежний артефакт иммутабелен.
    assert refreshed.version == artifact.version + 1
    assert artifact.version == 1
    assert artifact.provenance.inputs[:2] == ("ds_ch015", "epc_1")

    # Новый провенанс: причина §18 и снапшот дельты разрешимы из версии.
    assert "epc_2" in refreshed.provenance.inputs
    assert any(
        marker.startswith("revectorization:source_record_changed")
        for marker in refreshed.provenance.inputs
    )

    # Новая версия опубликована атомарно через указатель (единый коммит).
    assert harness.pointer.visible(harness.scope).collection == COLLECTION
