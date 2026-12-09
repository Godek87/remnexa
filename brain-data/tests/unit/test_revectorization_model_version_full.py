"""Тест 6.3 CH-015: смена версии модели → полный пересчёт с записью причины.

Привязка — Scenario «Смена версии модели вызывает полный пересчёт с записью
причины» (Req «Реестр триггеров и запись причины ревекторизации», spec.md
CH-015). Триггер ``embedding_model_version_changed`` меняет само
эмбеддинг-пространство — пересчитываются ВСЕ векторы новой моделью (design.md
решение 8), новая ``index_version`` публикуется атомарно, причина — в
провенансе и аудите; запуск без причины отвергается construction-time gate.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _revectorization_fixtures import (
    COLLECTION,
    MODEL_ID,
    STRATEGY,
    build_harness,
    build_initial,
    make_request,
)
from brain_fabric import FaultError

from brain_data import IndexVersion, ProjectionSpec, RevectorizationRequest

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def test_model_version_change_full_rebuild_with_recorded_reason(
    tmp_path: Path,
) -> None:
    """Scenario: смена версии модели вызывает полный пересчёт с записью причины.

    WHEN запускается ревекторизация по триггеру
    ``embedding_model_version_changed`` (старая→новая ``model_version``) —
    THEN выполняется полный пересчёт новой моделью, создаётся новая
    ``index_version`` (атомарно опубликованная через указатель), а
    ``RevectorizationReason`` (триггер + старая/новая версия модели) записан в
    провенанс артефакта и в аудит — AND тот же прогон без указанной причины
    отвергается ``BrainFault`` типа ``revectorization.reason_missing``.
    """
    harness = build_harness()
    harness.model_versions[MODEL_ID] = "v1"
    artifact = build_initial(harness, tmp_path)
    assert artifact.model.model_version == "v1"

    # Старая видимая версия (для различимости новой после publish).
    harness.pointer.publish(
        harness.scope,
        IndexVersion(
            index_version="idx-initial",
            backend="inmem",
            collection=COLLECTION,
            model_ref=artifact.model,
            lineage=("snapshot:epc_1",),
        ),
    )

    # Смена версии модели: v1 → v2; пересчёт пишет новую версию в её коллекцию,
    # публикация переключает указатель (частично записанное не наблюдаемо).
    harness.model_versions[MODEL_ID] = "v2"
    request = make_request(
        "embedding_model_version_changed", details={"model_version": "v1->v2"}
    )
    rebuilt = harness.service.rebuild_full(
        spec=ProjectionSpec(
            dataset_id="ds_ch015",
            projection_type="vector",
            parameters={"projection_id": f"{COLLECTION}_v2", "strategy": STRATEGY},
        ),
        dataset=harness.datasets["ds_ch015"],
        model_id=MODEL_ID,
        request=request,
        context=harness.context,
    )

    # Полный пересчёт новой моделью: все записи, модель v2.
    assert rebuilt.model.model_version == "v2"
    assert rebuilt.vector_count == 3
    assert all(
        record.embedding.model_version == "v2"
        for record in harness.backend.records(f"{COLLECTION}_v2")
    )

    # Новая index_version опубликована атомарно и отлична от прежней.
    visible = harness.pointer.visible(harness.scope)
    assert visible.index_version != "idx-initial"
    assert visible.model_ref.model_version == "v2"

    # Причина (триггер + старая/новая версия модели) — в провенансе и lineage.
    marker = request.reason.provenance_marker()
    assert "embedding_model_version_changed" in marker
    assert "v1->v2" in marker
    assert marker in rebuilt.provenance.inputs
    assert marker in visible.lineage

    # Причина — в аудите (факт, триггер, детали, старая→новая версия).
    audits = [
        record
        for record in harness.audit.records
        if record.after is not None
        and record.after.get("trigger") == "embedding_model_version_changed"
    ]
    assert len(audits) == 1
    after = audits[0].after
    assert after is not None
    assert after["details"] == {"model_version": "v1->v2"}
    assert after["mode"] == "full"
    assert after["old_index_version"] == "idx-initial"
    assert after["new_index_version"] == visible.index_version

    # Тот же прогон без причины: запрос не конструируется (§18 gate).
    with pytest.raises(FaultError) as excinfo:
        RevectorizationRequest.model_validate({"mode": "full"})
    assert excinfo.value.fault.type == "revectorization.reason_missing"
