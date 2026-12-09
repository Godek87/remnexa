"""Тест fix-раунда 1 CH-015 (M3): refresh не теряет delta.deleted молча.

Рулинг контроллера: реализация ``DataProjection.refresh``, не обрабатывающая
удаления, отвергает непустой ``deleted`` явным ``BrainFault``
``projection.deleted_unsupported`` (путь удалений — ``RevectorizationService``,
tombstone-первым). Проверены обе реализации порта: ``VectorProjection`` (CH-012)
и ``SqlProjection`` (CH-011); guard стоит ДО любого обращения к хранилищу.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from _revectorization_fixtures import MODEL_ID, SCHEMA, build_harness, build_initial
from brain_fabric import BrainProvenance, FaultError, TenantScope

from brain_data import DataDelta, ProjectionArtifact, SqlProjection

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def test_refresh_ports_reject_unhandled_deletes(tmp_path: Path) -> None:
    """Fix M3: непустой deleted на стандартных портах refresh — явный отказ.

    WHEN в ``VectorProjection.refresh`` / ``SqlProjection.refresh`` подана
    дельта с непустым ``deleted`` — THEN обе реализации отвергают её
    ``projection.deleted_unsupported`` (тихая потеря удалений запрещена; путь
    удалений — RevectorizationService CH-015) — AND guard срабатывает ДО
    обращения к хранилищу (SqlProjection с заведомо мёртвым DSN не коннектится).
    """
    delta = DataDelta(source_epoch="epc_2", deleted=({"order_id": "2"},))

    # VectorProjection (CH-012): живой адаптер стенда.
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)
    projection = harness.projection_for(MODEL_ID)
    with pytest.raises(FaultError) as vector_guard:
        projection.refresh(artifact, delta)
    assert vector_guard.value.fault.type == "projection.deleted_unsupported"

    # SqlProjection (CH-011): guard ДО соединения — мёртвый DSN не достигается.
    sql_projection = SqlProjection(
        "postgresql://invalid-host-ch015:1/void",
        TenantScope.for_tenant("tenant_ch015"),
        lambda: datetime(2026, 9, 6, tzinfo=UTC),
        dataset_for=harness.dataset_for,
    )
    sql_artifact = ProjectionArtifact(
        projection_id="prj_sql_ch015",
        dataset_id="ds_ch015",
        projection_type="sql",
        schema=SCHEMA,
        row_count=3,
        version=1,
        provenance=BrainProvenance(
            source="projection:prj_sql_ch015",
            producer="brain-data",
            inputs=("ds_ch015",),
            created_at=datetime(2026, 9, 6, tzinfo=UTC),
        ),
    )
    with pytest.raises(FaultError) as sql_guard:
        sql_projection.refresh(sql_artifact, delta)
    assert sql_guard.value.fault.type == "projection.deleted_unsupported"

    # Контракт RevectorizationService не задет: сервис подаёт в refresh дельту
    # БЕЗ deleted (цикл удаления исполняет сам) — путь удалений один.
    request_rows = DataDelta(source_epoch="epc_2", rows=())
    refreshed = projection.refresh(artifact, request_rows)
    assert refreshed.version == artifact.version + 1
