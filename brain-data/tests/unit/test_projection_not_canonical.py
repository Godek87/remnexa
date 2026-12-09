"""Тест 3.5 CH-011: проекция не выдаётся за канонический источник (негативный).

Ровно один тест на Scenario «Проекция не выдаётся за канонический источник
(негативный)» спеки data-projection (привязка — в докстринге). Негативный тест
INV-DATA-002 (MUST): артефакт проекции производен по построению, и гейт
``ensure_canonical_source`` (application) отвергает попытку использовать его как
канонический источник чтения ``BrainFault`` типа ``projection.not_canonical`` —
при этом провенанс артефакта продолжает указывать на датасет-источник
(``inputs`` несёт ``dataset_id``). SourceRegistry (CH-007) не трогается: у
проекции нет source-манифеста по построению. Юнит: живой источник не нужен.
"""

from datetime import UTC, datetime

import pytest
from brain_fabric import BrainProvenance, FaultError

from brain_data import (
    ColumnInfo,
    ProjectionArtifact,
    TableSchema,
    ensure_canonical_source,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)

_SCHEMA = TableSchema(
    name="orders_sql",
    namespace="tenant_a",
    columns=(ColumnInfo(name="order_id", data_type="bigint", is_primary_key=True),),
    primary_key=("order_id",),
)


def _projection() -> ProjectionArtifact:
    """Артефакт sql-проекции с провенансом, ссылающимся на датасет-источник."""
    return ProjectionArtifact(
        projection_id="prj_orders_sql",
        dataset_id="ds_orders",
        projection_type="sql",
        schema=_SCHEMA,
        row_count=3,
        version=1,
        provenance=BrainProvenance(
            source="projection:prj_orders_sql",
            producer="brain-data",
            inputs=("ds_orders",),
            created_at=T1,
        ),
    )


def test_projection_not_offered_as_canonical_source() -> None:
    """Scenario: Проекция не выдаётся за канонический источник (негативный).

    WHEN код пытается объявить артефакт проекции каноническим источником
    (зарегистрировать как источник чтения) — THEN операция отвергается с
    BrainFault типа ``projection.not_canonical`` — AND провенанс артефакта
    продолжает указывать на датасет-источник.
    """
    projection = _projection()

    with pytest.raises(FaultError) as excinfo:
        ensure_canonical_source(projection)

    assert excinfo.value.fault.type == "projection.not_canonical"
    # Провенанс артефакта продолжает указывать на датасет-источник (не мутирован).
    assert projection.provenance.inputs == ("ds_orders",)
    assert projection.dataset_id == "ds_orders"
    assert "ds_orders" in excinfo.value.fault.message
