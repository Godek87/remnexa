"""Тест 3.3 CH-011: build незарегистрированного типа проекции отвергается.

Ровно один тест на Scenario «Незарегистрированный тип отвергается» спеки
data-projection (привязка — в докстринге). Реестр типов проекций (application)
знает лишь зарегистрированные адаптеры; build проекции типа без адаптера
отвергается ``BrainFault`` типа ``projection.unknown_type`` — до какого-либо
построения — а перечень зарегистрированных типов виден в сообщении для
диагностики. Юнит: адаптер-заглушка регистрируется под ``sql``, а строится
незарегистрированный ``vector`` — отказ раньше делегирования адаптеру.
"""

from datetime import UTC, datetime

import pytest
from brain_fabric import BrainProvenance, FaultError

from brain_data import (
    ColumnInfo,
    DataDelta,
    DataProductManifest,
    DatasetArtifact,
    ProjectionArtifact,
    ProjectionSpec,
    ProjectionTypeRegistry,
    TableSchema,
    ValidationResult,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)

_SCHEMA = TableSchema(
    name="orders",
    namespace="public",
    columns=(ColumnInfo(name="order_id", data_type="bigint", is_primary_key=True),),
    primary_key=("order_id",),
)


class _StubSqlAdapter:
    """Заглушка адаптера ``sql``: build не должен вызываться в этом тесте."""

    def build(
        self, spec: ProjectionSpec, dataset: DatasetArtifact
    ) -> ProjectionArtifact:  # pragma: no cover — тип vector не делегируется сюда
        msg = "build sql-адаптера не должен вызываться для типа vector"
        raise AssertionError(msg)

    def validate(
        self, artifact: ProjectionArtifact
    ) -> ValidationResult:  # pragma: no cover
        raise AssertionError

    def refresh(
        self, artifact: ProjectionArtifact, delta: DataDelta
    ) -> ProjectionArtifact:  # pragma: no cover
        raise AssertionError


def _dataset() -> DatasetArtifact:
    manifest = DataProductManifest(
        dataset_id="ds_orders",
        tenant_id="tenant_a",
        source_id="src_pg",
        epoch_id="epc_1",
        epoch_class="STRICT",
        selector_fingerprint="fp",
        schema=_SCHEMA,
        row_count=3,
        provenance_completeness=1.0,
        version=1,
        provenance=BrainProvenance(
            source="dataset:ds_orders",
            producer="brain-data",
            inputs=("src_pg", "epc_1"),
            created_at=T1,
        ),
    )
    return DatasetArtifact(
        manifest=manifest,
        content_path="/tmp/ds_orders.parquet",  # noqa: S108 — фейковый путь, файл не читается
        checksum="0" * 64,
    )


def test_build_unregistered_type_rejected_lists_registered_types() -> None:
    """Scenario: Незарегистрированный тип отвергается.

    WHEN запрошен build проекции типа, для которого не зарегистрирован адаптер —
    THEN операция отвергается с BrainFault типа ``projection.unknown_type`` — AND
    перечень зарегистрированных типов доступен для диагностики (в сообщении).
    """
    registry = ProjectionTypeRegistry()
    registry.register("sql", _StubSqlAdapter())

    spec = ProjectionSpec(dataset_id="ds_orders", projection_type="vector")

    with pytest.raises(FaultError) as excinfo:
        registry.build(spec, _dataset())

    assert excinfo.value.fault.type == "projection.unknown_type"
    # Перечень зарегистрированных типов виден в сообщении для диагностики.
    assert "vector" in excinfo.value.fault.message
    assert "sql" in excinfo.value.fault.message
