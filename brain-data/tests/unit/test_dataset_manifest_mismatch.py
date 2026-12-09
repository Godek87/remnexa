"""Тест 3.5 CH-010: манифест сходится с содержимым (несхождение → отказ записи).

Ровно один тест на Scenario «Манифест сходится с содержимым» спек-дельты
data-product-manifest (привязка — в докстринге). Подделка ``row_count`` манифеста
(заявлено больше, чем фактических строк) отвергается писателем с BrainFault типа
``dataset.manifest_mismatch`` — несхождение отвергается, не тихая правка. Файл при
этом не создаётся. Требует extra ``datasets`` (pyarrow) для писателя.
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from brain_fabric import BrainProvenance, FaultError

from brain_data import (
    ColumnInfo,
    DataProductManifest,
    ParquetDatasetWriter,
    TableSchema,
)

pyarrow = pytest.importorskip("pyarrow")

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)

_SCHEMA = TableSchema(
    name="orders",
    namespace="public",
    columns=(
        ColumnInfo(name="order_id", data_type="bigint", is_primary_key=True),
        ColumnInfo(name="customer", data_type="text"),
    ),
    primary_key=("order_id",),
)


class _StubRowRead:
    """Две фактические строки — при манифесте с ложным счётчиком 5."""

    @property
    def schema(self) -> TableSchema:
        return _SCHEMA

    @property
    def rows(self) -> tuple[tuple[object, ...], ...]:
        return ((1, "alice"), (2, "bob"))


def _manifest(row_count: int) -> DataProductManifest:
    return DataProductManifest(
        dataset_id="ds_mismatch_1",
        tenant_id="tenant_a",
        source_id="src_pg",
        epoch_id="epc_1",
        epoch_class="STRICT",
        selector_fingerprint="fp",
        schema=_SCHEMA,
        row_count=row_count,
        provenance_completeness=1.0,
        version=1,
        provenance=BrainProvenance(
            source="dataset:ds_mismatch_1",
            producer="brain-data",
            inputs=("src_pg", "epc_1"),
            created_at=T1,
        ),
    )


def test_manifest_row_count_mismatch_rejects_write(tmp_path: Path) -> None:
    """Scenario: Манифест сходится с содержимым.

    WHEN датасет материализован, но ``row_count`` манифеста подделан (5 при
    фактических 2) — THEN запись отвергается BrainFault типа
    ``dataset.manifest_mismatch`` (несхождение — отказ, не тихая правка), файл
    содержимого не создаётся.
    """
    writer = ParquetDatasetWriter(tmp_path)
    forged = _manifest(row_count=5)

    with pytest.raises(FaultError) as excinfo:
        writer.write(forged, _StubRowRead())

    assert excinfo.value.fault.type == "dataset.manifest_mismatch"
    assert not list(tmp_path.iterdir())


def test_manifest_row_count_match_writes_artifact(tmp_path: Path) -> None:
    """Контроль: честный счётчик (2 при фактических 2) пишет артефакт.

    Не отдельный Scenario — контрольная ветка того же требования: при сходящемся
    счётчике запись проходит, артефакт несёт путь и контрольную сумму.
    """
    writer = ParquetDatasetWriter(tmp_path)
    honest = _manifest(row_count=2)

    artifact = writer.write(honest, _StubRowRead())

    assert artifact.manifest.row_count == 2
    assert Path(artifact.content_path).exists()
    assert len(artifact.checksum) == 64  # sha256 hex
