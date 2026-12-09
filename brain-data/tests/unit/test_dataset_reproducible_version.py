"""Тест 3.3 CH-010: повторное чтение той же версии байт-идентично.

Ровно один тест на Scenario «Повторное чтение той же версии байт-идентично»
спек-дельты dataset-materialization (привязка — в докстринге). Датасет версии V
записывается дважды из одних и тех же строк — контрольные суммы содержимого
совпадают (байт-идентичность, INV-DATA-003). Манифест версии V иммутабелен
(frozen): попытка изменить поле поднимает ошибку валидации pydantic. Требует
extra ``datasets`` (pyarrow) для писателя.
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from brain_fabric import BrainProvenance
from pydantic import ValidationError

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

_ROWS = ((1, "alice"), (2, "bob"), (3, "carol"))


class _StubRowRead:
    @property
    def schema(self) -> TableSchema:
        return _SCHEMA

    @property
    def rows(self) -> tuple[tuple[object, ...], ...]:
        return _ROWS


def _manifest(dataset_id: str) -> DataProductManifest:
    return DataProductManifest(
        dataset_id=dataset_id,
        tenant_id="tenant_a",
        source_id="src_pg",
        epoch_id="epc_1",
        epoch_class="STRICT",
        selector_fingerprint="fp",
        schema=_SCHEMA,
        row_count=len(_ROWS),
        provenance_completeness=1.0,
        version=1,
        provenance=BrainProvenance(
            source=f"dataset:{dataset_id}",
            producer="brain-data",
            inputs=("src_pg", "epc_1"),
            created_at=T1,
        ),
    )


def test_same_version_read_twice_is_byte_identical(tmp_path: Path) -> None:
    """Scenario: Повторное чтение той же версии байт-идентично.

    WHEN датасет версии V записан дважды из одних и тех же строк — THEN
    содержимое идентично (контрольная сумма артефакта совпадает) — AND манифест
    версии V иммутабелен (frozen).
    """
    writer = ParquetDatasetWriter(tmp_path / "first")
    other = ParquetDatasetWriter(tmp_path / "second")

    first = writer.write(_manifest("ds_v1"), _StubRowRead())
    second = other.write(_manifest("ds_v1"), _StubRowRead())

    # Контрольные суммы совпадают — содержимое байт-идентично (INV-DATA-003).
    assert first.checksum == second.checksum
    assert (
        Path(first.content_path).read_bytes() == Path(second.content_path).read_bytes()
    )

    # Манифест версии V иммутабелен: изменение поля отвергается pydantic.
    with pytest.raises(ValidationError):
        first.manifest.row_count = 999
