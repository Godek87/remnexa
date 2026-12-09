"""Тест 3.6 CH-011: запись проекции разрешима к исходной записи датасета.

Ровно один тест на Scenario «Запись проекции разрешима к исходной записи» спеки
data-projection (привязка — в докстринге). Запись sql-проекции несёт
идентификатор исходной записи (``_source_row_id`` из ключей discovery схемы
манифеста), и по нему находится исходная строка в артефакте датасета
(:func:`resolve_source_row`). Живой PostgreSQL не нужен: содержимое датасета —
реальный Parquet-артефакт CH-010, записанный ``ParquetDatasetWriter`` в tmp_path
(extra ``datasets``/pyarrow обязателен), а идентичность строится тем же приёмом,
что и в :meth:`SqlProjection.build` (по ключу discovery).
"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from brain_fabric import BrainProvenance

from brain_data import (
    ColumnInfo,
    DataProductManifest,
    ParquetDatasetWriter,
    TableSchema,
    resolve_source_row,
)
from brain_data.infrastructure.sql_projection import _source_row_id

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")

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


class _StaticRows:
    """RowRead-совместимое содержимое: схема и строки-кортежи (порядок колонок)."""

    def __init__(
        self, schema: TableSchema, rows: tuple[tuple[object, ...], ...]
    ) -> None:
        self._schema = schema
        self._rows = rows

    @property
    def schema(self) -> TableSchema:
        return self._schema

    @property
    def rows(self) -> tuple[tuple[object, ...], ...]:
        return self._rows


def _manifest() -> DataProductManifest:
    return DataProductManifest(
        dataset_id="ds_orders_it36",
        tenant_id="tenant_it36",
        source_id="src_pg_it36",
        epoch_id="epc_it36",
        epoch_class="STRICT",
        selector_fingerprint="fp_it36",
        schema=_SCHEMA,
        row_count=3,
        provenance_completeness=1.0,
        version=1,
        provenance=BrainProvenance(
            source="dataset:ds_orders_it36",
            producer="brain-data",
            inputs=("src_pg_it36", "epc_it36"),
            created_at=T1,
        ),
    )


def test_projection_row_resolves_to_source_record(tmp_path: Path) -> None:
    """Scenario: Запись проекции разрешима к исходной записи.

    WHEN из sql-проекции читается произвольная запись — THEN запись несёт
    идентификатор исходной записи датасета (``_source_row_id`` по ключу
    discovery) — AND по нему находится исходная строка в артефакте датасета.
    """
    writer = ParquetDatasetWriter(tmp_path)
    rows = _StaticRows(
        _SCHEMA,
        ((1, "alice"), (2, "bob"), (3, "carol")),
    )
    dataset = writer.write(_manifest(), rows)

    # Идентификатор произвольной записи проекции строится по ключу discovery.
    source_row_id = _source_row_id(["order_id"], {"order_id": 2, "customer": "bob"})

    # По идентификатору находится исходная строка в артефакте датасета.
    resolved = resolve_source_row(dataset, source_row_id)
    assert resolved is not None
    assert resolved["order_id"] == 2
    assert resolved["customer"] == "bob"

    # Несуществующий идентификатор не разрешается (идентичность честна: None).
    missing = _source_row_id(["order_id"], {"order_id": 99})
    assert resolve_source_row(dataset, missing) is None
