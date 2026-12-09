"""Коннектор PostgreSQL — connect-check и discovery (infrastructure, CH-007).

Адаптер порта :class:`~brain_data.application.connector.SourceConnector` для
PostgreSQL на ``psycopg`` (3.x). Секрет коннектора — DSN соединения (строка
``postgresql://…``): он приходит из ``SecretStore`` по ``credential_ref`` в
момент вызова и коннектору передаётся отдельным аргументом; между вызовами не
хранится.

Discovery снимает схему из каталога PostgreSQL: таблицы и колонки — из
``information_schema.columns`` (тип, nullable, ordinal-position), первичные ключи
— из ``information_schema.table_constraints``/``key_column_usage``. Системные
схемы (``pg_catalog``, ``information_schema``) исключаются — снимается схема
данных источника, не служебный каталог. Момент снятия — из инжектированного
``Clock`` (``created_at`` провенанса).
"""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

import psycopg
from brain_fabric.domain.provenance import BrainProvenance

from brain_data.domain.schema_artifact import ColumnInfo, SchemaArtifact, TableSchema

if TYPE_CHECKING:
    from datetime import datetime
    from typing import Protocol

    from brain_data.domain.source import SourceManifest

    class _Clock(Protocol):
        """Порт часов: момент снятия схемы (``created_at`` провенанса)."""

        def now(self) -> datetime:
            """Возвращает текущий момент (aware UTC)."""
            ...


# Служебные схемы PostgreSQL исключаются из discovery — снимается схема данных.
_SYSTEM_SCHEMAS: tuple[str, ...] = ("pg_catalog", "information_schema")

# Колонки таблиц источника с типами, nullable и порядком.
_COLUMNS_SQL = """
    SELECT table_schema, table_name, column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema NOT IN (%s, %s)
    ORDER BY table_schema, table_name, ordinal_position
"""

# Колонки первичных ключей таблиц источника в порядке ключа.
_PRIMARY_KEYS_SQL = """
    SELECT kcu.table_schema, kcu.table_name, kcu.column_name
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name
     AND tc.table_schema = kcu.table_schema
    WHERE tc.constraint_type = 'PRIMARY KEY'
      AND tc.table_schema NOT IN (%s, %s)
    ORDER BY kcu.table_schema, kcu.table_name, kcu.ordinal_position
"""


class PostgresConnector:
    """Адаптер PostgreSQL: connect-check и discovery схемы из каталога.

    Секрет (DSN соединения) передаётся аргументом каждого вызова — коннектор не
    держит соединения между вызовами и не хранит DSN.
    """

    def __init__(self, clock: _Clock) -> None:
        """Принимает часы явной зависимостью (момент снятия схемы)."""
        self._clock = clock

    def check(self, manifest: SourceManifest, secret: str) -> bool:
        """Проверяет соединение с PostgreSQL по DSN-секрету.

        Returns:
            ``True`` при успешном соединении (простой ``SELECT 1``).

        Raises:
            psycopg.Error: ошибка соединения/аутентификации — не глотается.
        """
        with psycopg.connect(secret) as conn:
            conn.execute("SELECT 1")
        return True

    def discover(self, manifest: SourceManifest, secret: str) -> SchemaArtifact:
        """Снимает схему источника (таблицы/колонки/типы/ключи) как артефакт.

        Returns:
            :class:`SchemaArtifact` с ``BrainProvenance`` (``source`` разрешим к
            источнику, ``inputs`` содержит ``source_id``, ``created_at`` — момент
            снятия из ``Clock``).

        Raises:
            psycopg.Error: ошибка соединения или снятия схемы.
        """
        with psycopg.connect(secret) as conn:
            columns_rows = conn.execute(_COLUMNS_SQL, _SYSTEM_SCHEMAS).fetchall()
            pk_rows = conn.execute(_PRIMARY_KEYS_SQL, _SYSTEM_SCHEMAS).fetchall()

        primary_keys: dict[tuple[str, str], list[str]] = defaultdict(list)
        for schema, table, column in pk_rows:
            primary_keys[(schema, table)].append(column)

        columns_by_table: dict[tuple[str, str], list[ColumnInfo]] = defaultdict(list)
        table_order: list[tuple[str, str]] = []
        for schema, table, column, data_type, is_nullable in columns_rows:
            key = (schema, table)
            if key not in columns_by_table:
                table_order.append(key)
            pk_columns = primary_keys.get(key, [])
            columns_by_table[key].append(
                ColumnInfo(
                    name=column,
                    data_type=data_type,
                    is_primary_key=column in pk_columns,
                    is_nullable=is_nullable == "YES",
                )
            )

        tables = tuple(
            TableSchema(
                name=table,
                namespace=schema,
                columns=tuple(columns_by_table[(schema, table)]),
                primary_key=tuple(primary_keys.get((schema, table), [])),
            )
            for schema, table in table_order
        )

        return SchemaArtifact(
            source_id=manifest.source_id,
            tables=tables,
            provenance=BrainProvenance(
                source=f"data-source:{manifest.source_id}",
                producer="brain-data",
                inputs=(manifest.source_id,),
                created_at=self._clock.now(),
            ),
        )


__all__ = ["PostgresConnector"]
