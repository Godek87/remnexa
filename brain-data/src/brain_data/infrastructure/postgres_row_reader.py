"""Читатель строк PostgreSQL по селектору датасета (infrastructure, CH-010).

Адаптер порта :class:`~brain_data.application.dataset_materializer.RowReader` для
PostgreSQL на ``psycopg`` (3.x). Читает живой источник в момент среза (вариант 2
design.md): снимает схему выбранной таблицы (колонки селектора, типы, ключи из
каталога PostgreSQL) и строки проекции. Секрет — DSN соединения из ``SecretStore``
по ``credential_ref``: приходит аргументом вызова, между вызовами не хранится.

Идентификаторы (схема, таблица, колонки) приходят из селектора и подставляются в
запрос через ``psycopg.sql`` (безопасное экранирование идентификаторов) — не
конкатенацией строк. Фильтр (``where``) — сырое SQL-условие ответственности
владельца селектора (доверенный ввод оператора, не пользовательский); подставляется
как есть после ``WHERE`` — риск ограничен доверенной границей оператора реестра.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import psycopg
from psycopg import sql

from brain_data.domain.schema_artifact import ColumnInfo, TableSchema

if TYPE_CHECKING:
    from brain_data.application.dataset_materializer import RowRead
    from brain_data.domain.dataset import DatasetSelector

# Служебные схемы PostgreSQL исключаются при снятии схемы таблицы селектора.
_SYSTEM_SCHEMAS: tuple[str, ...] = ("pg_catalog", "information_schema")

# Схема выбранной таблицы: колонки в ordinal-порядке с типом и nullable.
_TABLE_COLUMNS_SQL = """
    SELECT column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_name = %s AND table_schema = %s
    ORDER BY ordinal_position
"""

# Колонки первичного ключа выбранной таблицы в порядке ключа.
_TABLE_PK_SQL = """
    SELECT kcu.column_name
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name
     AND tc.table_schema = kcu.table_schema
    WHERE tc.constraint_type = 'PRIMARY KEY'
      AND tc.table_name = %s AND tc.table_schema = %s
    ORDER BY kcu.ordinal_position
"""

# Схема по умолчанию, если namespace в селекторе не задан.
_DEFAULT_NAMESPACE = "public"


class _PostgresRowRead:
    """Результат чтения PostgreSQL: схема таблицы и строки проекции."""

    def __init__(
        self, schema: TableSchema, rows: tuple[tuple[object, ...], ...]
    ) -> None:
        """Сохраняет снятую схему и прочитанные строки."""
        self._schema = schema
        self._rows = rows

    @property
    def schema(self) -> TableSchema:
        """Схема материализованной таблицы (колонки селектора)."""
        return self._schema

    @property
    def rows(self) -> tuple[tuple[object, ...], ...]:
        """Строки датасета как кортежи значений (порядок колонок схемы)."""
        return self._rows


class PostgresRowReader:
    """Адаптер PostgreSQL: чтение строк таблицы по селектору датасета.

    Секрет (DSN) передаётся аргументом каждого вызова — читатель не держит
    соединения между вызовами и не хранит DSN.
    """

    def read(self, selector: DatasetSelector, secret: str) -> RowRead:
        """Читает строки таблицы источника по селектору (колонки, фильтр).

        Снимает схему выбранной таблицы (колонки селектора либо все колонки, если
        селектор их не сужает), затем читает проекцию строк. Идентификаторы
        экранируются через ``psycopg.sql``; фильтр — доверенное условие оператора.

        Returns:
            :class:`RowRead` — схема (колонки селектора) и строки проекции.

        Raises:
            psycopg.Error: ошибка соединения или чтения.
            ValueError: колонка селектора отсутствует в таблице источника.
        """
        namespace = selector.namespace or _DEFAULT_NAMESPACE
        with psycopg.connect(secret) as conn:
            schema = self._read_schema(conn, selector, namespace)
            rows = self._read_rows(conn, selector, namespace, schema)
        return _PostgresRowRead(schema, rows)

    def _read_schema(
        self,
        conn: psycopg.Connection[tuple[object, ...]],
        selector: DatasetSelector,
        namespace: str,
    ) -> TableSchema:
        """Снимает схему выбранной таблицы, суженную до колонок селектора.

        Пустой набор колонок в селекторе означает «все колонки таблицы».
        Первичный ключ сужается до колонок, попавших в проекцию.

        Raises:
            ValueError: колонка селектора отсутствует в таблице источника —
                программная ошибка построения селектора (не доменная граница).
        """
        column_rows = conn.execute(
            _TABLE_COLUMNS_SQL, (selector.table, namespace)
        ).fetchall()
        available = {
            str(name): (str(data_type), str(is_nullable))
            for name, data_type, is_nullable in column_rows
        }
        selected = selector.columns or tuple(available)
        missing = [name for name in selected if name not in available]
        if missing:
            msg = (
                f"колонки {missing!r} отсутствуют в таблице"
                f" {namespace}.{selector.table}"
            )
            raise ValueError(msg)
        pk_rows = conn.execute(_TABLE_PK_SQL, (selector.table, namespace)).fetchall()
        pk_names = {str(name) for (name,) in pk_rows}
        columns = tuple(
            ColumnInfo(
                name=name,
                data_type=available[name][0],
                is_primary_key=name in pk_names,
                is_nullable=available[name][1] == "YES",
            )
            for name in selected
        )
        primary_key = tuple(name for name in selected if name in pk_names)
        return TableSchema(
            name=selector.table,
            namespace=namespace,
            columns=columns,
            primary_key=primary_key,
        )

    def _read_rows(
        self,
        conn: psycopg.Connection[tuple[object, ...]],
        selector: DatasetSelector,
        namespace: str,
        schema: TableSchema,
    ) -> tuple[tuple[object, ...], ...]:
        """Читает проекцию строк выбранной таблицы (детерминированный порядок).

        Порядок строк фиксируется ``ORDER BY`` по всем колонкам проекции —
        чтение той же версии байт-идентично (INV-DATA-003) не зависит от порядка
        выдачи планировщика. Фильтр (``where``) подставляется доверенным условием
        оператора после ``WHERE``.
        """
        column_idents = [sql.Identifier(c.name) for c in schema.columns]
        query = sql.SQL("SELECT {columns} FROM {table}").format(
            columns=sql.SQL(", ").join(column_idents),
            table=sql.Identifier(namespace, selector.table),
        )
        if selector.where:
            query = query + sql.SQL(" WHERE ") + sql.SQL(selector.where)
        query = query + sql.SQL(" ORDER BY ") + sql.SQL(", ").join(column_idents)
        rows = conn.execute(query).fetchall()
        return tuple(tuple(row) for row in rows)


__all__ = ["PostgresRowReader"]
