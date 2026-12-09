"""Коннектор MySQL — connect-check и discovery (infrastructure, CH-007).

Адаптер порта :class:`~brain_data.application.connector.SourceConnector` для
MySQL. Драйвер ``mysql-connector-python`` — optional-extra ``mysql``
(pyproject): в core-зависимости не тянется, импортируется лениво за guard'ом —
mypy и тесты ядра живут без extra. Секрет коннектора — DSN/URL соединения из
``SecretStore``; передаётся аргументом каждого вызова, не хранится.

Живой MySQL локально недоступен — интеграционного теста здесь нет; контракт
проверяется на фейке (тест ``test_connector_contract.py``). Живой тест — по
доступности инфраструктуры.

Discovery снимает схему из ``information_schema`` MySQL: таблицы/колонки/типы —
из ``COLUMNS``, первичные ключи — из ``KEY_COLUMN_USAGE`` по ограничению
``PRIMARY``. Системные схемы MySQL (``information_schema``, ``mysql``,
``performance_schema``, ``sys``) исключаются.
"""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING, Any

from brain_fabric.domain.provenance import BrainProvenance

from brain_data.domain.schema_artifact import ColumnInfo, SchemaArtifact, TableSchema

if TYPE_CHECKING:
    from datetime import datetime
    from typing import Protocol

    from brain_data.domain.source import SourceManifest

    class _Clock(Protocol):
        """Порт часов: момент снятия схемы."""

        def now(self) -> datetime:
            """Возвращает текущий момент (aware UTC)."""
            ...


# Системные схемы MySQL исключаются из discovery — снимается схема данных.
_SYSTEM_SCHEMAS: frozenset[str] = frozenset(
    {"information_schema", "mysql", "performance_schema", "sys"}
)


def _load_driver() -> Any:  # noqa: ANN401 — тип драйвера известен лишь с extra
    """Лениво импортирует драйвер MySQL (optional-extra ``mysql``).

    Raises:
        RuntimeError: extra ``mysql`` не установлен — импорт за guard'ом, чтобы
            ядро жило без тяжёлого драйвера.
    """
    try:
        import mysql.connector
    except ImportError as exc:  # pragma: no cover — путь без extra
        msg = "коннектор MySQL требует optional-extra 'mysql' (mysql-connector-python)"
        raise RuntimeError(msg) from exc
    return mysql.connector


class MySQLConnector:
    """Адаптер MySQL: connect-check и discovery из ``information_schema``.

    Драйвер импортируется лениво (см. :func:`_load_driver`) — ядро реестра не
    зависит от него. Секрет (DSN) передаётся аргументом каждого вызова.
    """

    def __init__(self, clock: _Clock) -> None:
        """Принимает часы явной зависимостью (момент снятия схемы)."""
        self._clock = clock

    def check(self, manifest: SourceManifest, secret: str) -> bool:
        """Проверяет соединение с MySQL по DSN-секрету.

        Returns:
            ``True`` при успешном соединении.

        Raises:
            Exception: ошибка соединения драйвера — не глотается.
        """
        driver = _load_driver()
        conn = driver.connect(**_parse_dsn(secret))
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchall()
            cursor.close()
        finally:
            conn.close()
        return True

    def discover(self, manifest: SourceManifest, secret: str) -> SchemaArtifact:
        """Снимает схему источника MySQL как артефакт с провенансом.

        Returns:
            :class:`SchemaArtifact` с ``BrainProvenance`` (``source`` разрешим к
            источнику).

        Raises:
            Exception: ошибка соединения или снятия схемы.
        """
        driver = _load_driver()
        conn = driver.connect(**_parse_dsn(secret))
        try:
            columns_rows = _fetch(
                conn,
                "SELECT table_schema, table_name, column_name, data_type, is_nullable"
                " FROM information_schema.columns"
                " ORDER BY table_schema, table_name, ordinal_position",
            )
            pk_rows = _fetch(
                conn,
                "SELECT table_schema, table_name, column_name"
                " FROM information_schema.key_column_usage"
                " WHERE constraint_name = 'PRIMARY'"
                " ORDER BY table_schema, table_name, ordinal_position",
            )
        finally:
            conn.close()

        return _build_artifact(
            manifest.source_id,
            columns_rows,
            pk_rows,
            self._clock.now(),
        )


def _parse_dsn(dsn: str) -> dict[str, Any]:
    """Разбирает DSN в kwargs драйвера MySQL.

    Поддержана URL-форма ``mysql://user:pass@host:port/db``; иное трактуется как
    имя хоста. Секрет используется только на время вызова.
    """
    from urllib.parse import urlparse

    parsed = urlparse(dsn)
    if parsed.scheme:
        kwargs: dict[str, Any] = {}
        if parsed.hostname:
            kwargs["host"] = parsed.hostname
        if parsed.port:
            kwargs["port"] = parsed.port
        if parsed.username:
            kwargs["user"] = parsed.username
        if parsed.password:
            kwargs["password"] = parsed.password
        database = parsed.path.lstrip("/")
        if database:
            kwargs["database"] = database
        return kwargs
    return {"host": dsn}


def _fetch(conn: Any, sql: str) -> list[tuple[Any, ...]]:  # noqa: ANN401 — тип драйвера за extra
    """Выполняет запрос и возвращает все строки (курсор закрывается)."""
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        return list(cursor.fetchall())
    finally:
        cursor.close()


def _build_artifact(
    source_id: str,
    columns_rows: list[tuple[Any, ...]],
    pk_rows: list[tuple[Any, ...]],
    now: datetime,
) -> SchemaArtifact:
    """Собирает :class:`SchemaArtifact` из строк каталога (общая форма discovery)."""
    primary_keys: dict[tuple[str, str], list[str]] = defaultdict(list)
    for schema, table, column in pk_rows:
        if schema in _SYSTEM_SCHEMAS:
            continue
        primary_keys[(schema, table)].append(column)

    columns_by_table: dict[tuple[str, str], list[ColumnInfo]] = defaultdict(list)
    table_order: list[tuple[str, str]] = []
    for schema, table, column, data_type, is_nullable in columns_rows:
        if schema in _SYSTEM_SCHEMAS:
            continue
        key = (schema, table)
        if key not in columns_by_table:
            table_order.append(key)
        columns_by_table[key].append(
            ColumnInfo(
                name=column,
                data_type=data_type,
                is_primary_key=column in primary_keys.get(key, []),
                is_nullable=str(is_nullable).upper() == "YES",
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
        source_id=source_id,
        tables=tables,
        provenance=BrainProvenance(
            source=f"data-source:{source_id}",
            producer="brain-data",
            inputs=(source_id,),
            created_at=now,
        ),
    )


__all__ = ["MySQLConnector"]
