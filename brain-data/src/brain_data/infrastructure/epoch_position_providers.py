"""Поставщики позиций epoch по типам источников (infrastructure, CH-008).

Адаптеры порта :class:`~brain_data.application.epoch_coordinator.PositionProvider`
— каждый снимает позицию живого источника своего типа и возвращает
:class:`~brain_data.domain.epoch.EpochPosition` с видом точности (ADR-0005):

* :class:`PostgresPositionProvider` — LSN через ``pg_current_wal_flush_lsn()``
  живьём (psycopg — core). Точность — ``lower_bound`` по семантике DbHook v2:
  снапшот-позиция без остановки записи не точнее нижней границы (сценарий 3.1
  спек-дельты требует именно её; уточнение до ``exact`` — хвост dbhook-v2 после
  разморозки brain-storage, Out of Scope);
* :class:`MySQLPositionProvider` — binlog ``file:pos`` через
  ``SHOW MASTER STATUS`` (драйвер MySQL лениво за guard'ом optional-extra
  ``mysql`` — как коннекторы CH-007); контракт на фейке;
* :class:`FilePositionProvider` — версия файла (``file_version``) как
  ``mtime_ns:sha256`` (детерминированный хеш содержимого + mtime), без внешних
  драйверов; контракт на файле;
* :class:`S3PositionProvider` — ETag объекта (``object_etag``; SDK ``boto3``
  лениво за guard'ом optional-extra ``s3``); контракт на фейке.

Секрет (DSN/путь/конфиг) приходит из ``SecretStore`` в момент вызова и
поставщику передаётся аргументом — между вызовами не хранится (design.md §1).
Провал снятия (недоступный источник) поставщик *поднимает* исключением —
превращение в ``missing`` позицию делает координатор (epoch не блокируется).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

import psycopg

from brain_data.domain.epoch import EpochPosition

if TYPE_CHECKING:
    from brain_data.domain.epoch import EpochKind
    from brain_data.domain.source import SourceManifest


class PostgresPositionProvider:
    """Снимает LSN PostgreSQL как позицию точности ``lower_bound`` (DbHook v2)."""

    @property
    def kind(self) -> EpochKind:
        """Вид позиции — ``pg_lsn``."""
        return "pg_lsn"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        """Снимает текущий flush-LSN источника как позицию ``lower_bound``.

        ``pg_current_wal_flush_lsn()`` — позиция сброшенного на диск WAL. Без
        остановки записи (compute-to-data этого не позволяет) она не точнее
        нижней границы состояния, поэтому точность — ``lower_bound`` (ADR-0005,
        семантика DbHook v2; сценарий 3.1).

        Returns:
            Позиция ``pg_lsn`` со снятым LSN, точность ``lower_bound``.

        Raises:
            psycopg.Error: источник недоступен — координатор трактует как
                ``missing``.
        """
        with psycopg.connect(secret) as conn:
            row = conn.execute("SELECT pg_current_wal_flush_lsn()").fetchone()
        lsn = str(row[0]) if row is not None else None
        return EpochPosition(
            source_id=manifest.source_id,
            kind="pg_lsn",
            value=lsn,
            accuracy="lower_bound",
        )


class MySQLPositionProvider:
    """Снимает binlog ``file:pos`` MySQL как позицию точности ``exact``."""

    @property
    def kind(self) -> EpochKind:
        """Вид позиции — ``mysql_binlog``."""
        return "mysql_binlog"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        """Снимает координату binlog (``SHOW MASTER STATUS``) как ``file:pos``.

        Позиция binlog — точная координата в журнале репликации, поэтому точность
        ``exact``. Драйвер MySQL импортируется лениво за guard'ом optional-extra
        ``mysql`` (как коннекторы CH-007).

        Returns:
            Позиция ``mysql_binlog`` со значением ``<file>:<pos>``, точность
            ``exact``.

        Raises:
            RuntimeError: extra ``mysql`` не установлен.
            Exception: источник недоступен — координатор трактует как ``missing``.
        """
        driver = _load_mysql_driver()
        conn = driver.connect(**_parse_mysql_dsn(secret))
        try:
            cursor = conn.cursor()
            try:
                cursor.execute("SHOW MASTER STATUS")
                row = cursor.fetchone()
            finally:
                cursor.close()
        finally:
            conn.close()
        if row is None:
            msg = "SHOW MASTER STATUS пуст — binlog выключен на источнике"
            raise RuntimeError(msg)
        binlog_file, binlog_pos = row[0], row[1]
        return EpochPosition(
            source_id=manifest.source_id,
            kind="mysql_binlog",
            value=f"{binlog_file}:{binlog_pos}",
            accuracy="exact",
        )


class FilePositionProvider:
    """Снимает версию файла как ``mtime_ns:sha256`` — позиция точности ``exact``."""

    @property
    def kind(self) -> EpochKind:
        """Вид позиции — ``file_version`` (версия файлового источника)."""
        return "file_version"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        """Считает версию файла как ``<mtime_ns>:<sha256>`` его содержимого.

        Версия детерминирована содержимым и моментом изменения — при том же
        файле совпадает, при любом изменении меняется. Точность ``exact``:
        версия снимается атомарно по одному файлу.

        Returns:
            Позиция ``file_version`` со значением ``<mtime_ns>:<sha256>``,
            точность ``exact``.

        Raises:
            FileNotFoundError: файла нет — координатор трактует как ``missing``.
        """
        path = Path(secret)
        if not path.is_file():
            msg = f"файл источника недоступен: {secret!r}"
            raise FileNotFoundError(msg)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        mtime_ns = path.stat().st_mtime_ns
        return EpochPosition(
            source_id=manifest.source_id,
            kind="file_version",
            value=f"{mtime_ns}:{digest}",
            accuracy="exact",
        )


class S3PositionProvider:
    """Снимает ETag объекта S3 как позицию точности ``exact``."""

    @property
    def kind(self) -> EpochKind:
        """Вид позиции — ``object_etag`` (ETag объекта в хранилище)."""
        return "object_etag"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        """Снимает ETag объекта (``head_object``) как позицию ``exact``.

        Секрет — JSON-конфиг доступа (endpoint/ключи/bucket/key), как у
        S3-коннектора CH-007. SDK ``boto3`` импортируется лениво за guard'ом
        optional-extra ``s3``. ETag — версия конкретного объекта, точность
        ``exact``.

        Returns:
            Позиция ``object_etag`` со значением ETag (без кавычек), точность
            ``exact``.

        Raises:
            RuntimeError: extra ``s3`` не установлен.
            Exception: объект недоступен — координатор трактует как ``missing``.
        """
        config = json.loads(secret)
        client = _load_s3_client(config)
        response = client.head_object(Bucket=config["bucket"], Key=config["key"])
        etag = str(response["ETag"]).strip('"')
        return EpochPosition(
            source_id=manifest.source_id,
            kind="object_etag",
            value=etag,
            accuracy="exact",
        )


def _load_mysql_driver() -> Any:  # noqa: ANN401 — тип драйвера известен лишь с extra
    """Лениво импортирует драйвер MySQL (optional-extra ``mysql``).

    Raises:
        RuntimeError: extra ``mysql`` не установлен.
    """
    try:
        import mysql.connector
    except ImportError as exc:  # pragma: no cover — путь без extra
        msg = "поставщик binlog требует optional-extra 'mysql' (mysql-connector-python)"
        raise RuntimeError(msg) from exc
    return mysql.connector


def _parse_mysql_dsn(dsn: str) -> dict[str, Any]:
    """Разбирает DSN MySQL в kwargs драйвера (форма URL или имя хоста)."""
    from urllib.parse import urlparse

    parsed = urlparse(dsn)
    if not parsed.scheme:
        return {"host": dsn}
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


def _load_s3_client(config: dict[str, Any]) -> Any:  # noqa: ANN401 — тип клиента известен лишь с extra
    """Лениво строит клиента S3 через ``boto3`` (optional-extra ``s3``).

    Raises:
        RuntimeError: extra ``s3`` не установлен.
    """
    try:
        import boto3
    except ImportError as exc:  # pragma: no cover — путь без extra
        msg = "поставщик ETag требует optional-extra 's3' (boto3)"
        raise RuntimeError(msg) from exc
    return boto3.client(
        "s3",
        endpoint_url=config.get("endpoint_url"),
        aws_access_key_id=config.get("access_key_id"),
        aws_secret_access_key=config.get("secret_access_key"),
        region_name=config.get("region"),
    )


__all__ = [
    "FilePositionProvider",
    "MySQLPositionProvider",
    "PostgresPositionProvider",
    "S3PositionProvider",
]
