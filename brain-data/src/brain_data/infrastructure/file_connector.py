"""Коннектор файлов CSV/XLSX — connect-check и discovery (infrastructure, CH-007).

Адаптер порта :class:`~brain_data.application.connector.SourceConnector` для
файловых источников. Секрет коннектора — путь к файлу (в общем случае — из
``SecretStore``; для локального файла это абсолютный путь). CSV читается
стандартной библиотекой; XLSX требует optional-extra ``files`` (``openpyxl``),
импортируемый лениво за guard'ом — ядро реестра от него не зависит.

Файловый источник моделируется как одна таблица (имя — имя файла без
расширения); колонки — заголовки первой строки, типы — ``text`` (в файле нет
объявленных типов), ключей нет. Живой тест — по доступности инфраструктуры;
контракт проверяется на реальных временных файлах в тестах.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import TYPE_CHECKING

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


class FileConnector:
    """Адаптер файлов CSV/XLSX: connect-check (файл читаем) и discovery заголовков.

    XLSX-путь тянет ``openpyxl`` лениво (optional-extra ``files``); CSV работает
    на ядре. Секрет (путь) передаётся аргументом каждого вызова.
    """

    def __init__(self, clock: _Clock) -> None:
        """Принимает часы явной зависимостью (момент снятия схемы)."""
        self._clock = clock

    def check(self, manifest: SourceManifest, secret: str) -> bool:
        """Проверяет доступность файла источника (существует и читаем).

        Returns:
            ``True`` при доступном файле.

        Raises:
            FileNotFoundError: файла нет по указанному пути.
            OSError: файл недоступен для чтения.
        """
        path = Path(secret)
        if not path.is_file():
            msg = f"файл источника недоступен: {secret!r}"
            raise FileNotFoundError(msg)
        with path.open("rb"):
            pass
        return True

    def discover(self, manifest: SourceManifest, secret: str) -> SchemaArtifact:
        """Снимает схему файла (одна таблица, колонки из заголовков) как артефакт.

        Returns:
            :class:`SchemaArtifact` с ``BrainProvenance`` (``source`` разрешим к
            источнику).

        Raises:
            FileNotFoundError: файла нет.
            ValueError: неподдерживаемое расширение файла.
        """
        path = Path(secret)
        if not path.is_file():
            msg = f"файл источника недоступен: {secret!r}"
            raise FileNotFoundError(msg)

        suffix = path.suffix.lower()
        if suffix == ".csv":
            headers = _csv_headers(path)
        elif suffix in {".xlsx", ".xlsm"}:
            headers = _xlsx_headers(path)
        else:
            msg = f"неподдерживаемое расширение файла: {suffix!r}"
            raise ValueError(msg)

        columns = tuple(
            ColumnInfo(name=header, data_type="text", is_nullable=True)
            for header in headers
        )
        table = TableSchema(name=path.stem, namespace=None, columns=columns)
        return SchemaArtifact(
            source_id=manifest.source_id,
            tables=(table,),
            provenance=BrainProvenance(
                source=f"data-source:{manifest.source_id}",
                producer="brain-data",
                inputs=(manifest.source_id,),
                created_at=self._clock.now(),
            ),
        )


def _csv_headers(path: Path) -> list[str]:
    """Читает заголовки первой строки CSV (пустой файл — пустой список)."""
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        return next(reader, [])


def _xlsx_headers(path: Path) -> list[str]:
    """Читает заголовки первой строки XLSX через ``openpyxl`` (extra ``files``).

    Raises:
        RuntimeError: extra ``files`` не установлен (``openpyxl`` отсутствует).
    """
    try:
        from openpyxl import (
            load_workbook,
        )
    except ImportError as exc:  # pragma: no cover — путь без extra
        msg = "коннектор XLSX требует optional-extra 'files' (openpyxl)"
        raise RuntimeError(msg) from exc

    workbook = load_workbook(path, read_only=True)
    try:
        sheet = workbook.active
        if sheet is None:
            return []
        first_row = next(sheet.iter_rows(min_row=1, max_row=1, values_only=True), ())
        return [str(cell) for cell in first_row if cell is not None]
    finally:
        workbook.close()


__all__ = ["FileConnector"]
