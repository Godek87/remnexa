"""Parquet-писатель содержимого датасета (infrastructure, CH-010).

Адаптер порта :class:`~brain_data.application.dataset_materializer.DatasetWriter`,
пишущий содержимое датасета в Parquet. Драйвер ``pyarrow`` — optional-extra
``datasets`` (pyproject): в core-зависимости не тянется, импортируется лениво за
guard'ом — mypy и тесты ядра живут без extra (паттерн mysql/s3 CH-007, решение
владельца design.md 2026-09-03).

Инварианты записи:
* счётчик строк манифеста проверяется против фактического числа строк
  содержимого — несхождение отвергается ``dataset.manifest_mismatch`` (не тихая
  правка, спек-дельта data-product-manifest);
* контрольная сумма содержимого (sha256 файла) кладётся в артефакт — источник
  воспроизводимости (INV-DATA-003): повторное чтение той же версии байт-идентично,
  что проверяется совпадением контрольных сумм.

Детерминизм байтов: Parquet пишется без сжатия и с фиксированным размером
row-group, а строки приходят в детерминированном порядке от читателя (``ORDER
BY``) — тот же датасет даёт тот же файл и ту же контрольную сумму.
"""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Any

from brain_fabric.domain.fault import raise_fault

from brain_data.domain.dataset import DatasetArtifact

if TYPE_CHECKING:
    from pathlib import Path

    from brain_data.application.dataset_materializer import RowRead
    from brain_data.domain.dataset import DataProductManifest

# Размер row-group фиксирован ради детерминизма байтов (одинаковая разбивка).
_ROW_GROUP_SIZE = 65_536


def _load_pyarrow() -> tuple[Any, Any]:
    """Лениво импортирует ``pyarrow`` и ``pyarrow.parquet`` (extra ``datasets``).

    Returns:
        Пара модулей ``(pyarrow, pyarrow.parquet)``.

    Raises:
        RuntimeError: extra ``datasets`` не установлен (``pyarrow`` отсутствует)
            — импорт за guard'ом, чтобы ядро жило без тяжёлого драйвера.
    """
    try:
        import pyarrow
        import pyarrow.parquet
    except ImportError as exc:  # pragma: no cover — путь без extra
        msg = "Parquet-писатель требует optional-extra 'datasets' (pyarrow)"
        raise RuntimeError(msg) from exc
    return pyarrow, pyarrow.parquet


def _sha256_of(path: Path) -> str:
    """Считает sha256 файла содержимого (контрольная сумма артефакта)."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


class ParquetDatasetWriter:
    """Пишет содержимое датасета в Parquet с проверкой счётчика строк.

    Файлы кладутся в каталог, переданный конструктору; имя файла — по
    ``dataset_id`` манифеста (уникальность на арендатора обеспечивает каталог).
    """

    def __init__(self, base_dir: Path) -> None:
        """Принимает базовый каталог для файлов содержимого (Parquet)."""
        self._base_dir = base_dir

    def write(self, manifest: DataProductManifest, rows: RowRead) -> DatasetArtifact:
        """Пишет содержимое датасета и возвращает артефакт с контрольной суммой.

        Счётчик строк манифеста проверяется против фактического числа строк ДО
        записи — несхождение отвергается ``dataset.manifest_mismatch`` (файл не
        создаётся). После записи считается sha256 файла (контрольная сумма
        артефакта, INV-DATA-003).

        Returns:
            :class:`DatasetArtifact` — манифест, путь Parquet-файла и sha256.

        Raises:
            FaultError: ``dataset.manifest_mismatch`` — ``manifest.row_count`` не
                равен фактическому числу строк (несхождение манифеста с
                содержимым; отказ записи, не тихая правка).
            RuntimeError: extra ``datasets`` не установлен.
        """
        actual = len(rows.rows)
        if manifest.row_count != actual:
            raise_fault(
                "dataset.manifest_mismatch",
                f"счётчик строк манифеста {manifest.row_count} не сходится с"
                f" фактическим {actual} (датасет {manifest.dataset_id!r})",
            )
        pyarrow, parquet = _load_pyarrow()
        column_names = [column.name for column in manifest.schema_.columns]
        columns = [
            [row[index] for row in rows.rows] for index in range(len(column_names))
        ]
        table = pyarrow.table(dict(zip(column_names, columns, strict=True)))
        self._base_dir.mkdir(parents=True, exist_ok=True)
        content_path = self._base_dir / f"{manifest.dataset_id}.parquet"
        parquet.write_table(
            table,
            content_path,
            compression="none",
            row_group_size=_ROW_GROUP_SIZE,
        )
        return DatasetArtifact(
            manifest=manifest,
            content_path=str(content_path),
            checksum=_sha256_of(content_path),
        )


__all__ = ["ParquetDatasetWriter"]
