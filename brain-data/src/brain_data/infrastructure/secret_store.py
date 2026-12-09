"""Локальная реализация хранилища секретов (infrastructure, CH-007).

Разрешает ``credential_ref`` из переменных окружения или файлов на диске —
локальный вариант для разработки и MVP (design.md §1: хранилище секретов как
продукт — не объём CH-007; облачные секрет-менеджеры — волна 5). Форма порта
``SecretStore`` (application) соблюдена: наружу отдаётся только значение по
запросу, ничего не кэшируется в манифесте, аудите или событиях.
"""

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


class EnvSecretStore:
    """Секреты из переменных окружения по префиксу.

    ``credential_ref`` отображается в имя переменной окружения
    ``<prefix><CREDENTIAL_REF>`` (в верхнем регистре). Значение читается в
    момент запроса — секрет не хранится в объекте.
    """

    def __init__(self, *, prefix: str = "BRAIN_SECRET_") -> None:
        """Принимает префикс имён переменных окружения явной зависимостью."""
        self._prefix = prefix

    def get(self, credential_ref: str) -> str:
        """Возвращает секрет из переменной окружения.

        Raises:
            KeyError: переменная окружения для ``credential_ref`` не задана.
        """
        env_name = f"{self._prefix}{credential_ref.upper()}"
        value = os.environ.get(env_name)
        if value is None:
            msg = f"секрет не найден: {credential_ref!r} (env {env_name})"
            raise KeyError(msg)
        return value


class FileSecretStore:
    """Секреты из файлов в каталоге.

    ``credential_ref`` отображается в файл ``<directory>/<credential_ref>``;
    содержимое файла (с обрезанным хвостовым переводом строки) — значение
    секрета. Файл читается в момент запроса.
    """

    def __init__(self, directory: Path) -> None:
        """Принимает каталог секретов явной зависимостью."""
        self._directory = directory

    def get(self, credential_ref: str) -> str:
        """Возвращает секрет из файла каталога.

        Raises:
            KeyError: файл секрета для ``credential_ref`` отсутствует.
        """
        path = self._directory / credential_ref
        try:
            return path.read_text(encoding="utf-8").rstrip("\n")
        except OSError as exc:
            msg = f"секрет не найден: {credential_ref!r} ({path})"
            raise KeyError(msg) from exc
