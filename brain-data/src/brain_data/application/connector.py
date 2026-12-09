"""Порт коннектора источника — connect-check и discovery (application, CH-007).

Коннектор — граница между реестром и живым источником. Он получает манифест
(без секрета) и секрет отдельным аргументом — секрет приходит из ``SecretStore``
в момент вызова и никуда не сохраняется (design.md §1). Две операции:

* :meth:`SourceConnector.check` — проверка соединения: ``True`` при успехе,
  либо поднимает исключение соединения (его ловит health-монитор и переводит
  источник в ``UNAVAILABLE``);
* :meth:`SourceConnector.discover` — снятие схемы: возвращает
  :class:`~brain_data.domain.schema_artifact.SchemaArtifact` с провенансом.

Адаптеры (PostgreSQL, MySQL, файлы, S3) живут в infrastructure и реализуют этот
порт; реестр их не импортирует — тяжёлые драйверы за границей слоя (§20).
"""

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from brain_data.domain.schema_artifact import SchemaArtifact
    from brain_data.domain.source import SourceManifest


class SourceConnector(Protocol):
    """Порт доступа к живому источнику: проверка соединения и discovery.

    Секрет передаётся отдельным аргументом каждого вызова — коннектор не хранит
    его между вызовами и не извлекает сам (за извлечение из ``SecretStore``
    отвечает вызывающий).
    """

    def check(self, manifest: SourceManifest, secret: str) -> bool:
        """Проверяет соединение с источником.

        Args:
            manifest: манифест источника (без секрета).
            secret: значение секрета из ``SecretStore`` — только на время вызова.

        Returns:
            ``True`` при успешном соединении.

        Raises:
            Exception: любая ошибка соединения/аутентификации — не глотается,
                её интерпретирует health-монитор (проваленный check →
                ``UNAVAILABLE``).
        """
        ...

    def discover(self, manifest: SourceManifest, secret: str) -> SchemaArtifact:
        """Снимает схему источника как артефакт с провенансом.

        Args:
            manifest: манифест источника (без секрета).
            secret: значение секрета из ``SecretStore`` — только на время вызова.

        Returns:
            :class:`SchemaArtifact` — таблицы/колонки/типы/ключи с
            ``BrainProvenance`` (``source`` разрешим к источнику).

        Raises:
            Exception: ошибка соединения или снятия схемы.
        """
        ...


__all__ = ["SourceConnector"]
