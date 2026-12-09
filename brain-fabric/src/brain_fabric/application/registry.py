"""Локальный реестр типов событий и политика версионирования.

До появления Schema Registry (волна 1b) реестр — единственная точка истины о
том, какие пары (тип, версия) события известны системе. Политика: несовместимое
изменение схемы payload выпускается только под новой версией; перерегистрация
существующей версии с другой схемой отвергается.
"""

from brain_fabric.domain.fault import raise_fault


class EventTypeRegistry:
    """Реестр зарегистрированных типов событий и их версий.

    Иммутабельность записей: пара (тип, версия) регистрируется один раз;
    попытка перерегистрации с другой схемой payload — ошибка программирования,
    а не BrainFault.
    """

    def __init__(self) -> None:
        """Создаёт пустой реестр."""
        self._schemas: dict[tuple[str, int], dict[str, object] | None] = {}

    def register(
        self,
        event_type: str,
        *,
        version: int,
        payload_schema: dict[str, object] | None = None,
    ) -> None:
        """Регистрирует пару (тип, версия) с опциональной схемой payload.

        Raises:
            ValueError: пара уже зарегистрирована с другой схемой — по политике
                версионирования несовместимое изменение требует новой версии.
        """
        key = (event_type, version)
        if key in self._schemas and self._schemas[key] != payload_schema:
            msg = (
                f"({event_type}, v{version}) уже зарегистрирован с другой схемой; "
                "несовместимое изменение требует новой версии"
            )
            raise ValueError(msg)
        self._schemas[key] = payload_schema

    def is_known(self, event_type: str, version: int) -> bool:
        """Отвечает, известна ли реестру пара (тип, версия)."""
        return (event_type, version) in self._schemas

    def payload_schema(self, event_type: str, version: int) -> dict[str, object] | None:
        """Возвращает схему payload пары (тип, версия), если она задана.

        Raises:
            KeyError: пара (тип, версия) не зарегистрирована.
        """
        return self._schemas[(event_type, version)]

    def ensure_known(self, event_type: str, version: int) -> None:
        """Проверяет известность пары (тип, версия) на границе.

        Raises:
            FaultError: ``event.unknown_version`` — пара не зарегистрирована.
        """
        if not self.is_known(event_type, version):
            raise_fault(
                "event.unknown_version",
                f"неизвестная версия типа события: {event_type} v{version}",
            )
