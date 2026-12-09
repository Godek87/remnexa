"""Здоровье источника как capability через реестр CH-006 (application, CH-007).

Проверка соединения источника не молчит: её результат публикуется в
``CapabilityHealthRegistry`` (brain-fabric, CH-006) под именем capability
``data-source:<source_id>``. Успешный check → heartbeat ``HEALTHY``;
проваленный check (коннектор поднял ошибку соединения) → heartbeat
``UNAVAILABLE`` (design.md §4, спек-дельта Requirement «Здоровье источника —
capability»).

Событие смены состояния (``capability.status_changed``) порождает сам реестр
CH-006 и буферизует его; его доставка — обязанность вызывающего через
``registry.drain_events()`` (паттерн CH-006). Монитор состояние не хранит: он
лишь транслирует исход check в heartbeat реестра.

Секрет приходит извне (из ``SecretStore``) и передаётся коннектору на время
вызова — монитор его не сохраняет.
"""

from typing import TYPE_CHECKING

from brain_fabric.domain.health import BrainCapability

if TYPE_CHECKING:
    from brain_fabric.application.health_registry import CapabilityHealthRegistry

    from brain_data.application.connector import SourceConnector
    from brain_data.domain.source import SourceManifest


def source_capability_name(source_id: str) -> str:
    """Строит имя capability источника: ``data-source:<source_id>``."""
    return f"data-source:{source_id}"


class SourceHealthMonitor:
    """Транслирует исход connect-check источника в capability реестра CH-006.

    Монитор не владеет состоянием — точка истины о здоровье живёт в
    :class:`CapabilityHealthRegistry`. Он публикует capability источника и по
    результату :meth:`SourceConnector.check` двигает её heartbeat.
    """

    def __init__(self, registry: CapabilityHealthRegistry) -> None:
        """Принимает реестр здоровья CH-006 явной зависимостью."""
        self._registry = registry

    def publish(self, manifest: SourceManifest, *, owner: str = "brain-data") -> str:
        """Регистрирует capability источника в реестре — стартовое ``HEALTHY``.

        Регистрация в реестре CH-006 публикует переход в ``HEALTHY`` (событие в
        буфере реестра). Идемпотентности здесь нет: повторная публикация того
        же источника — ошибка (реестр поднимет ``ValueError``).

        Args:
            manifest: манифест зарегистрированного источника.
            owner: runtime-владелец capability (по умолчанию ``brain-data``).

        Returns:
            Имя опубликованной capability (``data-source:<source_id>``).
        """
        name = source_capability_name(manifest.source_id)
        self._registry.register(BrainCapability(name=name, owner=owner))
        return name

    def check(
        self,
        manifest: SourceManifest,
        connector: SourceConnector,
        secret: str,
    ) -> bool:
        """Проверяет соединение и публикует исход как здоровье capability.

        Успешный :meth:`SourceConnector.check` → heartbeat ``HEALTHY``; любая
        поднятая коннектором ошибка → heartbeat ``UNAVAILABLE`` (ошибка при
        этом гасится — её роль отражена в состоянии capability, а не в исключении
        читателя). Событие смены состояния порождает реестр; забрать его —
        ``registry.drain_events()`` (обязанность вызывающего).

        Args:
            manifest: манифест источника (capability уже опубликована).
            connector: адаптер источника (реализация порта ``SourceConnector``).
            secret: значение секрета из ``SecretStore`` — только на время вызова.

        Returns:
            ``True`` при успешном соединении, ``False`` при проваленном.
        """
        name = source_capability_name(manifest.source_id)
        try:
            connector.check(manifest, secret)
        except Exception:
            self._registry.heartbeat(name, health="UNAVAILABLE")
            return False
        self._registry.heartbeat(name, health="HEALTHY")
        return True


__all__ = ["SourceHealthMonitor", "source_capability_name"]
