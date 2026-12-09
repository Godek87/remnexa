"""Реестр здоровья capability, heartbeat и резолвер fallback (CH-006).

Реестр — точка истины о том, кто жив, кто деградировал и чем заменить.
Runtime регистрирует свои capability при старте и подтверждает жизнь
heartbeat'ом; просроченный heartbeat переводит capability в ``UNAVAILABLE``
без участия самого runtime — умерший процесс не отчитается сам, поэтому
переход по просрочке фиксирует сам реестр в момент проверки/чтения.

Clock — явная зависимость (:class:`Clock`): решение «просрочен ли heartbeat»
принимается только через инжектированные часы, ``datetime.now()`` в доменной
логике переходов не вызывается. Каждый переход состояния (включая
восстановление в ``HEALTHY`` и переход по просроченному heartbeat) порождает
событие ``capability.status_changed`` v1 — тихих переходов не существует.
Паттерн доставки как у ``RunEngine``: буфер + :meth:`drain_events`,
вызывающий обязан опубликовать накопленные события.
"""

from typing import TYPE_CHECKING, Protocol

from brain_fabric.application.propagation import new_event
from brain_fabric.domain.health import (
    BrainCapability,
    BrainHealth,
    CapabilityStatus,
    ResolvedCapability,
)
from brain_fabric.domain.provenance import BrainProvenance

if TYPE_CHECKING:
    from datetime import datetime, timedelta

    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.event import BrainEvent


class Clock(Protocol):
    """Порт часов: единственный источник «текущего момента» для переходов.

    Реестр не зовёт ``datetime.now()`` сам — он спрашивает ``Clock``. В
    продакшене — обёртка над системными часами; в тестах — управляемый фейк,
    двигающий время явно.
    """

    def now(self) -> datetime:
        """Возвращает текущий момент (aware UTC)."""
        ...


def capability_status_event(
    context: BrainContext,
    status: CapabilityStatus,
    *,
    previous: BrainHealth,
    now: datetime,
) -> BrainEvent:
    """Строит событие ``capability.status_changed`` v1 для перехода состояния.

    Несёт полный ``BrainContext`` и ``BrainProvenance``; вызывающий обязан
    опубликовать событие — тихой смены состояния не существует.
    """
    return new_event(
        context=context,
        type="capability.status_changed",
        version=1,
        subject_type="brain_capability",
        subject_id=status.name,
        payload={
            "capability": status.name,
            "previous": previous,
            "health": status.health,
            "last_heartbeat": status.last_heartbeat.isoformat(),
        },
        provenance=BrainProvenance(
            source=f"capability:{status.name}",
            producer="brain_fabric.health_registry",
            inputs=(status.name,),
            created_at=now,
        ),
        occurred_at=now,
        observed_at=now,
    )


class CapabilityHealthRegistry:
    """Реестр состояний capability: регистрация, heartbeat, переходы, резолвер.

    Состояние поддерживается heartbeat'ом. Порог просрочки (``heartbeat_ttl``)
    и часы (``Clock``) — явные зависимости. Любой публичный вызов, читающий
    состояние (:meth:`status`, :meth:`snapshot`, :meth:`resolve`), сначала
    прогоняет ленивую проверку просрочки: capability, чей heartbeat старше
    порога, переводится в ``UNAVAILABLE`` с публикацией события. Каждый
    переход состояния буферизуется как ``capability.status_changed`` — забрать
    через :meth:`drain_events`.
    """

    def __init__(
        self,
        context: BrainContext,
        *,
        clock: Clock,
        heartbeat_ttl: timedelta,
    ) -> None:
        """Принимает контекст событий, часы и порог просрочки heartbeat.

        Контекст несёт арендатора и причинную цепочку — все события переходов
        публикуются в нём.
        """
        self._context = context
        self._clock = clock
        self._ttl = heartbeat_ttl
        self._capabilities: dict[str, BrainCapability] = {}
        self._statuses: dict[str, CapabilityStatus] = {}
        self._events: list[BrainEvent] = []

    def register(self, capability: BrainCapability) -> None:
        """Регистрирует capability при старте runtime — стартовое ``HEALTHY``.

        Регистрация подтверждает жизнь: ставит heartbeat на текущий момент и
        публикует переход в ``HEALTHY`` (previous — ``UNAVAILABLE``: до
        регистрации capability для системы не существовало).

        Raises:
            ValueError: capability с этим именем уже зарегистрирована —
                повторная регистрация под тем же именем есть ошибка
                программирования (heartbeat — для подтверждения жизни).
        """
        if capability.name in self._capabilities:
            msg = f"capability {capability.name!r} уже зарегистрирована"
            raise ValueError(msg)
        self._capabilities[capability.name] = capability
        self._set_status(capability.name, "HEALTHY", previous="UNAVAILABLE")

    def heartbeat(self, name: str, *, health: BrainHealth = "HEALTHY") -> None:
        """Подтверждает жизнь capability: обновляет heartbeat, фиксирует переход.

        Возобновление heartbeat после просрочки восстанавливает capability —
        переход публикуется. Смена ``health`` (например, ``DEGRADED``) тоже
        есть переход и тоже публикуется; повтор того же состояния лишь двигает
        heartbeat и события не порождает.

        Raises:
            ValueError: capability не зарегистрирована.
        """
        self._require(name)
        previous = self._statuses[name].health
        self._set_status(name, health, previous=previous)

    def status(self, name: str) -> BrainHealth:
        """Возвращает актуальное здоровье capability (с учётом просрочки).

        Просроченный heartbeat переводится в ``UNAVAILABLE`` здесь же — чтение
        не отдаёт устаревший ``HEALTHY`` по мёртвому runtime.

        Raises:
            ValueError: capability не зарегистрирована.
        """
        self._require(name)
        self._expire_stale()
        return self._statuses[name].health

    def snapshot(self, name: str) -> CapabilityStatus:
        """Возвращает полный снимок состояния capability (с учётом просрочки).

        Raises:
            ValueError: capability не зарегистрирована.
        """
        self._require(name)
        self._expire_stale()
        return self._statuses[name]

    def resolve(self, name: str) -> ResolvedCapability:
        """Разрешает capability в исполнителя: живую основную или fallback.

        Если основная capability доступна (``HEALTHY``/``DEGRADED``) —
        возвращается она сама без пометки деградации. Если она
        ``UNAVAILABLE`` — возвращается первая живая альтернатива из её
        fallback-цепочки с пометкой деградации (имя недоступной основной).
        Недоступность capability БЕЗ обращения к ней (её никто не резолвит) ни
        на что не влияет: изоляция достигается тем, что резолвер вызывается
        только для затребованной capability.

        Raises:
            ValueError: основная capability не зарегистрирована.
            RuntimeError: основная ``UNAVAILABLE`` и ни одной живой
                альтернативы в fallback-цепочке нет — деградировать некуда.
        """
        self._require(name)
        self._expire_stale()
        if self._statuses[name].health != "UNAVAILABLE":
            return ResolvedCapability(name=name)
        for alternative in self._capabilities[name].fallback_chain:
            if alternative not in self._statuses:
                continue
            if self._statuses[alternative].health != "UNAVAILABLE":
                return ResolvedCapability(name=alternative, degraded_from=name)
        msg = (
            f"capability {name!r} недоступна, живых альтернатив в fallback-цепочке нет"
        )
        raise RuntimeError(msg)

    def drain_events(self) -> tuple[BrainEvent, ...]:
        """Отдаёт накопленные ``capability.status_changed`` и очищает буфер.

        Вызывающий обязан опубликовать полученные события.
        """
        drained = tuple(self._events)
        self._events.clear()
        return drained

    def _require(self, name: str) -> None:
        """Проверяет, что capability зарегистрирована.

        Raises:
            ValueError: capability не зарегистрирована.
        """
        if name not in self._capabilities:
            msg = f"capability {name!r} не зарегистрирована"
            raise ValueError(msg)

    def _expire_stale(self) -> None:
        """Переводит capability с просроченным heartbeat в ``UNAVAILABLE``.

        Момент сравнения берётся из ``Clock``; уже недоступные пропускаются
        (повторного события не порождают — тихого нет, но и дублей нет).
        """
        now = self._clock.now()
        for name, status in list(self._statuses.items()):
            if status.health == "UNAVAILABLE":
                continue
            if now - status.last_heartbeat > self._ttl:
                self._set_status(
                    name,
                    "UNAVAILABLE",
                    previous=status.health,
                    at=status.last_heartbeat,
                )

    def _set_status(
        self,
        name: str,
        health: BrainHealth,
        *,
        previous: BrainHealth,
        at: datetime | None = None,
    ) -> None:
        """Фиксирует состояние capability и буферизует событие перехода.

        ``at`` — момент heartbeat снимка (для перехода по просрочке остаётся
        последний живой heartbeat, для остальных — текущий момент ``Clock``).
        Повтор того же состояния двигает heartbeat, но события не порождает.
        """
        now = self._clock.now()
        status = CapabilityStatus(
            name=name, health=health, last_heartbeat=at if at is not None else now
        )
        self._statuses[name] = status
        if health != previous:
            self._events.append(
                capability_status_event(
                    self._context, status, previous=previous, now=now
                )
            )
