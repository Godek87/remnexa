"""Порт durable событий и мост существующего drain_events (CH-047)."""

from collections import deque
from math import isfinite
from typing import TYPE_CHECKING, Protocol

from pydantic import BaseModel, ConfigDict, Field

from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope


class EventDelivery(BaseModel):
    """Выдача события: token ограждает подтверждение после повторной выдачи."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    topic: str = Field(min_length=1, max_length=200)
    subscriber: str = Field(min_length=1, max_length=200)
    sequence: int = Field(ge=1)
    token: str = Field(min_length=1)
    event: BrainEvent


class EventTransport(Protocol):
    """Синхронный транспорт; надёжность начинается с commit publish.

    Порядок tenant/topic определяется commit публикаций. Подписчик получает
    не более одной головы до ack/истечения lease; повторы допустимы.
    Реализация не обещает exactly-once для внешнего эффекта потребителя.
    """

    def publish(self, scope: TenantScope | None, topic: str, event: BrainEvent) -> int:
        """Сохраняет событие; повтор идентичного tenant/event id возвращает sequence."""
        ...

    def receive(
        self,
        scope: TenantScope | None,
        topic: str,
        subscriber: str,
        *,
        timeout_seconds: float = 0.0,
    ) -> EventDelivery | None:
        """Выдаёт голову с lease/token; None означает отсутствие доступной головы."""
        ...

    def acknowledge(self, scope: TenantScope | None, delivery: EventDelivery) -> None:
        """Подтверждает выдачу; истёкший либо заменённый token отвергается."""
        ...


class EventSource(Protocol):
    """Источник существующего контракта drain_events без изменения runtime."""

    def drain_events(self) -> tuple[BrainEvent, ...]:
        """Возвращает и удаляет накопленные события из буфера runtime."""
        ...


class BufferedEventPublisher:
    """Однопоточный мост: удерживает один batch при ошибке publish.

    Повторный flush сначала завершает оставшийся batch, затем возвращается.
    Память pending не переживает SIGKILL; для этого нужен commit транспорта.
    Размер batch задаётся источником; транспорт не дренирует новые batch,
    пока предыдущий не опубликован полностью.
    """

    def __init__(self, transport: EventTransport, source: EventSource) -> None:
        """Принимает транспорт и источник явными зависимостями."""
        self._transport = transport
        self._source = source
        self._pending: deque[BrainEvent] = deque()
        self._target: tuple[TenantScope | None, str] | None = None

    @property
    def pending_count(self) -> int:
        """Возвращает число событий, ещё не подтверждённых транспортом."""
        return len(self._pending)

    def flush(self, scope: TenantScope | None, topic: str) -> tuple[int, ...]:
        """Публикует один batch, сохраняя текущий элемент при любом отказе.

        Raises:
            FaultError: отказ publish; transport.invalid при смене адресата
                незавершённого batch. Источник не должен бросать после drain.
        """
        target = (scope, topic)
        if self._pending and target != self._target:
            raise_fault("transport.invalid", "нельзя менять адресата pending batch")
        if not self._pending:
            self._target = target
            self._pending.extend(self._source.drain_events())
        positions: list[int] = []
        while self._pending:
            positions.append(self._transport.publish(scope, topic, self._pending[0]))
            self._pending.popleft()
        self._target = None
        return tuple(positions)


def validate_transport_name(value: str) -> None:
    """Проверяет ограниченное непустое имя topic/subscriber без NUL."""
    if not value or len(value) > 200 or "\x00" in value:
        raise_fault("transport.invalid", "имя должно содержать 1..200 символов без NUL")


def validate_duration(value: float, *, positive: bool = False) -> None:
    """Проверяет конечную длительность в секундах (максимум 300)."""
    if not isfinite(value) or value < 0 or value > 300 or (positive and value == 0):
        raise_fault("transport.invalid", "длительность вне допустимых 0..300 секунд")
