"""Порты журнала действий: отдельный поток вне ограниченного снимка памяти."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.event import BrainEvent

    from brain_memory.domain.activity import (
        ActivityCoverage,
        ActivityEntry,
        ActivityInput,
        ActivityPage,
        ActivityQuery,
        ActivityReceipt,
        ActivityVisibility,
        IdentityLink,
        ProducerPolicy,
    )


class ActivityLedger(Protocol):
    """Атомарный журнал доверенной области с адресным и постраничным чтением."""

    def append(
        self, context: BrainContext, policy: ProducerPolicy, payload: ActivityInput
    ) -> ActivityReceipt:
        """Фиксирует оригинал, dedup receipt и outbox в одной транзакции."""
        ...

    def link(self, mapping: IdentityLink) -> IdentityLink:
        """Сохраняет неизменяемую версию операторского соответствия."""
        ...

    def read(
        self, identifier: str, visibility: ActivityVisibility
    ) -> ActivityEntry | None:
        """Применяет person/object scope до выдачи оригинала."""
        ...

    def page(
        self, actor: str, query: ActivityQuery, visibility: ActivityVisibility
    ) -> ActivityPage:
        """Возвращает ограниченную стабильную страницу под текущим ACL."""
        ...

    def coverage(self, producer: str, stream: str) -> ActivityCoverage:
        """Измеряет принятые позиции и пробелы, не заявляя внешней полноты."""
        ...

    def erase(self, identifier: str) -> bool:
        """Удаляет online оригинал и проекции, сохраняя replay tombstone."""
        ...


class ActivityQueue(Protocol):
    """Durable intents и идемпотентные производные данные."""

    def pending(self) -> tuple[BrainEvent, ...]:
        """Читает максимум сто неопубликованных указателей."""
        ...

    def published(self, identifier: str) -> None:
        """Помечает intent после подтверждённой публикации."""
        ...

    def project(self, identifier: str, sha256: str) -> bool:
        """Фиксирует производный индекс; false означает удалённый оригинал."""
        ...
