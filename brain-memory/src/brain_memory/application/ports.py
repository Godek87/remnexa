"""Порты памяти; vendor SDK и драйверы остаются за границей."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from datetime import datetime

    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.models import (
        EvidenceRef,
        Freshness,
        MemoryNamespace,
        MemoryState,
    )


class MemoryStore(Protocol):
    """Хранилище атомарных версионированных namespace."""

    def load(self, namespace: MemoryNamespace) -> MemoryState:
        """Возвращает снимок, пустой при отсутствии, без расширения scope."""
        ...

    def commit(self, state: MemoryState, expected_generation: int) -> None:
        """Сохраняет снимок CAS; конфликт оставляет прежнее состояние."""
        ...


class EvidenceVerifier(Protocol):
    """Текущие права и revision проверяет владелец исходных данных."""

    def verify(self, context: BrainContext, source: EvidenceRef) -> Freshness:
        """Не возвращает current при отсутствии проверки или превышении бюджета."""
        ...


class Clock(Protocol):
    """Явные часы; время знания назначает сервис, не импортируемый документ."""

    def now(self) -> datetime:
        """Возвращает aware UTC timestamp."""
        ...
