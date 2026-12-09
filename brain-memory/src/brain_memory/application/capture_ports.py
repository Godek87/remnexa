"""Порты прикладного host-примера, не альтернативные Memory ports."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from brain_memory.domain.activity import ActivityInput
    from brain_memory.domain.capture_host import (
        HostMutation,
        HostSession,
        HostTask,
        TaskChange,
    )


class CaptureHostStore(Protocol):
    """Session, task transaction и persistent host outbox в одной области."""

    def open_session(self, member: str) -> tuple[str, HostSession]:
        """Выдаёт opaque session credential; наружу только через HttpOnly cookie."""
        ...

    def session(self, token: str) -> HostSession | None:
        """Проверяет digest, expiry и отсутствие revoke."""
        ...

    def revoke(self, token: str) -> None:
        """Завершает текущую сессию; очереди другого epoch нельзя перенести."""
        ...

    def session_guard(self, session: HostSession) -> AbstractContextManager[None]:
        """Не допускает переход capture через уже завершённый logout."""
        ...

    def tasks(self) -> tuple[HostTask, ...]:
        """Ограниченный список задач проекта."""
        ...

    def change(
        self, session: HostSession, account: str, identifier: str, command: TaskChange
    ) -> HostMutation:
        """Атомарно сохраняет бизнес-ревизию и original host event."""
        ...

    def pending(self) -> tuple[ActivityInput, ...]:
        """Читает bounded порцию outbox без потери оригинальных ID."""
        ...

    def delivered(self, event_id: str) -> None:
        """Ставит marker только после durable receipt Memory."""
        ...
