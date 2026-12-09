"""Narrow desktop OS and spool boundaries behind canonical ActivityMemory."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable

    from brain_memory.domain.activity import ActivityInput
    from brain_memory.domain.desktop import DesktopQueueState, ForegroundSample


class ForegroundSource(Protocol):
    """Read one OS observation; do not collect application content."""

    def sample(self) -> ForegroundSample:
        """Return an optional bundle ID or fail with a bounded DesktopError."""
        ...


class DesktopOutbox(Protocol):
    """Private identity-bound queue; accepted receipts alone acknowledge events."""

    def append(self, build: Callable[[str, int], ActivityInput]) -> ActivityInput:
        """Allocate and persist a stable stream/sequence atomically."""
        ...

    def pending(self) -> tuple[ActivityInput, ...]:
        """Read at most twenty original events without changing their IDs."""
        ...

    def acknowledge(self, events: tuple[ActivityInput, ...]) -> None:
        """Remove exact unchanged queued originals after verified receipts."""
        ...

    def status(self) -> DesktopQueueState:
        """Describe durable capacity and explicit discard count."""
        ...

    def purge(self) -> int:
        """Explicitly discard pending observations and return their number."""
        ...
