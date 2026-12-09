"""Original-content storage boundary, independent of HTTP and providers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.event import BrainEvent

    from brain_memory.domain.content import (
        AssetInput,
        AssetStatus,
        ContentQuote,
        MessageInput,
        MessageOriginal,
        TextPart,
    )
    from brain_memory.domain.models import EvidenceRef, Freshness


class ContentStore(Protocol):
    """Scope and object visibility are fixed by the trusted composition root."""

    def begin(self, identifier: str, manifest: AssetInput) -> AssetStatus:
        """Reserve bytes and durably create or recover one upload."""
        ...

    def put_chunk(self, identifier: str, index: int, data: bytes) -> None:
        """Accept an exact bounded part idempotently."""
        ...

    def finalize(self, context: BrainContext, identifier: str) -> AssetStatus:
        """Verify the entire original and atomically publish its ready manifest."""
        ...

    def status(self, identifier: str) -> AssetStatus:
        """Read authorized metadata and received indices."""
        ...

    def chunk(self, identifier: str, index: int) -> bytes:
        """Read a bounded part of a ready original."""
        ...

    def parts(self, identifier: str, after: int) -> tuple[TextPart, ...]:
        """Page at most twenty stable text windows."""
        ...

    def message(
        self, context: BrainContext, identifier: str, payload: MessageInput
    ) -> MessageOriginal:
        """Retain an immutable revision or return an exact retry."""
        ...

    def read_message(self, identifier: str, revision: int) -> MessageOriginal:
        """Read one authorized historical revision."""
        ...

    def erase(self, kind: str, identifier: str) -> None:
        """Erase originals and descendants, retaining resurrection tombstones."""
        ...

    def verify(self, source: EvidenceRef) -> Freshness:
        """Check exact ready evidence without interpreting its contents."""
        ...

    def quote(self, request: ContentQuote) -> bool:
        """Check one exact original interval, never an approximate match."""
        ...

    def pending(self) -> tuple[BrainEvent, ...]:
        """Read a bounded page of durable original-completion pointers."""
        ...

    def published(self, event_id: str) -> None:
        """Mark publication after the existing transport accepted the pointer."""
        ...
