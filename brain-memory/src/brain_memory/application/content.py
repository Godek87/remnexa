"""Explicit content permissions over existing Fabric identity and event ports."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from collections.abc import Callable

    from brain_fabric.application.event_transport import EventTransport
    from brain_fabric.application.identity import PermissionChecker
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.content_ports import ContentStore
    from brain_memory.domain.content import (
        AssetInput,
        AssetStatus,
        ChunkInput,
        ContentAction,
        ContentQuote,
        MessageInput,
        MessageOriginal,
        TextPart,
    )
    from brain_memory.domain.models import EvidenceRef, Freshness, MemoryNamespace


class ContentMemory:
    """Request-scoped authorized operations; legacy grants confer no authority."""

    def __init__(
        self,
        store: ContentStore,
        namespace: MemoryNamespace,
        context: BrainContext,
        permissions: PermissionChecker,
        recheck: Callable[[], None],
    ) -> None:
        """Receive typed ports and a server-derived context."""
        self.store, self.namespace, self.context = store, namespace, context
        self.permissions, self.recheck = permissions, recheck

    def authorize(self, action: ContentAction) -> None:
        """Revalidate credentials and exact principal, permission and scope."""
        self.recheck()
        name = f"memory.{action}:{self.namespace.key}"
        decision = self.permissions.check(self.context, name)
        if (
            TenantScope.from_context(self.context) != self.namespace.scope
            or decision.kind != "allow"
            or decision.principal_id != self.context.actor
            or decision.permission != name
        ):
            raise_fault("memory.denied", "content operation denied")

    def begin(self, identifier: str, manifest: AssetInput) -> AssetStatus:
        """Create a durable original receipt, without claiming processing complete."""
        self.authorize("content_ingest")
        return self.store.begin(identifier, manifest)

    def upload(self, identifier: str, index: int, chunk: ChunkInput) -> None:
        """Validate decoded bytes before storing the upload part."""
        self.authorize("content_ingest")
        try:
            data = chunk.decode()
        except ValueError:
            raise_fault("memory.invalid", "invalid chunk encoding or checksum")
        self.store.put_chunk(identifier, index, data)

    def finalize(self, identifier: str) -> AssetStatus:
        """Commit readiness only after whole-original verification."""
        self.authorize("content_ingest")
        return self.store.finalize(self.context, identifier)

    def status(self, identifier: str) -> AssetStatus:
        """Read metadata under current content permissions."""
        self.authorize("content_read")
        result = self.store.status(identifier)
        self.authorize("content_read")
        return result

    def chunk(self, identifier: str, index: int) -> bytes:
        """Return at most one checked original chunk."""
        self.authorize("content_read")
        result = self.store.chunk(identifier, index)
        self.authorize("content_read")
        return result

    def parts(self, identifier: str, after: int) -> tuple[TextPart, ...]:
        """Return one manifest page with explicit original offsets."""
        self.authorize("content_read")
        result = self.store.parts(identifier, after)
        self.authorize("content_read")
        return result

    def message(self, identifier: str, payload: MessageInput) -> MessageOriginal:
        """Persist the allowed source-reported message, without granting identity."""
        self.authorize("content_ingest")
        return self.store.message(self.context, identifier, payload)

    def read_message(self, identifier: str, revision: int) -> MessageOriginal:
        """Read an explicit revision instead of silently substituting the latest."""
        self.authorize("content_read")
        result = self.store.read_message(identifier, revision)
        self.authorize("content_read")
        return result

    def erase(self, kind: str, identifier: str) -> None:
        """Apply explicit online erasure; offline backup reconciliation is separate."""
        self.authorize("content_erase")
        self.store.erase(kind, identifier)

    def verify(self, source: EvidenceRef) -> Freshness:
        """Verify the original before it can be used as evidence."""
        self.authorize("content_read")
        result = self.store.verify(source)
        self.authorize("content_read")
        return result

    def quote(self, request: ContentQuote) -> bool:
        """Resolve exact Unicode intervals without an LLM judgment."""
        self.authorize("content_read")
        result = self.store.quote(request)
        self.authorize("content_read")
        return result

    def publish(self, events: EventTransport) -> int:
        """Publish durable pointers through Fabric; never claim semantic extraction."""
        self.authorize("content_process")
        count = 0
        for event in self.store.pending():
            self.authorize("content_process")
            events.publish(
                self.namespace.scope, "memory-content-" + self.namespace.key, event
            )
            self.store.published(event.id)
            count += 1
        return count
