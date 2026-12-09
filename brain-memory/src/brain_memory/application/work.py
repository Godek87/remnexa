"""One-step worker over the durable work ledger, plus the claim-extraction handler."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from brain_memory.application.claim_extraction import extract_document
from brain_memory.domain.work import LeaseLostError, WorkError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from brain_memory.application.claim_extraction import (
        ClaimExtractor,
        ClaimRepository,
    )
    from brain_memory.domain.work import WorkItem, WorkLease


class WorkQueue(Protocol):
    """Lease-based queue port."""

    def claim(self, kinds: tuple[str, ...]) -> WorkLease | None:
        """Lease the oldest due item of these kinds."""

    def complete(self, lease: WorkLease) -> bool:
        """Mark done unless superseded."""

    def fail(self, lease: WorkLease, code: str, *, retryable: bool = True) -> WorkItem:
        """Back off, retry or dead-letter."""


class WorkHandler(Protocol):
    """Does one item; raises ``WorkError`` with a content-free code on failure."""

    def __call__(self, lease: WorkLease) -> None:
        """Perform the work for this exact version."""


class DocumentText(Protocol):
    """Reads the exact original version the work was queued for."""

    def text(self, subject: str, version: str) -> str:
        """Markdown/plain text, or ``WorkError`` if that version is gone."""


def run_once(queue: WorkQueue, handlers: Mapping[str, WorkHandler]) -> WorkItem | None:
    """Lease and run one item; returns its item or None when nothing is due."""
    lease = queue.claim(tuple(handlers))
    if lease is None:
        return None
    try:
        handlers[lease.item.kind](lease)
    except LeaseLostError:
        return lease.item  # the new owner or newer version will finish it
    except WorkError as error:
        return queue.fail(lease, error.code, retryable=error.retryable)
    except Exception:
        return queue.fail(lease, "unexpected")
    queue.complete(lease)
    return lease.item


class ClaimExtractionWork:
    """Extracts claims for one document version and completes atomically."""

    def __init__(
        self,
        extractor: ClaimExtractor,
        repository: ClaimRepository,
        source: DocumentText,
    ) -> None:
        """Bind the extractor, the namespace's claim store and the text source."""
        self.extractor, self.repository, self.source = extractor, repository, source

    def __call__(self, lease: WorkLease) -> None:
        """Pay only for chunks not yet extracted; save fenced by the lease."""
        markdown = self.source.text(lease.item.subject, lease.item.version)
        extract_document(
            self.extractor,
            self.repository,
            lease.item.subject,
            markdown,
            lease=lease,
        )


class VectorIndex(Protocol):
    """Embeds one document version's claims, completing the lease atomically."""

    def index(self, lease: WorkLease) -> int:
        """Number of claims embedded."""


class ClaimEmbeddingWork:
    """Embeds the claims of exactly the leased document version."""

    def __init__(self, index: VectorIndex) -> None:
        """Bind the namespace's vector index."""
        self.index = index

    def __call__(self, lease: WorkLease) -> None:
        """Raises ``WorkError`` if the version's claims are gone."""
        self.index.index(lease)
