"""Activity connector ports extend, rather than replace, Data discovery."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from datetime import datetime

    from brain_memory.domain.connectors import (
        ConnectorCheckpoint,
        ConnectorError,
        ConnectorLease,
        ConnectorPage,
        GitHubSource,
        SourceCapabilities,
    )


class ActivitySource(Protocol):
    """Read-only bounded provider; current actor mapping belongs to Memory."""

    def capabilities(self) -> SourceCapabilities:
        """Declare implemented source classes and unknown external completeness."""
        ...

    def authenticate(self) -> None:
        """Check current provider access and configured source identity."""
        ...

    def backfill(self, page: int) -> ConnectorPage:
        """Return one normalized page; full passes restart for reconciliation."""
        ...


class ConnectorProgress(Protocol):
    """Persist source identity and cursor under the existing namespace scope."""

    def claim(self, source: GitHubSource, now: datetime) -> ConnectorLease:
        """Claim one page with a bounded expiring lease, or fail explicitly."""
        ...

    def complete(
        self,
        lease: ConnectorLease,
        page: ConnectorPage,
        accepted: int,
        duplicates: int,
        now: datetime,
    ) -> ConnectorCheckpoint:
        """Advance only after durable receipts and a still-current lease."""
        ...

    def fail(
        self, lease: ConnectorLease, error: ConnectorError, now: datetime
    ) -> ConnectorCheckpoint:
        """Preserve cursor and expose bounded retry state without source content."""
        ...
