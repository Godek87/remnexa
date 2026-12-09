"""Bounded source configuration and progress; never client authority claims."""

from __future__ import annotations

import hashlib
from typing import Annotated, Literal

from pydantic import AwareDatetime, Field

from brain_memory.domain.activity import ActivityInput
from brain_memory.domain.models import MemoryModel

type ConnectorId = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
type ConnectorFailure = Literal[
    "unavailable", "denied", "invalid_source", "rate_limited", "conflict", "busy"
]


class ConnectorError(Exception):
    """Expose a bounded code, never a provider body, URL or credential."""

    def __init__(self, code: ConnectorFailure, retry_seconds: int = 60) -> None:
        """Clamp backoff without trusting an external retry header."""
        super().__init__(code)
        self.code = code
        self.retry_seconds = max(1, min(86400, retry_seconds))


class GitHubSource(MemoryModel):
    """Operator-owned repository identity and secret reference, not a URL."""

    identifier: ConnectorId
    provider: Literal["github-issue-events"] = "github-issue-events"
    normalization: Literal["github-issue-events-v1"] = "github-issue-events-v1"
    repository: str = Field(
        pattern=r"^[A-Za-z0-9_-]{1,39}/[A-Za-z0-9_][A-Za-z0-9_.-]{0,99}$"
    )
    repository_id: int = Field(ge=1, le=9223372036854775807, strict=True)
    credential_ref: ConnectorId | None = None
    api_version: Literal["2026-03-10"] = "2026-03-10"

    @property
    def fingerprint(self) -> str:
        """Changing source/policy requires a new explicit connector identity."""
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


class SourceCapabilities(MemoryModel):
    """Measured source classes; unsupported methods are not mock support."""

    provider: str
    normalization: str
    backfill: bool
    reconciliation: bool
    webhooks: bool = False
    provider_deletions: bool = False
    external_coverage: Literal["unknown"] = "unknown"


class ConnectorPage(MemoryModel):
    """A validated page is bounded before any original is accepted."""

    events: tuple[ActivityInput, ...] = Field(max_length=20)
    next_page: int | None = Field(default=None, ge=1, le=1000)
    scan_limited: bool = False


class ConnectorCheckpoint(MemoryModel):
    """Cursor/lease; counts cover receipts in committed pages, not human work."""

    page: int = Field(default=1, ge=1, le=1000)
    passes: int = Field(default=0, ge=0)
    accepted: int = Field(default=0, ge=0)
    duplicates: int = Field(default=0, ge=0)
    lease: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    lease_until: AwareDatetime | None = None
    retry_at: AwareDatetime | None = None
    heartbeat: AwareDatetime | None = None
    error: ConnectorFailure | None = None
    scan_limited: bool = False
    external_coverage: Literal["unknown"] = "unknown"


class ConnectorLease(MemoryModel):
    """Fenced invocation over one explicit immutable source configuration."""

    identifier: ConnectorId
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    token: str = Field(pattern=r"^[0-9a-f]{32}$")
    page: int = Field(ge=1, le=1000)
