"""Durable work ledger contracts: leases, bounded retries, dead letters.

One row per (kind, subject). A newer ``version`` of the same subject replaces
queued, failed or dead work; a stale lease can never complete newer work.
Errors are short codes only: no document text ever enters the ledger.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import Field

from brain_memory.domain.models import MemoryModel

type WorkStatus = Literal["queued", "leased", "done", "dead"]
type WorkCode = str

CLAIM_WORK = "claims.extract"
CLAIM_EMBED = "claims.embed"
CONSOLIDATE_WORK = "memory.consolidate"
CONSOLIDATE_SUBJECT = "namespace"
KIND_PATTERN = r"^[a-z][a-z0-9_.-]{0,63}$"
CODE_PATTERN = r"^[a-z][a-z0-9_.-]{0,63}$"


class WorkPolicy(MemoryModel):
    """Retry policy; starting points to measure, not tuned constants."""

    max_attempts: int = Field(default=5, ge=1, le=50)
    base_backoff_seconds: int = Field(default=30, ge=0)
    max_backoff_seconds: int = Field(default=3600, ge=0)
    lease_seconds: int = Field(default=900, ge=1, le=86400)

    def backoff(self, attempts: int) -> timedelta:
        """Exponential delay after the given number of failed attempts."""
        exponent = max(attempts - 1, 0)
        seconds = min(self.base_backoff_seconds * 2**exponent, self.max_backoff_seconds)
        return timedelta(seconds=seconds)


class WorkItem(MemoryModel):
    """Current state of one unit of work."""

    kind: str = Field(pattern=KIND_PATTERN)
    subject: str = Field(min_length=1, max_length=256)
    version: str = Field(min_length=1, max_length=256)
    status: WorkStatus
    attempts: int = Field(ge=0)
    last_error: str | None = None


class WorkLease(MemoryModel):
    """Exclusive right to finish one exact version until the lease expires."""

    item: WorkItem
    token: str = Field(pattern=r"^[0-9a-f]{32}$")


class WorkError(Exception):
    """Handler failure carrying a short, content-free code."""

    def __init__(self, code: WorkCode, *, retryable: bool = True) -> None:
        """Keep only a code; never the document or model text."""
        super().__init__(code)
        self.code = code
        self.retryable = retryable


class LeaseLostError(WorkError):
    """The lease expired or newer work superseded it; the effect rolled back."""

    def __init__(self) -> None:
        """Never retried: the current owner or version will do the work."""
        super().__init__("lease_lost", retryable=False)
