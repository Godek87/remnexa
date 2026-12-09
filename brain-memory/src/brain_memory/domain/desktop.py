"""Explicit desktop observations; no inference about attention or work."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field

from brain_memory.domain.activity import ActivityId
from brain_memory.domain.connectors import ConnectorId
from brain_memory.domain.models import MemoryModel

type BundleId = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,254}$")]
type DesktopFailure = Literal[
    "disabled",
    "unavailable",
    "invalid_probe",
    "binding_changed",
    "queue_full",
    "receipt_mismatch",
    "delivery_rejected",
    "invalid_policy",
]


class DesktopError(Exception):
    """Expose a closed code without OS output, credentials or filesystem paths."""

    def __init__(self, code: DesktopFailure) -> None:
        """Retain only the safe failure code."""
        super().__init__(code)
        self.code = code


class DesktopConfig(MemoryModel):
    """Operator-owned opt-in and allowlist, not instructions from an application."""

    identifier: ConnectorId
    enabled: bool = False
    version: Literal["macos-foreground-v1"] = "macos-foreground-v1"
    allowed_apps: tuple[BundleId, ...] = Field(min_length=1, max_length=32)
    account_id: ActivityId | None = None


class ForegroundSample(MemoryModel):
    """The current application identifier; None is not fabricated activity."""

    bundle_id: BundleId | None = None


class DesktopQueueState(MemoryModel):
    """Counts of observations, never a measure of completed human work."""

    pending: int = Field(ge=0)
    payload_bytes: int = Field(ge=0)
    next_sequence: int = Field(ge=1)
    discarded: int = Field(ge=0)
