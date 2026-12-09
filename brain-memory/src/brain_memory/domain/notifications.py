"""Minimal source hints, distinct from activity originals and deletion authority."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import AwareDatetime, Field

from brain_memory.domain.connectors import ConnectorId
from brain_memory.domain.models import MemoryModel

type IssueAction = Literal[
    "opened",
    "edited",
    "deleted",
    "closed",
    "reopened",
    "assigned",
    "unassigned",
    "labeled",
    "unlabeled",
    "locked",
    "unlocked",
    "transferred",
    "pinned",
    "unpinned",
    "milestoned",
    "demilestoned",
]
type BodyHash = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class WebhookConfig(MemoryModel):
    """Separate operator configuration preserves existing source fingerprints."""

    secret_ref: ConnectorId


class DeliveryHeaders(MemoryModel):
    """Unsigned routing metadata, never proof of freshness or user identity."""

    event: Literal["issues"]
    delivery: str = Field(
        pattern=r"^[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$"
    )
    signature: str = Field(pattern=r"^sha256=[0-9a-f]{64}$")


class ReconciliationHint(MemoryModel):
    """A signed provider claim; received_at is not the business event time."""

    body_hash: BodyHash
    repository_id: int = Field(ge=1, le=9223372036854775807, strict=True)
    issue_id: int = Field(ge=1, le=9223372036854775807, strict=True)
    issue_number: int = Field(ge=1, le=2147483647, strict=True)
    action: IssueAction
    received_at: AwareDatetime


class HintReceipt(MemoryModel):
    """Receipt says persisted, not reconciled, erased or processed by a model."""

    hint: ReconciliationHint
    duplicate: bool
    status: Literal["pending_reconciliation", "deletion_review_required"]


class InboxStatus(MemoryModel):
    """Exact counts of retained hints, never estimates of external coverage."""

    pending_reconciliation: int = Field(ge=0)
    deletion_review_required: int = Field(ge=0)
    delivery_headers: int = Field(ge=0)
