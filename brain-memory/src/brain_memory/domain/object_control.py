"""Versioned Activity-only source-object restrictions and immutable receipts."""

from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from brain_memory.domain.activity import ActivityId, ObjectRef, StreamId
from brain_memory.domain.models import MemoryModel
from brain_memory.domain.notifications import BodyHash

type ObjectMode = Literal["quarantined", "released", "erasing", "erased"]
type ObjectAction = Literal["quarantine", "release", "erase", "purge"]
type ControlReason = Literal["operator_review", "upstream_deleted", "access_revoked"]


class ObjectTarget(MemoryModel):
    """Namespace comes from the server; the restriction covers every revision."""

    producer: StreamId
    object: ObjectRef

    @model_validator(mode="after")
    def all_revisions(self) -> Self:
        """Reject revision-scoped deletion rather than imply partial protection."""
        if self.object.revision is not None:
            raise ValueError("object control covers all revisions")
        return self


class ObjectCommand(MemoryModel):
    """Explicit operator action; a hint hash is a citation, never authority."""

    target: ObjectTarget
    operation_id: ActivityId
    expected_version: int = Field(ge=0, le=9223372036854775806, strict=True)
    action: ObjectAction
    reason: ControlReason = "operator_review"
    hint_hash: BodyHash | None = None


class ObjectState(MemoryModel):
    """Current immutable version, without original business contents."""

    target: ObjectTarget
    version: int = Field(ge=1, le=9223372036854775807, strict=True)
    state: ObjectMode
    actor: ActivityId
    changed_at: AwareDatetime
    reason: ControlReason
    hint_hash: BodyHash | None = None


class ObjectReceipt(MemoryModel):
    """Applied historical version; status() separately returns the current state."""

    state: ObjectState
    removed: int = Field(ge=0, le=100, strict=True)
    remaining: bool
    duplicate: bool = False
