"""Source-object operations reuse current Memory erase/audit permissions."""

from typing import TYPE_CHECKING, Protocol

from brain_memory.domain.object_control import ObjectCommand, ObjectTarget

if TYPE_CHECKING:
    from datetime import datetime

    from brain_memory.application.activity import ActivityMemory
    from brain_memory.application.ports import Clock
    from brain_memory.domain.object_control import ObjectReceipt, ObjectState


class ObjectControlStore(Protocol):
    """Separate internal port; existing ActivityLedger contract is unchanged."""

    def status(self, target: ObjectTarget) -> ObjectState | None:
        """Read the exact scoped current version without original contents."""
        ...

    def apply(self, command: ObjectCommand, actor: str, now: datetime) -> ObjectReceipt:
        """Serialize version checks, replay receipt and bounded effects atomically."""
        ...

    def rebuild(self, target: ObjectTarget) -> int:
        """Recover at most 100 visible indexes after an explicit release."""
        ...


class ActivityObjectControl:
    """Namespace-wide privileged control, never authority from provider payloads."""

    def __init__(
        self, memory: ActivityMemory, store: ObjectControlStore, clock: Clock
    ) -> None:
        """Inject existing authorized namespace, infrastructure and trusted clock."""
        self.memory, self.store, self.clock = memory, store, clock

    def status(self, target: ObjectTarget) -> ObjectState | None:
        """Recheck current audit authority on both sides of metadata retrieval."""
        self.memory.authorize("activity_audit")
        target = ObjectTarget.model_validate_json(target.model_dump_json())
        result = self.store.status(target)
        self.memory.authorize("activity_audit")
        return result

    def apply(self, command: ObjectCommand) -> ObjectReceipt:
        """Apply one explicit operation; credential revocation denies even replay."""
        self.memory.authorize("activity_erase")
        command = ObjectCommand.model_validate_json(command.model_dump_json())
        result = self.store.apply(command, self.memory.context.actor, self.clock.now())
        self.memory.authorize("activity_erase")
        return result

    def rebuild(self, target: ObjectTarget) -> int:
        """Explicit index repair; release alone does not redeliver old pointers."""
        self.memory.authorize("activity_audit")
        self.memory.authorize("activity_process")
        target = ObjectTarget.model_validate_json(target.model_dump_json())
        count = self.store.rebuild(target)
        self.memory.authorize("activity_audit")
        self.memory.authorize("activity_process")
        return count
