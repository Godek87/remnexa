"""Explicit desktop capture through existing identity, ACL and receipt rules."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

from brain_memory.domain.activity import ActivityBatch, ActivityInput, ObjectRef
from brain_memory.domain.desktop import DesktopError

if TYPE_CHECKING:
    from brain_memory.application.activity import ActivityMemory
    from brain_memory.application.desktop_ports import DesktopOutbox, ForegroundSource
    from brain_memory.application.ports import Clock
    from brain_memory.domain.desktop import DesktopConfig


class DesktopCapture:
    """Observe an allowlisted app without claiming human attention or success."""

    def __init__(
        self,
        config: DesktopConfig,
        source: ForegroundSource,
        outbox: DesktopOutbox,
        memory: ActivityMemory,
        clock: Clock,
    ) -> None:
        """Bind private configuration to the existing authenticated memory service."""
        self.config, self.source, self.outbox = config, source, outbox
        self.memory, self.clock = memory, clock

    def authorize(self) -> None:
        """Recheck current authority before collecting or delivering observations.

        Raises:
            DesktopError: Capture is disabled or its server policy differs.
            FaultError: Current credentials or namespace permissions are denied.
        """
        if not self.config.enabled:
            raise DesktopError("disabled")
        self.memory.authorize("activity_ingest")
        policy = self.memory.binding.producer
        if (
            policy is None
            or policy.origin != "desktop"
            or policy.identifier != self.config.identifier
            or policy.version != self.config.version
            or policy.event_types != ("desktop.application_observed",)
        ):
            raise DesktopError("invalid_policy")

    def sample(self) -> Literal["queued", "excluded", "no_application"]:
        """Persist one permitted observation after two current authority checks.

        Raises:
            DesktopError: OS/probe/queue is unavailable or capture is not allowed.
            FaultError: Current Memory authority was denied or revoked.
        """
        self.authorize()
        observation = self.source.sample()
        self.authorize()
        if observation.bundle_id is None:
            return "no_application"
        if observation.bundle_id not in self.config.allowed_apps:
            return "excluded"
        bundle = observation.bundle_id
        observed_at = self.clock.now()

        def build(stream: str, sequence: int) -> ActivityInput:
            return ActivityInput(
                event_id=f"desktop:{stream}:{sequence}",
                event_type="desktop.application_observed",
                occurred_at=observed_at,
                account_id=self.config.account_id,
                stream_id=stream,
                sequence=sequence,
                objects=(ObjectRef(kind="application", identifier=bundle),),
            )

        self.outbox.append(build)
        return "queued"

    def flush(self) -> int:
        """Deliver bounded originals and require an exact successful receipt set.

        Raises:
            DesktopError: Receipt mismatch, rejection, or invalid capture policy.
            FaultError: Current Memory authority is denied or unavailable.
        """
        self.authorize()
        events = self.outbox.pending()
        if not events:
            return 0
        receipts = self.memory.ingest(ActivityBatch(events=events))
        if len(receipts) != len(events) or {r.event_id for r in receipts} != {
            e.event_id for e in events
        }:
            raise DesktopError("receipt_mismatch")
        if any(
            r.status not in {"accepted", "duplicate"}
            or r.identifier is None
            or r.ordinal is None
            for r in receipts
        ):
            raise DesktopError("delivery_rejected")
        self.authorize()
        self.outbox.acknowledge(events)
        return len(events)
