"""Read-only connector page delivery through existing authority and receipts."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import FaultError

from brain_memory.domain.activity import ActivityBatch
from brain_memory.domain.connectors import ConnectorError

if TYPE_CHECKING:
    from brain_memory.application.activity import ActivityMemory
    from brain_memory.application.connector_ports import (
        ActivitySource,
        ConnectorProgress,
    )
    from brain_memory.application.ports import Clock
    from brain_memory.domain.connectors import ConnectorCheckpoint, GitHubSource


class ConnectorRunner:
    """At-least-once pages; receipts, not successful HTTP, advance progress."""

    def __init__(
        self,
        source: ActivitySource,
        progress: ConnectorProgress,
        memory: ActivityMemory,
        config: GitHubSource,
        clock: Clock,
    ) -> None:
        """Compose typed ports inside an already trusted namespace boundary."""
        self.source, self.progress, self.memory = source, progress, memory
        self.config, self.clock = config, clock

    def authorize(self) -> None:
        """A backend ingest binding must match the immutable connector identity."""
        self.memory.authorize("activity_ingest")
        policy = self.memory.binding.producer
        if (
            policy is None
            or policy.identifier != self.config.identifier
            or policy.version != self.config.normalization
            or policy.origin != "backend"
            or policy.first_sequence != 1
        ):
            raise ConnectorError("denied")

    def poll(self) -> ConnectorCheckpoint:
        """One bounded page; source failures persist without skipping work."""
        self.authorize()
        lease = self.progress.claim(self.config, self.clock.now())
        try:
            self.source.authenticate()
            self.authorize()
            page = self.source.backfill(lease.page)
            self.authorize()
            receipts = (
                self.memory.ingest(ActivityBatch(events=page.events))
                if page.events
                else ()
            )
            if any(r.status == "retryable" for r in receipts):
                raise ConnectorError("unavailable")
            if any(r.status == "rejected" for r in receipts):
                raise ConnectorError("conflict")
            self.authorize()
            return self.progress.complete(
                lease,
                page,
                sum(r.status == "accepted" for r in receipts),
                sum(r.status == "duplicate" for r in receipts),
                self.clock.now(),
            )
        except FaultError:
            # Revoked Memory authority cannot authorize a new checkpoint write.
            raise
        except ConnectorError as error:
            self.authorize()
            return self.progress.fail(lease, error, self.clock.now())
