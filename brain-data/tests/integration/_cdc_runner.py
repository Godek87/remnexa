"""CDC worker с явными handshake в двух crash-окнах."""

import os
import signal
import sys
from typing import TYPE_CHECKING

from _cdc_support import assemble

if TYPE_CHECKING:
    from brain_fabric.application.event_transport import EventDelivery
    from brain_fabric.domain.event import BrainEvent
    from brain_fabric.domain.scope import TenantScope
    from brain_fabric.infrastructure.postgres_event_transport import (
        PostgresEventTransport,
    )


class PausedPublisher:
    def __init__(self, inner: PostgresEventTransport) -> None:
        self.inner = inner

    def publish(self, scope: TenantScope | None, topic: str, event: BrainEvent) -> int:
        position = self.inner.publish(scope, topic, event)
        print("published_committed", flush=True)
        signal.pause()
        return position

    def receive(
        self,
        scope: TenantScope | None,
        topic: str,
        subscriber: str,
        *,
        timeout_seconds: float = 0,
    ) -> EventDelivery | None:
        return self.inner.receive(
            scope, topic, subscriber, timeout_seconds=timeout_seconds
        )

    def acknowledge(self, scope: TenantScope | None, delivery: EventDelivery) -> None:
        self.inner.acknowledge(scope, delivery)


def main() -> None:
    base = os.environ["CH048_SCHEMA"]
    harness = assemble(base)
    mode = sys.argv[1]
    if mode == "capture":
        batch = harness.ingestor.capture("orders", harness.table)
        assert batch is not None
        print(batch.model_dump_json(), flush=True)
        signal.pause()
    elif mode == "publish_pause":
        harness = assemble(base, publisher=PausedPublisher(harness.transport))
        harness.ingestor.dispatch("orders", harness.table)
    else:
        print(harness.ingestor.dispatch("orders", harness.table), flush=True)


if __name__ == "__main__":
    main()
