"""Реальный дочерний процесс CH-035 для гонки, commit и publish crash окон."""

import os
import signal
import sys
from typing import TYPE_CHECKING

from approval_support import ApprovalDatabase

from brain_fabric.application.approval_ports import ApprovalCommand
from brain_fabric.domain.fault import FaultError
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.approval_relay import ApprovalRelay

if TYPE_CHECKING:
    from brain_fabric.application.event_transport import EventDelivery, EventTransport
    from brain_fabric.domain.event import BrainEvent


def ready() -> None:
    print("CH035_READY", flush=True)
    while True:
        signal.pause()


class PauseAfterPublish:
    def __init__(self, db: ApprovalDatabase) -> None:
        self.actual = db.transport

    def publish(self, scope: TenantScope | None, topic: str, event: BrainEvent) -> int:
        sequence = self.actual.publish(scope, topic, event)
        ready()
        return sequence

    def receive(
        self,
        scope: TenantScope | None,
        topic: str,
        subscriber: str,
        *,
        timeout_seconds: float = 0.0,
    ) -> EventDelivery | None:
        return self.actual.receive(
            scope, topic, subscriber, timeout_seconds=timeout_seconds
        )

    def acknowledge(self, scope: TenantScope | None, delivery: EventDelivery) -> None:
        self.actual.acknowledge(scope, delivery)


def main() -> int:
    db = ApprovalDatabase.from_environment()
    if os.environ.get("CH035_GATE") == "1":
        print("CH035_START", flush=True)
        if sys.stdin.readline() != "go\n":
            return 3
    context = db.context(os.environ["CH035_ACTOR"], os.environ["CH035_TENANT"])
    try:
        if os.environ["CH035_MODE"] in ("commit", "decide"):
            command = ApprovalCommand.model_validate_json(os.environ["CH035_COMMAND"])
            db.queue.execute(context, command)
            ready()
        elif os.environ["CH035_MODE"] == "relay":
            transport: EventTransport = PauseAfterPublish(db)
            ApprovalRelay(db.store, transport).flush(TenantScope.from_context(context))
            ready()
        else:
            raise ValueError("unknown CH035 runner mode")
    except FaultError as exc:
        print(f"CH035_ERROR:{exc.fault.type}", flush=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
