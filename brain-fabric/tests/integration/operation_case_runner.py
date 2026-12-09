"""Реальный дочерний процесс для durable commit/publish crash окон CH-034."""

import os
import signal
from typing import TYPE_CHECKING

from operation_case_support import APP, context, details, service, transport

from brain_fabric.application.operation_case_ports import CaseCommand
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.operation_case_postgres import (
    PostgresOperationCaseStore,
)
from brain_fabric.infrastructure.operation_case_relay import OperationCaseRelay

if TYPE_CHECKING:
    from brain_fabric.application.event_transport import EventDelivery
    from brain_fabric.domain.event import BrainEvent


def ready() -> None:
    print("CH034_READY", flush=True)
    while True:
        signal.pause()


class PauseAfterPublish:
    def __init__(self, schema: str) -> None:
        self.actual = transport(schema)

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


if __name__ == "__main__":
    schema = os.environ["CH034_SCHEMA"]
    if os.environ["CH034_MODE"] == "commit":
        command = CaseCommand(
            id="create_case1", case_id="case1", expected_version=0, details=details()
        )
        service(schema).execute(context(), command)
        ready()
    else:
        OperationCaseRelay(
            PostgresOperationCaseStore(APP, schema=schema),
            PauseAfterPublish(os.environ["CH034_EVENT_SCHEMA"]),
        ).flush(TenantScope.from_context(context()))
