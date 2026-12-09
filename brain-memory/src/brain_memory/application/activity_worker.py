"""Durable activity worker: восстановление intent, commit производных данных, ack."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from brain_fabric.application.event_transport import EventTransport

    from brain_memory.application.activity import ActivityMemory
    from brain_memory.application.activity_ports import ActivityQueue


class ActivityWorker:
    """Использует существующий Fabric transport; не исполняет бизнес-команды."""

    def __init__(
        self, memory: ActivityMemory, queue: ActivityQueue, events: EventTransport
    ) -> None:
        """Принимает независимые порты; original остаётся единственным источником."""
        self.memory, self.queue, self.events = memory, queue, events
        self.namespace = memory.namespace
        self.topic = "memory-activity-" + self.namespace.key
        self.subscriber = "activity-projection-v1"

    def publish_pending(self) -> int:
        """Повторный publish стабилен даже при сбое до отметки published."""
        self.memory.authorize("activity_process")
        count = 0
        for event in self.queue.pending():
            self.memory.authorize("activity_process")
            self.events.publish(self.namespace.scope, self.topic, event)
            self.queue.published(event.subject.id)
            count += 1
        return count

    def process_once(self) -> str | None:
        """Идемпотентная проекция сохраняется до ack, включая повтор после crash."""
        self.memory.authorize("activity_process")
        delivery = self.events.receive(
            self.namespace.scope, self.topic, self.subscriber
        )
        if delivery is None:
            return None
        event = delivery.event
        source_hash = event.payload.get("source_hash")
        if (
            event.type != "memory.activity.accepted"
            or event.version != 1
            or event.payload.get("namespace_key") != self.namespace.key
            or TenantScope.from_context(event.context) != self.namespace.scope
            or not isinstance(source_hash, str)
        ):
            raise_fault("memory.invalid", "invalid activity pointer")
        self.memory.authorize("activity_process")
        self.queue.project(event.subject.id, source_hash)
        self.memory.authorize("activity_process")
        self.events.acknowledge(self.namespace.scope, delivery)
        return event.subject.id
