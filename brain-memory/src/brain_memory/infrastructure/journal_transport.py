"""Тонкий адаптер существующего Fabric EventTransport с секретом на каждый вызов."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric import EventTypeRegistry, PolicyRuntime
from brain_fabric.infrastructure.postgres_event_transport import PostgresEventTransport

if TYPE_CHECKING:
    from brain_data.application.secrets import SecretStore
    from brain_fabric.application.event_transport import EventDelivery
    from brain_fabric.domain.event import BrainEvent
    from brain_fabric.domain.scope import TenantScope


class JournalTransport:
    """Повторно использует lease, inbox, RLS и idempotency канонического транспорта."""

    def __init__(self, secrets: SecretStore, reference: str, schema: str) -> None:
        """Хранит только ссылки; административная миграция вызывается отдельно."""
        self._secrets, self._reference, self._schema = secrets, reference, schema

    def _adapter(self) -> PostgresEventTransport:
        registry = EventTypeRegistry()
        registry.register("memory.source.accepted", version=1)
        registry.register("memory.activity.accepted", version=1)
        registry.register("memory.content.ready", version=1)
        registry.register("policy.denied", version=1)
        return PostgresEventTransport(
            self._secrets.get(self._reference),
            registry,
            PolicyRuntime(policy_id="memory-journal-local-v1"),
            schema=self._schema,
            lease_seconds=180,
        )

    def publish(self, scope: TenantScope | None, topic: str, event: BrainEvent) -> int:
        """Публикует canonical BrainEvent без копии исходного текста."""
        return self._adapter().publish(scope, topic, event)

    def receive(
        self,
        scope: TenantScope | None,
        topic: str,
        subscriber: str,
        *,
        timeout_seconds: float = 0.0,
    ) -> EventDelivery | None:
        """Получает lease за существующим портом."""
        return self._adapter().receive(
            scope, topic, subscriber, timeout_seconds=timeout_seconds
        )

    def acknowledge(self, scope: TenantScope | None, delivery: EventDelivery) -> None:
        """Подтверждает только после commit проекции."""
        self._adapter().acknowledge(scope, delivery)
