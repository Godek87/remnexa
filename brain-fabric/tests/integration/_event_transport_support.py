"""Общие фабрики CH-047: реальные PG роли/схемы и envelope."""

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric import (
    BrainEvent,
    BrainProvenance,
    EventTypeRegistry,
    PolicyRuntime,
    create_root_context,
    new_event,
)
from brain_fabric.infrastructure.postgres_event_transport import PostgresEventTransport

if TYPE_CHECKING:
    import psycopg


def registry() -> EventTypeRegistry:
    result = EventTypeRegistry()
    result.register("order.placed", version=1)
    result.register("policy.denied", version=1)
    return result


def event(event_id: str, tenant: str = "tenant_a") -> BrainEvent:
    now = datetime.now(UTC)
    return new_event(
        context=create_root_context(tenant_id=tenant, actor="ch047_test"),
        type="order.placed",
        version=1,
        subject_type="order",
        subject_id=event_id,
        payload={"quantity": 42},
        provenance=BrainProvenance(source="orders", producer="test", created_at=now),
        occurred_at=now,
        observed_at=now,
    ).model_copy(update={"id": event_id})


def transport(dsn: str, schema: str, *, deny: bool = False) -> PostgresEventTransport:
    return PostgresEventTransport(
        dsn,
        registry(),
        PolicyRuntime(policy_id="ch047", denied_tenants=("tenant_a",) if deny else ()),
        schema=schema,
        lease_seconds=0.5,
        poll_seconds=0.05,
    )


def effect(conn: psycopg.Connection, item: BrainEvent) -> None:
    conn.execute(
        "INSERT INTO effects (tenant_id,event_id) VALUES (%s,%s)",
        (item.context.tenant_id, item.id),
    )
