"""Общая сборка CH-048 для живых тестов и процессов SIGKILL."""

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric import (
    BrainProvenance,
    InMemoryAuditStore,
    PolicyRuntime,
    create_root_context,
)
from brain_fabric.application.registry import EventTypeRegistry
from brain_fabric.infrastructure.postgres_event_transport import PostgresEventTransport

from brain_data.application.cdc import CdcIngestor, register_cdc_events
from brain_data.application.registry import SourceRegistry
from brain_data.domain.cdc import CdcTable
from brain_data.domain.source import SourceManifest
from brain_data.infrastructure.cdc_postgres import (
    PostgresCdcCheckpointStore,
    PostgresSnapshotReader,
)
from brain_data.infrastructure.source_store import InMemorySourceStore

if TYPE_CHECKING:
    from brain_fabric.application.event_transport import EventTransport


class Clock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class Secrets:
    def __init__(self) -> None:
        self.calls = 0

    def get(self, credential_ref: str) -> str:
        self.calls += 1
        return os.environ["CH048_APP_DSN"]


@dataclass(frozen=True)
class Harness:
    registry: SourceRegistry
    secrets: Secrets
    checkpoint: PostgresCdcCheckpointStore
    transport: PostgresEventTransport
    ingestor: CdcIngestor
    table: CdcTable


def assemble(
    base: str, tenant: str = "tenant_a", publisher: EventTransport | None = None
) -> Harness:
    context = create_root_context(tenant_id=tenant, actor="cdc_test")
    secrets = Secrets()
    registry = SourceRegistry(
        context, InMemorySourceStore(), InMemoryAuditStore(), Clock()
    )
    registry.register(
        SourceManifest(
            source_id="orders",
            tenant_id=tenant,
            kind="postgresql",
            mode="CDC",
            credential_ref="source",
            provenance=BrainProvenance(
                source="test", producer="test", created_at=Clock().now()
            ),
        )
    )
    event_types = EventTypeRegistry()
    event_types.register("policy.denied", version=1)
    register_cdc_events(event_types)
    transport = PostgresEventTransport(
        os.environ["CH048_APP_DSN"],
        event_types,
        PolicyRuntime(policy_id="cdc_test"),
        schema=base + "_t",
        lease_seconds=1,
    )
    checkpoint = PostgresCdcCheckpointStore(secrets, "control", schema=base + "_c")
    table = CdcTable(
        namespace=base + "_s", name="orders", primary_key=("tenant_id", "id")
    )
    ingestor = CdcIngestor(
        context,
        registry,
        secrets,
        PostgresSnapshotReader(Clock()),
        checkpoint,
        publisher if publisher is not None else transport,
    )
    return Harness(registry, secrets, checkpoint, transport, ingestor, table)
