"""Тест 3.6 CH-007: потеря соединения переводит источник в UNAVAILABLE.

Ровно один тест на Scenario «Потеря соединения переводит источник в
UNAVAILABLE» (привязка — в докстринге теста). Health-монитор транслирует исход
connect-check в capability реестра CH-006; событие смены состояния порождает сам
реестр, доставка — через ``drain_events`` (обязанность вызывающего). Clock —
управляемый фейк.
"""

from datetime import UTC, datetime, timedelta

from brain_fabric import (
    BrainProvenance,
    CapabilityHealthRegistry,
    create_root_context,
)

from brain_data import (
    SchemaArtifact,
    SourceHealthMonitor,
    SourceManifest,
    source_capability_name,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """Управляемые часы: время двигается только явным присваиванием."""

    def __init__(self, start: datetime) -> None:
        self.now_value = start

    def now(self) -> datetime:
        return self.now_value


class BrokenConnector:
    """Фейковый коннектор, поднимающий ошибку соединения на любом ``check``."""

    def check(self, manifest: SourceManifest, secret: str) -> bool:
        msg = "соединение с источником потеряно"
        raise ConnectionError(msg)

    def discover(self, manifest: SourceManifest, secret: str) -> SchemaArtifact:
        raise NotImplementedError


def _manifest(source_id: str, tenant: str) -> SourceManifest:
    return SourceManifest(
        source_id=source_id,
        tenant_id=tenant,
        kind="postgresql",
        mode="READ_ONLY",
        credential_ref="orders_ro",
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T1,
        ),
    )


def test_connection_loss_marks_source_unavailable() -> None:
    """Scenario: Потеря соединения переводит источник в UNAVAILABLE.

    WHEN проверка соединения зарегистрированного источника проваливается (фейковый
    коннектор поднимает ошибку соединения) — THEN capability источника
    публикуется как ``UNAVAILABLE`` в ``CapabilityHealthRegistry`` — AND
    порождается событие смены состояния (CH-006), забираемое через
    ``drain_events``.
    """
    ctx = create_root_context(tenant_id="tenant_h", actor="data_admin")
    clock = FakeClock(T1)
    health = CapabilityHealthRegistry(
        ctx, clock=clock, heartbeat_ttl=timedelta(minutes=5)
    )
    monitor = SourceHealthMonitor(health)
    manifest = _manifest("src_pg", "tenant_h")

    # Публикация источника: стартовое HEALTHY (переход UNAVAILABLE→HEALTHY).
    name = monitor.publish(manifest)
    assert name == source_capability_name("src_pg")
    assert health.status(name) == "HEALTHY"
    publish_events = health.drain_events()
    assert [e.payload["health"] for e in publish_events] == ["HEALTHY"]

    # Проваленный check → capability UNAVAILABLE.
    ok = monitor.check(manifest, BrokenConnector(), "secret")
    assert ok is False
    assert health.status(name) == "UNAVAILABLE"

    # Событие смены состояния HEALTHY→UNAVAILABLE — в drain_events (не молчит).
    changed = health.drain_events()
    assert len(changed) == 1
    event = changed[0]
    assert event.type == "capability.status_changed"
    assert event.payload["capability"] == name
    assert event.payload["previous"] == "HEALTHY"
    assert event.payload["health"] == "UNAVAILABLE"
