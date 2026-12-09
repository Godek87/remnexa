"""Тесты 3.1–3.5 CH-006: сценарии спек-дельты brain-capability-health.

Ровно один тест на каждый Scenario спеки (плюс вспомогательные тесты на
инварианты реестра). Clock — управляемый фейк: время двигается явно, реестр
не зовёт ``datetime.now()`` сам.
"""

from datetime import UTC, datetime, timedelta

import pytest

from brain_fabric import (
    BrainCapability,
    BrainContext,
    CapabilityHealthRegistry,
    create_root_context,
)

TTL = timedelta(seconds=30)


class FakeClock:
    """Управляемые часы: время двигается только явным ``advance``."""

    def __init__(self, start: datetime) -> None:
        self._now = start

    def now(self) -> datetime:
        return self._now

    def advance(self, delta: timedelta) -> None:
        self._now += delta


def _context() -> BrainContext:
    return create_root_context(tenant_id="tenant_health", actor="runtime")


def _registry(clock: FakeClock) -> CapabilityHealthRegistry:
    return CapabilityHealthRegistry(_context(), clock=clock, heartbeat_ttl=TTL)


def test_expired_heartbeat_transitions_to_unavailable() -> None:
    """Scenario 3.1: просроченный heartbeat переводит capability в UNAVAILABLE.

    WHEN runtime зарегистрировал capability и перестал слать heartbeat дольше
    порога — THEN реестр отдаёт UNAVAILABLE — AND публикуется событие смены.
    """
    clock = FakeClock(datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC))
    registry = _registry(clock)
    registry.register(BrainCapability(name="vector-search", owner="storage-runtime"))
    registry.drain_events()  # отбрасываем событие регистрации (HEALTHY)

    clock.advance(TTL + timedelta(seconds=1))

    assert registry.status("vector-search") == "UNAVAILABLE"
    events = registry.drain_events()
    assert len(events) == 1
    assert events[0].type == "capability.status_changed"
    assert events[0].payload["health"] == "UNAVAILABLE"
    assert events[0].payload["previous"] == "HEALTHY"


def test_unavailable_vector_falls_back_to_lexical() -> None:
    """Scenario 3.2: векторный бэкенд недоступен — поиск уходит на лексический.

    WHEN vector-search UNAVAILABLE, а её fallback объявляет lexical-search —
    THEN резолвер возвращает lexical-search — AND результат помечен деградацией.
    """
    clock = FakeClock(datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC))
    registry = _registry(clock)
    registry.register(
        BrainCapability(
            name="vector-search",
            owner="storage-runtime",
            fallback_chain=("lexical-search",),
        )
    )
    registry.register(BrainCapability(name="lexical-search", owner="storage-runtime"))

    clock.advance(TTL + timedelta(seconds=1))
    registry.heartbeat("lexical-search")  # держим альтернативу живой

    resolved = registry.resolve("vector-search")
    assert resolved.name == "lexical-search"
    assert resolved.degraded_from == "vector-search"


def test_metamodel_outage_does_not_affect_production() -> None:
    """Scenario 3.3: недоступность MetaModel не влияет на production runtime.

    WHEN metamodel UNAVAILABLE — THEN резолюция production-capability
    (semantic-search) не изменяется и не завершается ошибкой.
    """
    clock = FakeClock(datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC))
    registry = _registry(clock)
    registry.register(BrainCapability(name="metamodel", owner="metamodel-runtime"))
    registry.register(BrainCapability(name="semantic-search", owner="search-runtime"))

    clock.advance(TTL + timedelta(seconds=1))
    registry.heartbeat("semantic-search")  # production жива
    assert registry.status("metamodel") == "UNAVAILABLE"

    resolved = registry.resolve("semantic-search")
    assert resolved.name == "semantic-search"
    assert resolved.degraded_from is None


def test_recovery_returns_to_normal_mode() -> None:
    """Scenario 3.4: восстановление возвращает нормальный режим.

    WHEN capability из UNAVAILABLE возвращается в HEALTHY (heartbeat возобновлён)
    — THEN публикуется событие смены — AND резолвер снова отдаёт основную
    capability без пометки деградации.
    """
    clock = FakeClock(datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC))
    registry = _registry(clock)
    registry.register(
        BrainCapability(
            name="vector-search",
            owner="storage-runtime",
            fallback_chain=("lexical-search",),
        )
    )
    registry.register(BrainCapability(name="lexical-search", owner="storage-runtime"))
    clock.advance(TTL + timedelta(seconds=1))
    assert registry.status("vector-search") == "UNAVAILABLE"  # ушла в даун
    registry.drain_events()

    registry.heartbeat("vector-search")  # heartbeat возобновился

    assert registry.status("vector-search") == "HEALTHY"
    events = registry.drain_events()
    assert len(events) == 1
    assert events[0].payload["previous"] == "UNAVAILABLE"
    assert events[0].payload["health"] == "HEALTHY"
    resolved = registry.resolve("vector-search")
    assert resolved.name == "vector-search"
    assert resolved.degraded_from is None


def test_degraded_result_is_marked_in_provenance() -> None:
    """Scenario 3.5: результат из деградированного режима помечен в провенансе.

    WHEN операция исполнена через fallback-capability — THEN провенанс
    результата перечисляет деградированную capability в degraded_capabilities
    — AND результат без пометки означает нормальный режим.
    """
    from brain_fabric import BrainProvenance

    clock = FakeClock(datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC))
    registry = _registry(clock)
    registry.register(
        BrainCapability(
            name="vector-search",
            owner="storage-runtime",
            fallback_chain=("lexical-search",),
        )
    )
    registry.register(BrainCapability(name="lexical-search", owner="storage-runtime"))
    clock.advance(TTL + timedelta(seconds=1))
    registry.heartbeat("lexical-search")

    resolved = registry.resolve("vector-search")
    provenance = BrainProvenance(
        source="search",
        producer=resolved.name,
        created_at=clock.now(),
        degraded_capabilities=(resolved.degraded_from,)
        if resolved.degraded_from
        else (),
    )
    assert provenance.degraded_capabilities == ("vector-search",)

    # Нормальный режим: без пометки.
    normal = BrainProvenance(source="search", producer="x", created_at=clock.now())
    assert normal.degraded_capabilities == ()


def test_healthy_capability_resolves_to_itself() -> None:
    """Инвариант: HEALTHY capability резолвится в себя без пометки деградации."""
    clock = FakeClock(datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC))
    registry = _registry(clock)
    registry.register(
        BrainCapability(
            name="vector-search",
            owner="storage-runtime",
            fallback_chain=("lexical-search",),
        )
    )
    resolved = registry.resolve("vector-search")
    assert resolved.name == "vector-search"
    assert resolved.degraded_from is None


def test_no_live_fallback_is_an_error() -> None:
    """Инвариант: UNAVAILABLE основная без живых альтернатив — RuntimeError."""
    clock = FakeClock(datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC))
    registry = _registry(clock)
    registry.register(BrainCapability(name="vector-search", owner="storage-runtime"))
    clock.advance(TTL + timedelta(seconds=1))
    with pytest.raises(RuntimeError, match="живых альтернатив"):
        registry.resolve("vector-search")
