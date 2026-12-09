"""Тесты 4.6–4.9 CH-001: сценарии спек-дельты brain-event."""

from datetime import UTC, datetime

import pytest

from brain_fabric import (
    BoundaryValidator,
    BrainProvenance,
    EventTypeRegistry,
    FaultError,
    create_root_context,
    deserialize_envelope,
    new_event,
    serialize_envelope,
)

T1 = datetime(2026, 8, 31, 12, 0, 0, tzinfo=UTC)
T2 = datetime(2026, 8, 31, 12, 0, 5, tzinfo=UTC)


def _registry() -> EventTypeRegistry:
    registry = EventTypeRegistry()
    registry.register("inventory.goods_damaged", version=1)
    return registry


def _raw_event(context: dict[str, object] | None = None) -> dict[str, object]:
    ctx: dict[str, object] = {
        "tenant_id": "tenant_1",
        "trace_id": "0" * 31 + "1",
        "operation_id": "op_1",
        "actor": "mysql_cdc",
    }
    if context is not None:
        ctx = context
    return {
        "id": "evt_1",
        "type": "inventory.goods_damaged",
        "version": 1,
        "context": ctx,
        "subject": {"type": "inventory_item", "id": "item_918"},
        "occurred_at": "2026-08-31T12:00:00+00:00",
        "observed_at": "2026-08-31T12:00:05+00:00",
        "payload": {"quantity": 500},
        "provenance": {
            "source": "mysql_cdc",
            "producer": "data-platform",
            "inputs": [],
            "created_at": "2026-08-31T12:00:00+00:00",
        },
        "confidence": 1.0,
    }


def test_event_without_tenant_id_is_rejected_at_boundary() -> None:
    """Scenario 4.6: событие без tenant_id отвергается, downstream пуст."""
    validator = BoundaryValidator(_registry())
    downstream: list[object] = []
    raw = _raw_event(context={"trace_id": "0" * 31 + "1", "operation_id": "op_1"})
    with pytest.raises(FaultError) as excinfo:
        downstream.append(validator.validate_event(raw))
    assert excinfo.value.fault.type == "context.missing_tenant"
    assert downstream == []


def test_event_with_unknown_type_version_is_rejected() -> None:
    """Scenario 4.7: событие с неизвестной версией типа отвергается."""
    validator = BoundaryValidator(_registry())
    raw = _raw_event()
    raw["version"] = 2
    with pytest.raises(FaultError) as excinfo:
        validator.validate_event(raw)
    assert excinfo.value.fault.type == "event.unknown_version"


def test_occurred_at_and_observed_at_survive_separately(
    provenance: BrainProvenance,
) -> None:
    """Scenario 4.8: occurred_at и observed_at сохраняются раздельно."""
    ctx = create_root_context(tenant_id="tenant_1", actor="webhook")
    event = new_event(
        context=ctx,
        type="inventory.goods_damaged",
        version=1,
        subject_type="inventory_item",
        subject_id="item_918",
        payload={"quantity": 500},
        provenance=provenance,
        occurred_at=T1,
        observed_at=T2,
    )
    restored = deserialize_envelope(serialize_envelope(event))
    assert restored.occurred_at == T1
    assert restored.observed_at == T2
    assert restored.occurred_at != restored.observed_at


def test_envelope_roundtrip_preserves_all_fields(
    provenance: BrainProvenance,
) -> None:
    """Scenario 4.9: round-trip сериализации envelope без потерь."""
    ctx = create_root_context(tenant_id="tenant_1", actor="webhook")
    event = new_event(
        context=ctx,
        type="inventory.goods_damaged",
        version=1,
        subject_type="inventory_item",
        subject_id="item_918",
        payload={"quantity": 500, "nested": {"reason": "flood", "codes": [1, 2]}},
        provenance=provenance,
        occurred_at=T1,
        observed_at=T2,
    )
    wire = serialize_envelope(event)
    restored = deserialize_envelope(wire)
    assert restored == event
    assert serialize_envelope(restored) == wire
