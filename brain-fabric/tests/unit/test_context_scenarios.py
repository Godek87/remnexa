"""Тесты 4.1–4.5 CH-001: сценарии спек-дельты brain-context."""

from datetime import UTC, datetime

import pytest

from brain_fabric import (
    BrainContext,
    BrainProvenance,
    FaultError,
    context_from_headers,
    context_to_headers,
    create_root_context,
    derive_context,
    new_event,
)

T1 = datetime(2026, 8, 31, 12, 0, 0, tzinfo=UTC)
T2 = datetime(2026, 8, 31, 12, 0, 5, tzinfo=UTC)


def _event(context: BrainContext, provenance: BrainProvenance, **overrides: object):
    defaults: dict[str, object] = {
        "type": "test.happened",
        "version": 1,
        "subject_type": "thing",
        "subject_id": "x",
        "payload": {},
        "occurred_at": T1,
        "observed_at": T2,
    }
    defaults.update(overrides)
    return new_event(context=context, provenance=provenance, **defaults)


def test_context_without_tenant_id_is_invalid() -> None:
    """Scenario 4.1: контекст без tenant_id невалиден + BrainFault."""
    with pytest.raises(FaultError) as excinfo:
        create_root_context(tenant_id="", actor="webhook")
    assert excinfo.value.fault.type == "context.missing_tenant"


def test_webhook_creates_full_root_context() -> None:
    """Scenario 4.2: webhook порождает полный контекст — корень цепочки."""
    ctx = create_root_context(tenant_id="tenant_1", actor="webhook")
    assert ctx.tenant_id == "tenant_1"
    assert len(ctx.trace_id) == 32
    assert int(ctx.trace_id, 16) != 0
    assert ctx.operation_id
    assert ctx.causation_id is None


def test_trace_id_survives_chain_of_four_runtimes(provenance) -> None:
    """Scenario 4.3: trace_id сохраняется через цепочку из 4 runtime."""
    ctx = create_root_context(tenant_id="tenant_1", actor="webhook")
    events = [_event(ctx, provenance, type="ingest.received")]
    for runtime in ("data-platform", "vectorization", "memory", "decision"):
        derived = derive_context(events[-1].context, causation_id=events[-1].id)
        events.append(_event(derived, provenance, type=f"{runtime}.done"))
    assert len({e.context.trace_id for e in events}) == 1
    assert events[0].context.trace_id == ctx.trace_id


def test_causation_id_points_to_previous_event(provenance) -> None:
    """Scenario 4.4: causation_id указывает на предыдущее событие."""
    ctx = create_root_context(tenant_id="tenant_1", actor="webhook")
    e1 = _event(ctx, provenance, type="a.happened")
    e2 = _event(
        derive_context(e1.context, causation_id=e1.id),
        provenance,
        type="b.happened",
    )
    assert e2.context.causation_id == e1.id
    assert e2.context.trace_id == e1.context.trace_id


def test_context_roundtrip_through_transport_headers() -> None:
    """Scenario 4.5: round-trip контекста через сетевую границу без потерь."""
    ctx = create_root_context(
        tenant_id="tenant_1",
        actor="webhook",
        organization_id="org_1",
        domain_id="textile",
    )
    headers = context_to_headers(ctx)
    assert ctx.trace_id in headers["traceparent"]
    restored = context_from_headers(headers)
    assert isinstance(restored, BrainContext)
    assert restored == ctx
