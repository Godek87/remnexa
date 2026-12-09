"""Тесты 4.10–4.11 CH-001: сценарии спек-дельты brain-command."""

from datetime import UTC, datetime

import pytest

from brain_fabric import (
    BoundaryValidator,
    BrainProvenance,
    EventTypeRegistry,
    FaultError,
    create_root_context,
    event_from_command,
    new_command,
)

T1 = datetime(2026, 8, 31, 12, 0, 0, tzinfo=UTC)
T2 = datetime(2026, 8, 31, 12, 0, 5, tzinfo=UTC)


def test_command_without_tenant_id_is_rejected() -> None:
    """Scenario 4.10: команда без tenant_id отвергается до side effect."""
    validator = BoundaryValidator(EventTypeRegistry())
    raw: dict[str, object] = {
        "id": "cmd_1",
        "type": "storage.create_snapshot",
        "version": 1,
        "context": {"trace_id": "0" * 31 + "1", "operation_id": "op_1"},
        "subject": {"type": "dataset", "id": "tank/db01"},
        "payload": {},
        "issued_at": "2026-08-31T12:00:00+00:00",
        "idempotency_key": "idem_1",
    }
    executed: list[object] = []
    with pytest.raises(FaultError) as excinfo:
        executed.append(validator.validate_command(raw))
    assert excinfo.value.fault.type == "context.missing_tenant"
    assert executed == []


def test_command_outcome_event_references_command(
    provenance: BrainProvenance,
) -> None:
    """Scenario 4.11: событие-исход ссылается на команду через causation_id."""
    ctx = create_root_context(tenant_id="tenant_1", actor="scheduler")
    command = new_command(
        context=ctx,
        type="storage.create_snapshot",
        version=1,
        subject_type="dataset",
        subject_id="tank/db01",
        payload={"recursive": False},
        idempotency_key="idem_1",
        issued_at=T1,
    )
    outcome = event_from_command(
        command,
        type="storage.snapshot_created",
        version=1,
        payload={"snapshot": "tank/db01@s1"},
        provenance=provenance,
        occurred_at=T1,
        observed_at=T2,
    )
    assert outcome.context.causation_id == command.id
    assert outcome.context.trace_id == command.context.trace_id
