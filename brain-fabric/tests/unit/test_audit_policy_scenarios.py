"""Тесты 3.1, 3.3–3.7 CH-003: сценарии спек-дельт audit-log и policy-runtime.

Append-only принуждение эталонного хранилища (сценарий 3.2) проверяется
интеграционно (tests/integration/test_audit_postgres.py); здесь — семантика
in-memory референса аудита и policy-runtime.
"""

from datetime import UTC, datetime

import pytest

from brain_fabric import (
    AuditRecord,
    FaultError,
    InMemoryAuditStore,
    InMemoryScopedStore,
    PolicyRuntime,
    StubPiiClassifier,
    TenantScope,
    create_root_context,
    prepare_transformation,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


def _record(record_id: str, tenant: str) -> AuditRecord:
    ctx = create_root_context(tenant_id=tenant, actor="svc_orders")
    return AuditRecord(
        id=record_id,
        context=ctx,
        actor=ctx.actor,
        object_type="order",
        object_id="o1",
        before={"qty": 1},
        after={"qty": 2},
        result="success",
        recorded_at=T1,
    )


def test_state_change_lands_in_audit() -> None:
    """Scenario 3.1: изменение состояния попадает в аудит."""
    ctx = create_root_context(tenant_id="tenant_a", actor="svc_orders")
    scope = TenantScope.from_context(ctx)
    store = InMemoryScopedStore()
    store.save(
        scope,
        {"id": "o1", "tenant_id": "tenant_a", "kind": "order", "data": {"qty": 1}},
    )
    updated = store.save(
        scope,
        {"id": "o1", "tenant_id": "tenant_a", "kind": "order", "data": {"qty": 2}},
    )
    audit = InMemoryAuditStore()
    audit.append(
        scope,
        AuditRecord(
            id="aud_1",
            context=ctx,
            actor=ctx.actor,
            object_type="order",
            object_id=updated.id,
            before={"qty": 1},
            after={"qty": 2},
            result="success",
            recorded_at=T1,
        ),
    )
    records = audit.read(scope)
    assert [r.id for r in records] == ["aud_1"]
    entry = records[0]
    assert entry.context == ctx
    assert entry.actor == "svc_orders"
    assert (entry.object_type, entry.object_id) == ("order", "o1")
    assert (entry.before, entry.after) == ({"qty": 1}, {"qty": 2})
    assert entry.result == "success"
    assert entry.context.tenant_id == "tenant_a"
    assert audit.read(TenantScope.for_tenant("tenant_b")) == []


def test_audit_is_read_only_in_own_scope() -> None:
    """Scenario 3.3: аудит читается только в своём скоупе."""
    audit = InMemoryAuditStore()
    audit.append(TenantScope.for_tenant("tenant_a"), _record("aud_a", "tenant_a"))
    audit.append(TenantScope.for_tenant("tenant_b"), _record("aud_b", "tenant_b"))
    read_a = audit.read(TenantScope.for_tenant("tenant_a"))
    assert [r.id for r in read_a] == ["aud_a"]
    assert all(r.context.tenant_id == "tenant_a" for r in read_a)
    with pytest.raises(FaultError) as no_scope:
        audit.read(None)
    assert no_scope.value.fault.type == "scope.missing_tenant"
    with pytest.raises(FaultError) as cross:
        audit.append(TenantScope.for_tenant("tenant_a"), _record("aud_x", "tenant_b"))
    assert cross.value.fault.type == "scope.escalation_denied"


def test_transformation_requires_prior_policy_decision() -> None:
    """Scenario 3.4: трансформация запускается только после решения политики."""
    columns = ["name", "amount"]
    with pytest.raises(FaultError) as excinfo:
        prepare_transformation(None, columns)
    assert excinfo.value.fault.type == "policy.decision_missing"
    runtime = PolicyRuntime(policy_id="pol_core")
    decision = runtime.evaluate(
        "pre_transform",
        TenantScope.for_tenant("tenant_a"),
        "dataset:orders",
        columns=columns,
    )
    assert decision.evaluation_point == "pre_transform"
    assert prepare_transformation(decision, columns) == ("name", "amount")


def test_policy_denial_is_audited_and_published() -> None:
    """Scenario 3.5: отказ политики попадает в аудит и порождает событие."""
    runtime = PolicyRuntime(policy_id="pol_core", denied_tenants=("tenant_x",))
    ctx = create_root_context(tenant_id="tenant_x", actor="svc_vectorize")
    scope = TenantScope.from_context(ctx)
    decision = runtime.evaluate("pre_transform", scope, "dataset:orders")
    assert decision.decision == "deny"
    denial = runtime.denial_outcome(
        decision, ctx, object_type="dataset", object_id="orders"
    )
    audit = InMemoryAuditStore()
    audit.append(scope, denial.audit_record)
    stored = audit.read(scope)
    assert [r.result for r in stored] == ["denied"]
    fixed = stored[0].after
    assert fixed is not None
    assert fixed["decision"] == "deny"
    assert fixed["reason"] == decision.reason
    assert denial.event.type == "policy.denied"
    assert denial.event.version == 1
    assert denial.event.context.tenant_id == "tenant_x"
    with pytest.raises(FaultError) as excinfo:
        prepare_transformation(decision, ["name"])
    assert excinfo.value.fault.type == "policy.decision_missing"


def test_pii_column_does_not_reach_embedding() -> None:
    """Scenario 3.6: PII-поле не попадает в эмбеддинг при запрете политики."""
    runtime = PolicyRuntime(
        policy_id="pol_pii",
        pii_classifier=StubPiiClassifier(names=("email",), patterns=(r"_ssn$",)),
    )
    ctx = create_root_context(tenant_id="tenant_a", actor="svc_embed")
    scope = TenantScope.from_context(ctx)
    columns = ["name", "email", "customer_ssn", "amount"]
    decision = runtime.evaluate(
        "pre_transform", scope, "dataset:customers", columns=columns
    )
    assert decision.decision == "allow"
    assert decision.excluded_columns == ("email", "customer_ssn")
    assert prepare_transformation(decision, columns) == ("name", "amount")
    audit = InMemoryAuditStore()
    audit.append(
        scope,
        runtime.audit_for_decision(
            decision, ctx, object_type="dataset", object_id="customers"
        ),
    )
    fixed = audit.read(scope)[0].after
    assert fixed is not None
    assert fixed["excluded_columns"] == ["email", "customer_ssn"]


def test_column_level_ban_is_reflected_in_decision() -> None:
    """Scenario 3.7: column-level запрет действует в решении."""
    runtime = PolicyRuntime(policy_id="pol_columns", forbidden_columns=("salary",))
    decision = runtime.evaluate(
        "pre_transform",
        TenantScope.for_tenant("tenant_a"),
        "dataset:hr",
        columns=["name", "salary"],
    )
    assert "salary" in decision.excluded_columns
    assert decision.scope.tenant_id == "tenant_a"
    assert decision.policy_id == "pol_columns"
    assert prepare_transformation(decision, ["name", "salary"]) == ("name",)
