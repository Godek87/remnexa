"""Тесты 3.1–3.8 CH-002: сценарии спек-дельты tenant-scoping (in-memory слой).

RLS-принуждение эталонного хранилища проверяется интеграционными тестами
(tests/integration/test_rls_postgres.py); здесь — семантика скоуп-слоя.
"""

import pytest

from brain_fabric import (
    FaultError,
    InMemoryScopedStore,
    InMemoryScopedVectorIndex,
    TenantScope,
    create_root_context,
    derive_context,
)


def _scope(tenant: str = "tenant_a") -> TenantScope:
    return TenantScope(tenant_id=tenant)


def test_record_without_tenant_id_is_not_saved() -> None:
    """Scenario 3.1: запись без tenant_id не сохраняется."""
    store = InMemoryScopedStore()
    with pytest.raises(FaultError) as excinfo:
        store.save(_scope(), {"id": "r1", "kind": "order", "data": {}})
    assert excinfo.value.fault.type == "scope.missing_tenant"
    assert store.get(_scope(), "r1") is None


def test_query_without_scope_is_rejected() -> None:
    """Scenario 3.2: запрос без скоупа отвергается на слое доступа."""
    store = InMemoryScopedStore()
    with pytest.raises(FaultError) as excinfo:
        store.query(None, kind="order")
    assert excinfo.value.fault.type == "scope.missing_tenant"


def test_scope_escalation_is_denied() -> None:
    """Scenario 3.3: попытка расширить скоуп отвергается."""
    scope = TenantScope(tenant_id="tenant_a", environment_id="prod")
    with pytest.raises(FaultError) as tenant_change:
        scope.with_tenant("tenant_b")
    assert tenant_change.value.fault.type == "scope.escalation_denied"
    with pytest.raises(FaultError) as env_change:
        scope.narrow(environment_id="staging")
    assert env_change.value.fault.type == "scope.escalation_denied"
    with pytest.raises(FaultError) as empty_tenant:
        TenantScope.for_tenant("")
    assert empty_tenant.value.fault.type == "scope.missing_tenant"


def test_scope_narrowing_is_allowed() -> None:
    """Дополнение 3.3: сужение незаполненного измерения разрешено."""
    scope = TenantScope(tenant_id="tenant_a")
    narrowed = scope.narrow(environment_id="prod", domain_id="textile")
    assert narrowed.tenant_id == "tenant_a"
    assert narrowed.environment_id == "prod"
    assert narrowed.domain_id == "textile"
    assert scope.environment_id is None


def test_tenant_a_cannot_see_tenant_b_data() -> None:
    """Scenario 3.4: чужая запись неотличима от несуществующей."""
    store = InMemoryScopedStore()
    scope_b = _scope("tenant_b")
    store.save(
        scope_b,
        {"id": "r_b", "tenant_id": "tenant_b", "kind": "order", "data": {"x": 1}},
    )
    scope_a = _scope("tenant_a")
    assert store.get(scope_a, "r_b") is None
    assert store.get(scope_a, "no_such_record") is None
    assert store.query(scope_a, kind="order") == []


def test_admin_query_is_scoped_too() -> None:
    """Scenario 3.5: административный листинг видит только свой tenant."""
    store = InMemoryScopedStore()
    store.save(
        _scope("tenant_a"),
        {"id": "a1", "tenant_id": "tenant_a", "kind": "user", "data": {}},
    )
    store.save(
        _scope("tenant_b"),
        {"id": "b1", "tenant_id": "tenant_b", "kind": "user", "data": {}},
    )
    listed = store.admin_list(_scope("tenant_a"))
    assert [record.id for record in listed] == ["a1"]


def test_vector_search_uses_pre_filter() -> None:
    """Scenario 3.6: в поиске участвуют только векторы своего скоупа."""
    index = InMemoryScopedVectorIndex()
    index.upsert(_scope("tenant_a"), "vec_a", (1.0, 0.0))
    index.upsert(_scope("tenant_b"), "vec_b", (1.0, 0.0))
    outcome = index.search(_scope("tenant_a"), (1.0, 0.0))
    assert outcome.matches == ("vec_a",)
    assert outcome.candidates_considered == ("vec_a",)

    empty = index.search(_scope("tenant_c"), (1.0, 0.0))
    assert empty.matches == ()
    assert empty.candidates_considered == ()


def test_environment_id_travels_through_chain() -> None:
    """Scenario 3.7 (MODIFIED brain-context): environment_id переносится."""
    ctx = create_root_context(
        tenant_id="tenant_a", actor="webhook", environment_id="prod"
    )
    derived = derive_context(ctx, causation_id="evt_prev")
    assert ctx.environment_id == "prod"
    assert derived.environment_id == "prod"


@pytest.mark.parametrize("access_point", ["get", "query", "admin_list", "save"])
def test_every_access_point_requires_scope(access_point: str) -> None:
    """Scenario 3.8: негативный тест на каждую точку доступа к данным."""
    store = InMemoryScopedStore()
    calls = {
        "get": lambda: store.get(None, "r1"),
        "query": lambda: store.query(None),
        "admin_list": lambda: store.admin_list(None),
        "save": lambda: store.save(
            None, {"id": "r1", "tenant_id": "t", "kind": "k", "data": {}}
        ),
    }
    with pytest.raises(FaultError) as excinfo:
        calls[access_point]()
    assert excinfo.value.fault.type == "scope.missing_tenant"
