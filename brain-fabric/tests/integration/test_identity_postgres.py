"""Интеграционные тесты RLS-принуждения identity (CH-021, сценарий 4.1).

Требуют живой PostgreSQL 17: DSN суперпользователя в
BRAIN_FABRIC_PG_ADMIN_DSN, DSN роли приложения brain_app (без BYPASSRLS) в
BRAIN_FABRIC_PG_APP_DSN (по умолчанию локальная БД fabric). Без доступной
БД тесты пропускаются.
"""

import os
from typing import TYPE_CHECKING

import psycopg
import pytest

from brain_fabric import BrainContext, FaultError, TenantScope, create_root_context
from brain_fabric.application.identity import (
    AuditedIdentityDirectory,
    LocalIdentityResolver,
    RbacPermissionChecker,
)
from brain_fabric.domain.identity import PermissionRegistry
from brain_fabric.infrastructure.audit_store import InMemoryAuditStore
from brain_fabric.infrastructure.postgres_identity import (
    IDENTITY_SCHEMA_SQL,
    PostgresIdentityStore,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

_DROP_IDENTITY_SQL = """
DROP TABLE IF EXISTS identity_mappings;
DROP TABLE IF EXISTS identity_memberships;
DROP TABLE IF EXISTS identity_role_bindings;
DROP TABLE IF EXISTS identity_roles;
DROP TABLE IF EXISTS identity_teams;
DROP TABLE IF EXISTS identity_principals;
"""


@pytest.fixture
def identity_db() -> Iterator[str]:
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            conn.execute(IDENTITY_SCHEMA_SQL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционные identity-тесты пропущены")
    yield APP_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(_DROP_IDENTITY_SQL)


def _admin_ctx(tenant: str) -> BrainContext:
    return create_root_context(tenant_id=tenant, actor="svc_identity_admin")


def test_tenant_a_identity_is_invisible_from_tenant_b(identity_db: str) -> None:
    """Scenario 4.1 (RLS, живой PG): сущности A невидимы из B; в A резолвятся."""
    store = PostgresIdentityStore(identity_db)
    registry = PermissionRegistry(("orders.approve",))
    directory = AuditedIdentityDirectory(store, InMemoryAuditStore(), registry)
    checker = RbacPermissionChecker(store, registry)
    resolver = LocalIdentityResolver(store)

    ctx_a = _admin_ctx("tenant_a")
    principal = directory.create_principal(ctx_a, display="Alice")
    team = directory.create_team(ctx_a, display="Ops")
    role = directory.create_role(
        ctx_a, name="approver", permissions=("orders.approve",)
    )
    directory.grant_role(
        ctx_a, role_id=role.id, subject_kind="team", subject_id=team.id
    )
    directory.add_member(ctx_a, team_id=team.id, principal_id=principal.id)
    directory.map_external_subject(
        ctx_a, external_subject="oidc|alice", principal_id=principal.id
    )

    # Из скоупа B — «нет строки» для каждой сущности, deny для проверки.
    scope_b = TenantScope.for_tenant("tenant_b")
    assert store.get_principal(scope_b, principal.id) is None
    assert store.get_team(scope_b, team.id) is None
    assert store.get_role(scope_b, role.id) is None
    assert store.bindings_for(scope_b, "team", team.id) == ()
    assert store.memberships_of(scope_b, principal.id) == ()
    assert store.get_mapping(scope_b, "oidc|alice") is None
    ctx_check_b = create_root_context(tenant_id="tenant_b", actor=principal.id)
    assert checker.check(ctx_check_b, "orders.approve").kind == "deny"
    with pytest.raises(FaultError) as excinfo:
        resolver.resolve(scope_b, "oidc|alice")
    assert excinfo.value.fault.type == "identity.unknown_principal"

    # В скоупе A всё резолвится штатно.
    scope_a = TenantScope.for_tenant("tenant_a")
    fetched = store.get_principal(scope_a, principal.id)
    assert fetched is not None
    assert fetched.display == "Alice"
    assert store.get_team(scope_a, team.id) is not None
    assert store.get_role(scope_a, role.id) is not None
    assert len(store.bindings_for(scope_a, "team", team.id)) == 1
    assert len(store.memberships_of(scope_a, principal.id)) == 1
    ctx_check_a = create_root_context(tenant_id="tenant_a", actor=principal.id)
    assert checker.check(ctx_check_a, "orders.approve").kind == "allow"
    assert resolver.resolve(scope_a, "oidc|alice").id == principal.id


def test_resolver_mapping_on_reference_store(identity_db: str) -> None:
    """Scenario 4.6 (эталонное хранилище): fault без маппинга; после — резолв."""
    store = PostgresIdentityStore(identity_db)
    registry = PermissionRegistry(("orders.approve",))
    audit = InMemoryAuditStore()
    directory = AuditedIdentityDirectory(store, audit, registry)
    checker = RbacPermissionChecker(store, registry)
    resolver = LocalIdentityResolver(store)

    scope = TenantScope.for_tenant("tenant_a")
    with pytest.raises(FaultError) as excinfo:
        resolver.resolve(scope, "oidc|bob")
    assert excinfo.value.fault.type == "identity.unknown_principal"

    ctx = _admin_ctx("tenant_a")
    principal = directory.create_principal(ctx, display="Bob")
    mapping = directory.map_external_subject(
        ctx, external_subject="oidc|bob", principal_id=principal.id
    )
    mapped = [
        record
        for record in audit.read(scope)
        if record.object_type == "identity.mapping" and record.object_id == mapping.id
    ]
    assert len(mapped) == 1

    resolved = resolver.resolve(scope, "oidc|bob")
    assert resolved.id == principal.id
    role = directory.create_role(ctx, name="approver", permissions=("orders.approve",))
    directory.grant_role(
        ctx, role_id=role.id, subject_kind="principal", subject_id=resolved.id
    )
    ctx_check = create_root_context(tenant_id="tenant_a", actor=resolved.id)
    assert checker.check(ctx_check, "orders.approve").kind == "allow"
