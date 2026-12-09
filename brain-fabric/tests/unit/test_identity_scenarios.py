"""Тесты 4.2–4.6 CH-021: сценарии спек-дельты identity-rbac (in-memory).

RLS-принуждение эталонного PG-хранилища (сценарий 4.1) проверяется
интеграционно (tests/integration/test_identity_postgres.py); здесь —
семантика RBAC на in-memory референсе той же семантики.
"""

import pytest

from brain_fabric import BrainContext, FaultError, TenantScope, create_root_context
from brain_fabric.application.identity import (
    AuditedIdentityDirectory,
    LocalIdentityResolver,
    RbacPermissionChecker,
)
from brain_fabric.domain.identity import PermissionRegistry, Principal
from brain_fabric.infrastructure.audit_store import InMemoryAuditStore
from brain_fabric.infrastructure.identity_store import InMemoryIdentityStore

TENANT = "tenant_a"


@pytest.fixture
def registry() -> PermissionRegistry:
    return PermissionRegistry(("orders.approve", "orders.read"))


@pytest.fixture
def store() -> InMemoryIdentityStore:
    return InMemoryIdentityStore()


@pytest.fixture
def audit() -> InMemoryAuditStore:
    return InMemoryAuditStore()


@pytest.fixture
def directory(
    store: InMemoryIdentityStore,
    audit: InMemoryAuditStore,
    registry: PermissionRegistry,
) -> AuditedIdentityDirectory:
    return AuditedIdentityDirectory(store, audit, registry)


@pytest.fixture
def checker(
    store: InMemoryIdentityStore, registry: PermissionRegistry
) -> RbacPermissionChecker:
    return RbacPermissionChecker(store, registry)


@pytest.fixture
def admin_ctx() -> BrainContext:
    return create_root_context(tenant_id=TENANT, actor="svc_identity_admin")


def _ctx_for(principal: Principal) -> BrainContext:
    """Контекст проверки: субъект полномочий — актор контекста."""
    return create_root_context(tenant_id=principal.tenant_id, actor=principal.id)


def test_deny_by_default_then_allow_after_role_grant(
    directory: AuditedIdentityDirectory,
    checker: RbacPermissionChecker,
    admin_ctx: BrainContext,
) -> None:
    """Scenario 4.2: без назначения — deny; после назначения роли — allow."""
    principal = directory.create_principal(admin_ctx, display="Alice")
    ctx = _ctx_for(principal)
    # «Фронтенд сказал можно» невыразимо: декларация полномочий в контексте
    # не читается — решение выводится только из хранимых назначений.
    claiming = ctx.model_copy(update={"permissions": ("orders.approve",)})
    decision = checker.check(claiming, "orders.approve")
    assert decision.kind == "deny"
    assert decision.principal_id == principal.id

    role = directory.create_role(
        admin_ctx, name="approver", permissions=("orders.approve",)
    )
    directory.grant_role(
        admin_ctx,
        role_id=role.id,
        subject_kind="principal",
        subject_id=principal.id,
    )
    assert checker.check(ctx, "orders.approve").kind == "allow"


def test_unknown_permission_is_fault_not_silent_deny(
    directory: AuditedIdentityDirectory,
    checker: RbacPermissionChecker,
    admin_ctx: BrainContext,
) -> None:
    """Scenario 4.3: неизвестное право → fault и при создании роли, и при check."""
    with pytest.raises(FaultError) as create_fault:
        directory.create_role(
            admin_ctx, name="approver", permissions=("orders.aprove",)
        )
    assert create_fault.value.fault.type == "identity.unknown_permission"

    principal = directory.create_principal(admin_ctx, display="Alice")
    with pytest.raises(FaultError) as check_fault:
        checker.check(_ctx_for(principal), "orders.aprove")
    assert check_fault.value.fault.type == "identity.unknown_permission"

    # С зарегистрированным правом обе операции проходят.
    role = directory.create_role(
        admin_ctx, name="approver", permissions=("orders.approve",)
    )
    assert role.permissions == ("orders.approve",)
    assert checker.check(_ctx_for(principal), "orders.approve").kind == "deny"


def test_team_role_applies_to_member_until_leave(
    directory: AuditedIdentityDirectory,
    checker: RbacPermissionChecker,
    admin_ctx: BrainContext,
) -> None:
    """Scenario 4.4: командная роль действует на участника; выход → deny."""
    principal = directory.create_principal(admin_ctx, display="Alice")
    team = directory.create_team(admin_ctx, display="Ops")
    role = directory.create_role(admin_ctx, name="reader", permissions=("orders.read",))
    directory.grant_role(
        admin_ctx, role_id=role.id, subject_kind="team", subject_id=team.id
    )
    membership = directory.add_member(
        admin_ctx, team_id=team.id, principal_id=principal.id
    )
    ctx = _ctx_for(principal)
    assert checker.check(ctx, "orders.read").kind == "allow"

    directory.remove_member(admin_ctx, membership_id=membership.id)
    assert checker.check(ctx, "orders.read").kind == "deny"


def test_revoke_is_immediate_and_audited_with_provenance(
    directory: AuditedIdentityDirectory,
    checker: RbacPermissionChecker,
    audit: InMemoryAuditStore,
    admin_ctx: BrainContext,
) -> None:
    """Scenario 4.5: отзыв виден следующей check; аудит несёт grant и revoke."""
    principal = directory.create_principal(admin_ctx, display="Alice")
    role = directory.create_role(
        admin_ctx, name="approver", permissions=("orders.approve",)
    )
    binding = directory.grant_role(
        admin_ctx,
        role_id=role.id,
        subject_kind="principal",
        subject_id=principal.id,
    )
    ctx = _ctx_for(principal)
    assert checker.check(ctx, "orders.approve").kind == "allow"

    directory.revoke_role(admin_ctx, binding_id=binding.id)
    assert checker.check(ctx, "orders.approve").kind == "deny"

    records = [
        record
        for record in audit.read(TenantScope.for_tenant(TENANT))
        if record.object_type == "identity.role_binding"
        and record.object_id == binding.id
    ]
    assert len(records) == 2
    grant_record, revoke_record = records
    assert grant_record.before is None
    grant_after = grant_record.after
    assert grant_after is not None
    assert "provenance" in grant_after
    revoke_before = revoke_record.before
    assert revoke_before is not None
    assert revoke_before["id"] == binding.id
    revoke_after = revoke_record.after
    assert revoke_after is not None
    assert "provenance" in revoke_after
    for record in records:
        assert record.context.tenant_id == TENANT
        assert record.actor == "svc_identity_admin"
        assert record.result == "success"


def test_unknown_external_subject_then_audited_mapping_resolves(
    directory: AuditedIdentityDirectory,
    checker: RbacPermissionChecker,
    store: InMemoryIdentityStore,
    audit: InMemoryAuditStore,
    admin_ctx: BrainContext,
) -> None:
    """Scenario 4.6: неизвестный external_subject → fault; после маппинга — резолв."""
    resolver = LocalIdentityResolver(store)
    scope = TenantScope.for_tenant(TENANT)
    with pytest.raises(FaultError) as excinfo:
        resolver.resolve(scope, "oidc|alice")
    assert excinfo.value.fault.type == "identity.unknown_principal"

    principal = directory.create_principal(admin_ctx, display="Alice")
    mapping = directory.map_external_subject(
        admin_ctx, external_subject="oidc|alice", principal_id=principal.id
    )
    mapping_records = [
        record
        for record in audit.read(scope)
        if record.object_type == "identity.mapping" and record.object_id == mapping.id
    ]
    assert len(mapping_records) == 1
    mapping_after = mapping_records[0].after
    assert mapping_after is not None
    assert "provenance" in mapping_after

    resolved = resolver.resolve(scope, "oidc|alice")
    assert resolved.id == principal.id

    # Штатные проверки резолвленного принципала работают.
    role = directory.create_role(
        admin_ctx, name="approver", permissions=("orders.approve",)
    )
    directory.grant_role(
        admin_ctx,
        role_id=role.id,
        subject_kind="principal",
        subject_id=resolved.id,
    )
    assert checker.check(_ctx_for(resolved), "orders.approve").kind == "allow"
