"""Референс хранилища identity (CH-021, in-memory).

Семантика — та же, что у эталонного PG-store под FORCE RLS
(``postgres_identity``): ни одна операция не работает без ``TenantScope``,
сущность чужого арендатора неотличима от несуществующей («нет строки»),
запись чужого арендатора отвергается. Ключи включают арендатора — коллизии
id между арендаторами невозможны по конструкции.
"""

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from brain_fabric.domain.identity import (
        BindingSubjectKind,
        ExternalSubjectMapping,
        Membership,
        Principal,
        Role,
        RoleBinding,
        Team,
    )
    from brain_fabric.domain.scope import TenantScope


def _require_same_tenant(scope: TenantScope | None, tenant_id: str) -> TenantScope:
    """Возвращает скоуп, совпадающий с арендатором записи.

    Raises:
        FaultError: ``scope.missing_tenant`` — доступ без скоупа;
            ``scope.escalation_denied`` — арендатор записи не совпадает
            со скоупом.
    """
    checked = require_scope(scope)
    if tenant_id != checked.tenant_id:
        raise_fault(
            "scope.escalation_denied",
            f"запись арендатора {tenant_id!r} в скоупе {checked.tenant_id!r}",
        )
    return checked


class InMemoryIdentityStore:
    """In-memory хранилище identity: каждая операция требует скоуп."""

    def __init__(self) -> None:
        """Создаёт пустое хранилище."""
        self._principals: dict[tuple[str, str], Principal] = {}
        self._teams: dict[tuple[str, str], Team] = {}
        self._roles: dict[tuple[str, str], Role] = {}
        self._bindings: dict[tuple[str, str], RoleBinding] = {}
        self._memberships: dict[tuple[str, str], Membership] = {}
        self._mappings: dict[tuple[str, str], ExternalSubjectMapping] = {}

    def save_principal(
        self, scope: TenantScope | None, principal: Principal
    ) -> Principal:
        """Сохраняет принципала в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = _require_same_tenant(scope, principal.tenant_id)
        self._principals[checked.tenant_id, principal.id] = principal
        return principal

    def get_principal(
        self, scope: TenantScope | None, principal_id: str
    ) -> Principal | None:
        """Возвращает принципала скоупа; чужой — «нет строки».

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return self._principals.get((checked.tenant_id, principal_id))

    def save_team(self, scope: TenantScope | None, team: Team) -> Team:
        """Сохраняет команду в скоупе её арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = _require_same_tenant(scope, team.tenant_id)
        self._teams[checked.tenant_id, team.id] = team
        return team

    def get_team(self, scope: TenantScope | None, team_id: str) -> Team | None:
        """Возвращает команду скоупа; чужая — «нет строки».

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return self._teams.get((checked.tenant_id, team_id))

    def save_role(self, scope: TenantScope | None, role: Role) -> Role:
        """Сохраняет роль в скоупе её арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = _require_same_tenant(scope, role.tenant_id)
        self._roles[checked.tenant_id, role.id] = role
        return role

    def get_role(self, scope: TenantScope | None, role_id: str) -> Role | None:
        """Возвращает роль скоупа; чужая — «нет строки».

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return self._roles.get((checked.tenant_id, role_id))

    def save_binding(
        self, scope: TenantScope | None, binding: RoleBinding
    ) -> RoleBinding:
        """Сохраняет назначение роли в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = _require_same_tenant(scope, binding.tenant_id)
        self._bindings[checked.tenant_id, binding.id] = binding
        return binding

    def delete_binding(
        self, scope: TenantScope | None, binding_id: str
    ) -> RoleBinding | None:
        """Удаляет назначение скоупа; отсутствующее/чужое — None.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return self._bindings.pop((checked.tenant_id, binding_id), None)

    def bindings_for(
        self,
        scope: TenantScope | None,
        subject_kind: BindingSubjectKind,
        subject_id: str,
    ) -> tuple[RoleBinding, ...]:
        """Возвращает назначения субъекта в скоупе.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return tuple(
            binding
            for (tenant_id, _), binding in self._bindings.items()
            if tenant_id == checked.tenant_id
            and binding.subject_kind == subject_kind
            and binding.subject_id == subject_id
        )

    def save_membership(
        self, scope: TenantScope | None, membership: Membership
    ) -> Membership:
        """Сохраняет членство в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = _require_same_tenant(scope, membership.tenant_id)
        self._memberships[checked.tenant_id, membership.id] = membership
        return membership

    def delete_membership(
        self, scope: TenantScope | None, membership_id: str
    ) -> Membership | None:
        """Удаляет членство скоупа; отсутствующее/чужое — None.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return self._memberships.pop((checked.tenant_id, membership_id), None)

    def memberships_of(
        self, scope: TenantScope | None, principal_id: str
    ) -> tuple[Membership, ...]:
        """Возвращает членства принципала в скоупе.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return tuple(
            membership
            for (tenant_id, _), membership in self._memberships.items()
            if tenant_id == checked.tenant_id
            and membership.principal_id == principal_id
        )

    def save_mapping(
        self, scope: TenantScope | None, mapping: ExternalSubjectMapping
    ) -> ExternalSubjectMapping:
        """Сохраняет маппинг (upsert по external_subject в скоупе).

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = _require_same_tenant(scope, mapping.tenant_id)
        self._mappings[checked.tenant_id, mapping.external_subject] = mapping
        return mapping

    def get_mapping(
        self, scope: TenantScope | None, external_subject: str
    ) -> ExternalSubjectMapping | None:
        """Возвращает маппинг скоупа по внешнему субъекту; чужой — None.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return self._mappings.get((checked.tenant_id, external_subject))
