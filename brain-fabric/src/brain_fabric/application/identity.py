"""Identity-порты и реализации RBAC (capability identity-rbac, CH-021).

Три порта и их MVP-реализации:

* :class:`PermissionChecker` / :class:`RbacPermissionChecker` — единственный
  способ получить решение о полномочии: deny-by-default, решение выводится
  только из хранимых назначений (прямые роли + роли команд участника).
  Входа, которым вызывающий утверждает полномочие, в контракте не существует
  — ``context.permissions`` не читается по конструкции (dashboard §10).
* :class:`IdentityDirectory` / :class:`AuditedIdentityDirectory` — мутации
  справочника identity; каждая порождает запись аудита CH-003 с полным
  ``BrainContext`` и ``BrainProvenance`` — «тихое» изменение полномочий
  невыразимо.
* :class:`IdentityResolver` / :class:`LocalIdentityResolver` — единственная
  точка входа внешней identity (IdP за портом, design CH-021 п.5); MVP —
  локальный справочник маппингов, живой OIDC/SCIM — follow-up-адаптер.

``identity.unknown_principal`` — единый код «identity-сущность не существует
в скоупе» (MVP): внешний субъект без маппинга, а также ссылка мутации на
несуществующий принципал/команду/роль/назначение/членство.
"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal, Protocol
from uuid import uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.identity import (
    ExternalSubjectMapping,
    Membership,
    Principal,
    Role,
    RoleBinding,
    Team,
)
from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.identity import BindingSubjectKind, PermissionRegistry

type DecisionKind = Literal["allow", "deny"]


class Decision(BaseModel):
    """Решение о полномочии субъекта, вынесенное бэкендом."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: DecisionKind
    principal_id: str = Field(min_length=1)
    permission: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    decided_at: AwareDatetime


class IdentityStore(Protocol):
    """Порт хранилища identity-сущностей (tenant-скоуп каждой операции).

    Семантика скоупа — прецедент CH-002: доступ без скоупа отвергается,
    чужой арендатор — «нет строки», не «доступ запрещён». Эталон — PG под
    FORCE RLS (``infrastructure.postgres_identity``), референс — in-memory
    (``infrastructure.identity_store``).
    """

    def save_principal(
        self, scope: TenantScope | None, principal: Principal
    ) -> Principal:
        """Сохраняет принципала в скоупе его арендатора."""
        ...

    def get_principal(
        self, scope: TenantScope | None, principal_id: str
    ) -> Principal | None:
        """Возвращает принципала скоупа; чужой — «нет строки»."""
        ...

    def save_team(self, scope: TenantScope | None, team: Team) -> Team:
        """Сохраняет команду в скоупе её арендатора."""
        ...

    def get_team(self, scope: TenantScope | None, team_id: str) -> Team | None:
        """Возвращает команду скоупа; чужая — «нет строки»."""
        ...

    def save_role(self, scope: TenantScope | None, role: Role) -> Role:
        """Сохраняет роль в скоупе её арендатора."""
        ...

    def get_role(self, scope: TenantScope | None, role_id: str) -> Role | None:
        """Возвращает роль скоупа; чужая — «нет строки»."""
        ...

    def save_binding(
        self, scope: TenantScope | None, binding: RoleBinding
    ) -> RoleBinding:
        """Сохраняет назначение роли в скоупе его арендатора."""
        ...

    def delete_binding(
        self, scope: TenantScope | None, binding_id: str
    ) -> RoleBinding | None:
        """Удаляет назначение скоупа; отсутствующее/чужое — None."""
        ...

    def bindings_for(
        self,
        scope: TenantScope | None,
        subject_kind: BindingSubjectKind,
        subject_id: str,
    ) -> tuple[RoleBinding, ...]:
        """Возвращает назначения субъекта в скоупе."""
        ...

    def save_membership(
        self, scope: TenantScope | None, membership: Membership
    ) -> Membership:
        """Сохраняет членство в скоупе его арендатора."""
        ...

    def delete_membership(
        self, scope: TenantScope | None, membership_id: str
    ) -> Membership | None:
        """Удаляет членство скоупа; отсутствующее/чужое — None."""
        ...

    def memberships_of(
        self, scope: TenantScope | None, principal_id: str
    ) -> tuple[Membership, ...]:
        """Возвращает членства принципала в скоупе."""
        ...

    def save_mapping(
        self, scope: TenantScope | None, mapping: ExternalSubjectMapping
    ) -> ExternalSubjectMapping:
        """Сохраняет маппинг внешнего субъекта (upsert по external_subject)."""
        ...

    def get_mapping(
        self, scope: TenantScope | None, external_subject: str
    ) -> ExternalSubjectMapping | None:
        """Возвращает маппинг скоупа по внешнему субъекту; чужой — None."""
        ...


class AuditSink(Protocol):
    """Порт приёмника аудита CH-003 (``InMemoryAuditStore``/``PostgresAuditStore``)."""

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Дописывает запись аудита в скоупе её арендатора."""
        ...


class PermissionChecker(Protocol):
    """Порт проверки полномочий: единственный способ получить решение."""

    def check(self, context: BrainContext, permission: str) -> Decision:
        """Выносит решение о полномочии субъекта ``context.actor``."""
        ...


class IdentityDirectory(Protocol):
    """Порт мутаций справочника identity: каждая мутация аудируема."""

    def create_principal(
        self,
        context: BrainContext,
        *,
        display: str,
        external_subject: str | None = None,
    ) -> Principal:
        """Создаёт принципала в скоупе контекста."""
        ...

    def create_team(self, context: BrainContext, *, display: str) -> Team:
        """Создаёт команду в скоупе контекста."""
        ...

    def create_role(
        self, context: BrainContext, *, name: str, permissions: tuple[str, ...]
    ) -> Role:
        """Создаёт роль; права валидируются реестром."""
        ...

    def grant_role(
        self,
        context: BrainContext,
        *,
        role_id: str,
        subject_kind: BindingSubjectKind,
        subject_id: str,
    ) -> RoleBinding:
        """Назначает роль принципалу или команде."""
        ...

    def revoke_role(self, context: BrainContext, *, binding_id: str) -> RoleBinding:
        """Отзывает назначение роли; отзыв виден следующей проверкой."""
        ...

    def add_member(
        self, context: BrainContext, *, team_id: str, principal_id: str
    ) -> Membership:
        """Добавляет принципала в команду."""
        ...

    def remove_member(self, context: BrainContext, *, membership_id: str) -> Membership:
        """Удаляет членство; командные роли перестают действовать."""
        ...

    def map_external_subject(
        self, context: BrainContext, *, external_subject: str, principal_id: str
    ) -> ExternalSubjectMapping:
        """Маппит внешний субъект на принципала (аудируемая операция)."""
        ...


class IdentityResolver(Protocol):
    """Порт резолва внешней identity: external_subject → Principal."""

    def resolve(self, scope: TenantScope | None, external_subject: str) -> Principal:
        """Резолвит внешний субъект в принципала скоупа."""
        ...


class RbacPermissionChecker:
    """Проверка полномочий по хранимым назначениям (deny-by-default).

    Решение выводится только из хранимого состояния: прямые роли субъекта и
    роли команд, в которых он состоит. Декларация полномочий вызывающего
    (``context.permissions``) не читается по конструкции — «фронтенд сказал
    можно» невыразимо. Кэширования решений нет: каждый вызов читает
    хранилище, отзыв виден следующей проверкой (design CH-021 п.4).
    """

    def __init__(self, store: IdentityStore, registry: PermissionRegistry) -> None:
        """Принимает хранилище identity и реестр прав явными зависимостями."""
        self._store = store
        self._registry = registry

    def check(self, context: BrainContext, permission: str) -> Decision:
        """Выносит решение о полномочии субъекта ``context.actor``.

        Deny-by-default: нет назначения — deny, без исключений. Неизвестный
        принципал не имеет назначений и потому получает deny тем же путём.

        Raises:
            FaultError: ``identity.unknown_permission`` — право отсутствует
                в реестре (fault, не тихий deny: опечатка видима).
        """
        self._registry.require(permission)
        scope = TenantScope.from_context(context)
        principal_id = context.actor
        for role_id in self._assigned_role_ids(scope, principal_id):
            role = self._store.get_role(scope, role_id)
            if role is not None and permission in role.permissions:
                return Decision(
                    kind="allow",
                    principal_id=principal_id,
                    permission=permission,
                    reason=f"право {permission!r} назначено ролью {role.name!r}",
                    decided_at=datetime.now(UTC),
                )
        return Decision(
            kind="deny",
            principal_id=principal_id,
            permission=permission,
            reason="назначение отсутствует — deny-by-default",
            decided_at=datetime.now(UTC),
        )

    def _assigned_role_ids(
        self, scope: TenantScope, principal_id: str
    ) -> tuple[str, ...]:
        """Собирает id ролей субъекта: прямые назначения + роли его команд."""
        role_ids = [
            binding.role_id
            for binding in self._store.bindings_for(scope, "principal", principal_id)
        ]
        for membership in self._store.memberships_of(scope, principal_id):
            role_ids.extend(
                binding.role_id
                for binding in self._store.bindings_for(
                    scope, "team", membership.team_id
                )
            )
        return tuple(role_ids)


class AuditedIdentityDirectory:
    """Справочник identity: каждая мутация порождает запись аудита CH-003.

    Запись аудита несёт полный ``BrainContext`` (кто/когда/в каком скоупе)
    и ``BrainProvenance`` мутации в ``after['provenance']``; снимки сущности
    — в ``before``/``after``. Ссылки мутаций валидируются: несуществующая в
    скоупе сущность → ``identity.unknown_principal``.
    """

    def __init__(
        self,
        store: IdentityStore,
        audit: AuditSink,
        registry: PermissionRegistry,
    ) -> None:
        """Принимает хранилище, приёмник аудита и реестр прав явно."""
        self._store = store
        self._audit = audit
        self._registry = registry

    def create_principal(
        self,
        context: BrainContext,
        *,
        display: str,
        external_subject: str | None = None,
    ) -> Principal:
        """Создаёт принципала в скоупе контекста (с аудитом)."""
        scope = TenantScope.from_context(context)
        principal = self._store.save_principal(
            scope,
            Principal(
                id=f"prn_{uuid4().hex}",
                tenant_id=scope.tenant_id,
                display=display,
                external_subject=external_subject,
            ),
        )
        self._record(
            context,
            object_type="identity.principal",
            object_id=principal.id,
            before=None,
            entity=principal.model_dump(mode="json"),
        )
        return principal

    def create_team(self, context: BrainContext, *, display: str) -> Team:
        """Создаёт команду в скоупе контекста (с аудитом)."""
        scope = TenantScope.from_context(context)
        team = self._store.save_team(
            scope,
            Team(id=f"team_{uuid4().hex}", tenant_id=scope.tenant_id, display=display),
        )
        self._record(
            context,
            object_type="identity.team",
            object_id=team.id,
            before=None,
            entity=team.model_dump(mode="json"),
        )
        return team

    def create_role(
        self, context: BrainContext, *, name: str, permissions: tuple[str, ...]
    ) -> Role:
        """Создаёт роль; каждое право обязано существовать в реестре.

        Raises:
            FaultError: ``identity.unknown_permission`` — право отсутствует
                в реестре (опечатка не становится тихой дырой).
        """
        for permission in permissions:
            self._registry.require(permission)
        scope = TenantScope.from_context(context)
        role = self._store.save_role(
            scope,
            Role(
                id=f"role_{uuid4().hex}",
                tenant_id=scope.tenant_id,
                name=name,
                permissions=permissions,
            ),
        )
        self._record(
            context,
            object_type="identity.role",
            object_id=role.id,
            before=None,
            entity=role.model_dump(mode="json"),
        )
        return role

    def grant_role(
        self,
        context: BrainContext,
        *,
        role_id: str,
        subject_kind: BindingSubjectKind,
        subject_id: str,
    ) -> RoleBinding:
        """Назначает роль принципалу или команде (с аудитом).

        Raises:
            FaultError: ``identity.unknown_principal`` — роль либо субъект
                не существуют в скоупе.
        """
        scope = TenantScope.from_context(context)
        if self._store.get_role(scope, role_id) is None:
            raise_fault(
                "identity.unknown_principal",
                f"роль {role_id!r} не существует в скоупе — назначение невозможно",
            )
        self._require_subject(scope, subject_kind, subject_id)
        binding = self._store.save_binding(
            scope,
            RoleBinding(
                id=f"bind_{uuid4().hex}",
                tenant_id=scope.tenant_id,
                role_id=role_id,
                subject_kind=subject_kind,
                subject_id=subject_id,
            ),
        )
        self._record(
            context,
            object_type="identity.role_binding",
            object_id=binding.id,
            before=None,
            entity=binding.model_dump(mode="json"),
        )
        return binding

    def revoke_role(self, context: BrainContext, *, binding_id: str) -> RoleBinding:
        """Отзывает назначение роли; следующая проверка видит отзыв.

        Raises:
            FaultError: ``identity.unknown_principal`` — назначение не
                существует в скоупе (тихого отзыва «ничего» не бывает).
        """
        scope = TenantScope.from_context(context)
        binding = self._store.delete_binding(scope, binding_id)
        if binding is None:
            raise_fault(
                "identity.unknown_principal",
                f"назначение {binding_id!r} не существует в скоупе — отзыв невозможен",
            )
        self._record(
            context,
            object_type="identity.role_binding",
            object_id=binding.id,
            before=binding.model_dump(mode="json"),
            entity=None,
        )
        return binding

    def add_member(
        self, context: BrainContext, *, team_id: str, principal_id: str
    ) -> Membership:
        """Добавляет принципала в команду (с аудитом).

        Raises:
            FaultError: ``identity.unknown_principal`` — команда либо
                принципал не существуют в скоупе.
        """
        scope = TenantScope.from_context(context)
        if self._store.get_team(scope, team_id) is None:
            raise_fault(
                "identity.unknown_principal",
                f"команда {team_id!r} не существует в скоупе",
            )
        self._require_principal(scope, principal_id)
        membership = self._store.save_membership(
            scope,
            Membership(
                id=f"mem_{uuid4().hex}",
                tenant_id=scope.tenant_id,
                team_id=team_id,
                principal_id=principal_id,
            ),
        )
        self._record(
            context,
            object_type="identity.membership",
            object_id=membership.id,
            before=None,
            entity=membership.model_dump(mode="json"),
        )
        return membership

    def remove_member(self, context: BrainContext, *, membership_id: str) -> Membership:
        """Удаляет членство; командные роли прекращают действовать немедленно.

        Raises:
            FaultError: ``identity.unknown_principal`` — членство не
                существует в скоупе.
        """
        scope = TenantScope.from_context(context)
        membership = self._store.delete_membership(scope, membership_id)
        if membership is None:
            raise_fault(
                "identity.unknown_principal",
                f"членство {membership_id!r} не существует в скоупе — выход невозможен",
            )
        self._record(
            context,
            object_type="identity.membership",
            object_id=membership.id,
            before=membership.model_dump(mode="json"),
            entity=None,
        )
        return membership

    def map_external_subject(
        self, context: BrainContext, *, external_subject: str, principal_id: str
    ) -> ExternalSubjectMapping:
        """Маппит внешний субъект IdP на принципала (аудируемая операция).

        Маппинг несёт провенанс: кто и на основании чего связал внешнюю
        identity с принципалом. Повторный маппинг того же субъекта —
        перезапись с прежним маппингом в ``before`` аудита.

        Raises:
            FaultError: ``identity.unknown_principal`` — принципал не
                существует в скоупе.
        """
        scope = TenantScope.from_context(context)
        self._require_principal(scope, principal_id)
        previous = self._store.get_mapping(scope, external_subject)
        mapping = self._store.save_mapping(
            scope,
            ExternalSubjectMapping(
                id=f"map_{uuid4().hex}",
                tenant_id=scope.tenant_id,
                external_subject=external_subject,
                principal_id=principal_id,
                provenance=self._provenance(context, external_subject),
            ),
        )
        self._record(
            context,
            object_type="identity.mapping",
            object_id=mapping.id,
            before=(previous.model_dump(mode="json") if previous is not None else None),
            entity=mapping.model_dump(mode="json"),
        )
        return mapping

    def _require_principal(self, scope: TenantScope, principal_id: str) -> Principal:
        """Возвращает принципала скоупа или отвергает ссылку на чужого/нет.

        Raises:
            FaultError: ``identity.unknown_principal``.
        """
        principal = self._store.get_principal(scope, principal_id)
        if principal is None:
            raise_fault(
                "identity.unknown_principal",
                f"принципал {principal_id!r} не существует в скоупе",
            )
        return principal

    def _require_subject(
        self, scope: TenantScope, subject_kind: BindingSubjectKind, subject_id: str
    ) -> None:
        """Проверяет существование субъекта назначения в скоупе.

        Raises:
            FaultError: ``identity.unknown_principal``.
        """
        if subject_kind == "principal":
            self._require_principal(scope, subject_id)
            return
        if self._store.get_team(scope, subject_id) is None:
            raise_fault(
                "identity.unknown_principal",
                f"команда {subject_id!r} не существует в скоупе",
            )

    def _provenance(self, context: BrainContext, object_id: str) -> BrainProvenance:
        """Строит провенанс мутации справочника identity."""
        return BrainProvenance(
            source=f"identity.directory:{context.tenant_id}",
            producer="brain_fabric.identity_directory",
            inputs=(object_id,),
            created_at=datetime.now(UTC),
        )

    def _record(
        self,
        context: BrainContext,
        *,
        object_type: str,
        object_id: str,
        before: dict[str, object] | None,
        entity: dict[str, object] | None,
    ) -> None:
        """Дописывает запись аудита мутации: контекст + провенанс + снимки."""
        provenance = self._provenance(context, object_id)
        after: dict[str, object] = {"provenance": provenance.model_dump(mode="json")}
        if entity is not None:
            after["entity"] = entity
        self._audit.append(
            TenantScope.from_context(context),
            AuditRecord(
                id=f"aud_{uuid4().hex}",
                context=context,
                actor=context.actor,
                object_type=object_type,
                object_id=object_id,
                before=before,
                after=after,
                result="success",
                recorded_at=datetime.now(UTC),
            ),
        )


class LocalIdentityResolver:
    """MVP-резолвер внешней identity по локальному справочнику маппингов.

    Живой OIDC/SCIM — follow-up-адаптер за тем же портом
    :class:`IdentityResolver`. Неизвестный external_subject не резолвится и
    не становится принципалом молча — как следствие, все его проверки deny.
    """

    def __init__(self, store: IdentityStore) -> None:
        """Принимает хранилище identity явной зависимостью."""
        self._store = store

    def resolve(self, scope: TenantScope | None, external_subject: str) -> Principal:
        """Резолвит внешний субъект в принципала скоупа.

        Raises:
            FaultError: ``identity.unknown_principal`` — маппинг отсутствует
                либо указывает на несуществующего принципала.
        """
        mapping = self._store.get_mapping(scope, external_subject)
        if mapping is None:
            raise_fault(
                "identity.unknown_principal",
                f"внешний субъект {external_subject!r} не замаплен на принципала",
            )
        principal = self._store.get_principal(scope, mapping.principal_id)
        if principal is None:
            raise_fault(
                "identity.unknown_principal",
                f"маппинг {mapping.id!r} указывает на несуществующего"
                f" принципала {mapping.principal_id!r}",
            )
        return principal
