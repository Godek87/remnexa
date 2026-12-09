"""Эталонное PG-хранилище identity под FORCE RLS (CH-021).

Принуждение границы арендатора — в СУБД (прецедент CH-002,
``postgres_scope``): каждая таблица под ``FORCE ROW LEVEL SECURITY`` с
политикой по ``current_setting('app.tenant_id')``; соединения выдаёт
``ScopedPostgres`` — без скоупа соединения не существует; роль приложения
``brain_app`` без SUPERUSER/BYPASSRLS (``verify_role_discipline``). Чужой
арендатор — «нет строки», не «доступ запрещён». DELETE выдан роли только на
назначения и членства (отзыв/выход); остальные таблицы — SELECT/INSERT
(+UPDATE для upsert-паритета с in-memory референсом).
"""

from typing import TYPE_CHECKING

from psycopg.types.json import Jsonb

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
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from brain_fabric.domain.identity import BindingSubjectKind
    from brain_fabric.domain.scope import TenantScope

IDENTITY_SCHEMA_SQL = """
DROP TABLE IF EXISTS identity_mappings;
DROP TABLE IF EXISTS identity_memberships;
DROP TABLE IF EXISTS identity_role_bindings;
DROP TABLE IF EXISTS identity_roles;
DROP TABLE IF EXISTS identity_teams;
DROP TABLE IF EXISTS identity_principals;
CREATE TABLE identity_principals (
    tenant_id text NOT NULL,
    id text NOT NULL,
    display text NOT NULL,
    external_subject text,
    PRIMARY KEY (tenant_id, id)
);
CREATE TABLE identity_teams (
    tenant_id text NOT NULL,
    id text NOT NULL,
    display text NOT NULL,
    PRIMARY KEY (tenant_id, id)
);
CREATE TABLE identity_roles (
    tenant_id text NOT NULL,
    id text NOT NULL,
    name text NOT NULL,
    permissions jsonb NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (tenant_id, id)
);
CREATE TABLE identity_role_bindings (
    tenant_id text NOT NULL,
    id text NOT NULL,
    role_id text NOT NULL,
    subject_kind text NOT NULL CHECK (subject_kind IN ('principal', 'team')),
    subject_id text NOT NULL,
    PRIMARY KEY (tenant_id, id)
);
CREATE INDEX ON identity_role_bindings (tenant_id, subject_kind, subject_id);
CREATE TABLE identity_memberships (
    tenant_id text NOT NULL,
    id text NOT NULL,
    team_id text NOT NULL,
    principal_id text NOT NULL,
    PRIMARY KEY (tenant_id, id)
);
CREATE INDEX ON identity_memberships (tenant_id, principal_id);
CREATE TABLE identity_mappings (
    tenant_id text NOT NULL,
    id text NOT NULL,
    external_subject text NOT NULL,
    principal_id text NOT NULL,
    provenance jsonb NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CONSTRAINT identity_mappings_subject UNIQUE (tenant_id, external_subject)
);
ALTER TABLE identity_principals ENABLE ROW LEVEL SECURITY;
ALTER TABLE identity_principals FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON identity_principals
    USING (tenant_id = current_setting('app.tenant_id', true));
ALTER TABLE identity_teams ENABLE ROW LEVEL SECURITY;
ALTER TABLE identity_teams FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON identity_teams
    USING (tenant_id = current_setting('app.tenant_id', true));
ALTER TABLE identity_roles ENABLE ROW LEVEL SECURITY;
ALTER TABLE identity_roles FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON identity_roles
    USING (tenant_id = current_setting('app.tenant_id', true));
ALTER TABLE identity_role_bindings ENABLE ROW LEVEL SECURITY;
ALTER TABLE identity_role_bindings FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON identity_role_bindings
    USING (tenant_id = current_setting('app.tenant_id', true));
ALTER TABLE identity_memberships ENABLE ROW LEVEL SECURITY;
ALTER TABLE identity_memberships FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON identity_memberships
    USING (tenant_id = current_setting('app.tenant_id', true));
ALTER TABLE identity_mappings ENABLE ROW LEVEL SECURITY;
ALTER TABLE identity_mappings FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON identity_mappings
    USING (tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT, UPDATE ON identity_principals TO brain_app;
GRANT SELECT, INSERT, UPDATE ON identity_teams TO brain_app;
GRANT SELECT, INSERT, UPDATE ON identity_roles TO brain_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON identity_role_bindings TO brain_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON identity_memberships TO brain_app;
GRANT SELECT, INSERT, UPDATE ON identity_mappings TO brain_app;
"""

_SAVE_PRINCIPAL_SQL = (
    "INSERT INTO identity_principals (tenant_id, id, display, external_subject)"
    " VALUES (%s, %s, %s, %s)"
    " ON CONFLICT (tenant_id, id) DO UPDATE"
    " SET display = EXCLUDED.display,"
    " external_subject = EXCLUDED.external_subject"
)
_GET_PRINCIPAL_SQL = (
    "SELECT tenant_id, id, display, external_subject"
    " FROM identity_principals WHERE id = %s"
)
_SAVE_TEAM_SQL = (
    "INSERT INTO identity_teams (tenant_id, id, display) VALUES (%s, %s, %s)"
    " ON CONFLICT (tenant_id, id) DO UPDATE SET display = EXCLUDED.display"
)
_GET_TEAM_SQL = "SELECT tenant_id, id, display FROM identity_teams WHERE id = %s"
_SAVE_ROLE_SQL = (
    "INSERT INTO identity_roles (tenant_id, id, name, permissions)"
    " VALUES (%s, %s, %s, %s)"
    " ON CONFLICT (tenant_id, id) DO UPDATE"
    " SET name = EXCLUDED.name, permissions = EXCLUDED.permissions"
)
_GET_ROLE_SQL = (
    "SELECT tenant_id, id, name, permissions FROM identity_roles WHERE id = %s"
)
_SAVE_BINDING_SQL = (
    "INSERT INTO identity_role_bindings"
    " (tenant_id, id, role_id, subject_kind, subject_id)"
    " VALUES (%s, %s, %s, %s, %s)"
    " ON CONFLICT (tenant_id, id) DO UPDATE"
    " SET role_id = EXCLUDED.role_id, subject_kind = EXCLUDED.subject_kind,"
    " subject_id = EXCLUDED.subject_id"
)
_DELETE_BINDING_SQL = (
    "DELETE FROM identity_role_bindings WHERE id = %s"
    " RETURNING tenant_id, id, role_id, subject_kind, subject_id"
)
_BINDINGS_FOR_SQL = (
    "SELECT tenant_id, id, role_id, subject_kind, subject_id"
    " FROM identity_role_bindings"
    " WHERE subject_kind = %s AND subject_id = %s ORDER BY id"
)
_SAVE_MEMBERSHIP_SQL = (
    "INSERT INTO identity_memberships (tenant_id, id, team_id, principal_id)"
    " VALUES (%s, %s, %s, %s)"
    " ON CONFLICT (tenant_id, id) DO UPDATE"
    " SET team_id = EXCLUDED.team_id, principal_id = EXCLUDED.principal_id"
)
_DELETE_MEMBERSHIP_SQL = (
    "DELETE FROM identity_memberships WHERE id = %s"
    " RETURNING tenant_id, id, team_id, principal_id"
)
_MEMBERSHIPS_OF_SQL = (
    "SELECT tenant_id, id, team_id, principal_id FROM identity_memberships"
    " WHERE principal_id = %s ORDER BY id"
)
_SAVE_MAPPING_SQL = (
    "INSERT INTO identity_mappings"
    " (tenant_id, id, external_subject, principal_id, provenance)"
    " VALUES (%s, %s, %s, %s, %s)"
    " ON CONFLICT ON CONSTRAINT identity_mappings_subject DO UPDATE"
    " SET id = EXCLUDED.id, principal_id = EXCLUDED.principal_id,"
    " provenance = EXCLUDED.provenance"
)
_GET_MAPPING_SQL = (
    "SELECT tenant_id, id, external_subject, principal_id, provenance"
    " FROM identity_mappings WHERE external_subject = %s"
)


class PostgresIdentityStore:
    """Хранилище identity поверх RLS-соединений ``ScopedPostgres``.

    Арендатор записи обязан совпадать со скоупом уже на границе адаптера
    (``scope.escalation_denied``); строку чужого арендатора СУБД всё равно
    отвергла бы политикой RLS — проверка адаптера делает отказ структурным
    fault'ом, а не ошибкой драйвера (прецедент ``postgres_audit``).
    """

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (без BYPASSRLS) явной зависимостью."""
        self._scoped = ScopedPostgres(dsn)

    def save_principal(
        self, scope: TenantScope | None, principal: Principal
    ) -> Principal:
        """Сохраняет принципала в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = self._same_tenant(scope, principal.tenant_id)
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _SAVE_PRINCIPAL_SQL,
                (
                    principal.tenant_id,
                    principal.id,
                    principal.display,
                    principal.external_subject,
                ),
            )
        return principal

    def get_principal(
        self, scope: TenantScope | None, principal_id: str
    ) -> Principal | None:
        """Возвращает принципала скоупа; чужой — «нет строки» (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            row = conn.execute(_GET_PRINCIPAL_SQL, (principal_id,)).fetchone()
        if row is None:
            return None
        return Principal(
            tenant_id=row[0], id=row[1], display=row[2], external_subject=row[3]
        )

    def save_team(self, scope: TenantScope | None, team: Team) -> Team:
        """Сохраняет команду в скоупе её арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = self._same_tenant(scope, team.tenant_id)
        with self._scoped.connection(checked) as conn:
            conn.execute(_SAVE_TEAM_SQL, (team.tenant_id, team.id, team.display))
        return team

    def get_team(self, scope: TenantScope | None, team_id: str) -> Team | None:
        """Возвращает команду скоупа; чужая — «нет строки» (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            row = conn.execute(_GET_TEAM_SQL, (team_id,)).fetchone()
        if row is None:
            return None
        return Team(tenant_id=row[0], id=row[1], display=row[2])

    def save_role(self, scope: TenantScope | None, role: Role) -> Role:
        """Сохраняет роль в скоупе её арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = self._same_tenant(scope, role.tenant_id)
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _SAVE_ROLE_SQL,
                (role.tenant_id, role.id, role.name, Jsonb(list(role.permissions))),
            )
        return role

    def get_role(self, scope: TenantScope | None, role_id: str) -> Role | None:
        """Возвращает роль скоупа; чужая — «нет строки» (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            row = conn.execute(_GET_ROLE_SQL, (role_id,)).fetchone()
        if row is None:
            return None
        return Role(tenant_id=row[0], id=row[1], name=row[2], permissions=tuple(row[3]))

    def save_binding(
        self, scope: TenantScope | None, binding: RoleBinding
    ) -> RoleBinding:
        """Сохраняет назначение роли в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = self._same_tenant(scope, binding.tenant_id)
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _SAVE_BINDING_SQL,
                (
                    binding.tenant_id,
                    binding.id,
                    binding.role_id,
                    binding.subject_kind,
                    binding.subject_id,
                ),
            )
        return binding

    def delete_binding(
        self, scope: TenantScope | None, binding_id: str
    ) -> RoleBinding | None:
        """Удаляет назначение скоупа; отсутствующее/чужое — None (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            row = conn.execute(_DELETE_BINDING_SQL, (binding_id,)).fetchone()
        if row is None:
            return None
        return self._binding_from_row(row)

    def bindings_for(
        self,
        scope: TenantScope | None,
        subject_kind: BindingSubjectKind,
        subject_id: str,
    ) -> tuple[RoleBinding, ...]:
        """Возвращает назначения субъекта в скоупе (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            rows = conn.execute(
                _BINDINGS_FOR_SQL, (subject_kind, subject_id)
            ).fetchall()
        return tuple(self._binding_from_row(row) for row in rows)

    def save_membership(
        self, scope: TenantScope | None, membership: Membership
    ) -> Membership:
        """Сохраняет членство в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = self._same_tenant(scope, membership.tenant_id)
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _SAVE_MEMBERSHIP_SQL,
                (
                    membership.tenant_id,
                    membership.id,
                    membership.team_id,
                    membership.principal_id,
                ),
            )
        return membership

    def delete_membership(
        self, scope: TenantScope | None, membership_id: str
    ) -> Membership | None:
        """Удаляет членство скоупа; отсутствующее/чужое — None (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            row = conn.execute(_DELETE_MEMBERSHIP_SQL, (membership_id,)).fetchone()
        if row is None:
            return None
        return Membership(
            tenant_id=row[0], id=row[1], team_id=row[2], principal_id=row[3]
        )

    def memberships_of(
        self, scope: TenantScope | None, principal_id: str
    ) -> tuple[Membership, ...]:
        """Возвращает членства принципала в скоупе (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            rows = conn.execute(_MEMBERSHIPS_OF_SQL, (principal_id,)).fetchall()
        return tuple(
            Membership(tenant_id=row[0], id=row[1], team_id=row[2], principal_id=row[3])
            for row in rows
        )

    def save_mapping(
        self, scope: TenantScope | None, mapping: ExternalSubjectMapping
    ) -> ExternalSubjectMapping:
        """Сохраняет маппинг (upsert по external_subject в скоупе).

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = self._same_tenant(scope, mapping.tenant_id)
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _SAVE_MAPPING_SQL,
                (
                    mapping.tenant_id,
                    mapping.id,
                    mapping.external_subject,
                    mapping.principal_id,
                    Jsonb(mapping.provenance.model_dump(mode="json")),
                ),
            )
        return mapping

    def get_mapping(
        self, scope: TenantScope | None, external_subject: str
    ) -> ExternalSubjectMapping | None:
        """Возвращает маппинг скоупа по внешнему субъекту; чужой — None (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            row = conn.execute(_GET_MAPPING_SQL, (external_subject,)).fetchone()
        if row is None:
            return None
        return ExternalSubjectMapping(
            tenant_id=row[0],
            id=row[1],
            external_subject=row[2],
            principal_id=row[3],
            provenance=BrainProvenance.model_validate(row[4]),
        )

    def _same_tenant(self, scope: TenantScope | None, tenant_id: str) -> TenantScope:
        """Возвращает скоуп, совпадающий с арендатором записи.

        Raises:
            FaultError: ``scope.missing_tenant`` / ``scope.escalation_denied``.
        """
        checked = require_scope(scope)
        if tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"запись арендатора {tenant_id!r} в скоупе {checked.tenant_id!r}",
            )
        return checked

    @staticmethod
    def _binding_from_row(
        row: tuple[str, str, str, BindingSubjectKind, str],
    ) -> RoleBinding:
        """Строит назначение роли из строки таблицы."""
        return RoleBinding(
            tenant_id=row[0],
            id=row[1],
            role_id=row[2],
            subject_kind=row[3],
            subject_id=row[4],
        )
