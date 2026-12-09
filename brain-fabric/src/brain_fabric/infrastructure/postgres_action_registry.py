"""PostgreSQL ActionStore: tenant RLS, immutable версии и атомарный аудит."""

from contextlib import contextmanager
from typing import TYPE_CHECKING

from pydantic import ValidationError

from brain_fabric.domain.action import ActionDefinition, ActionReference
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import FaultError, new_fault, raise_fault
from brain_fabric.infrastructure.action_registry_schema import checked_action_schema
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from collections.abc import Iterator

    import psycopg

    from brain_fabric.domain.scope import TenantScope


class PostgresActionStore:
    """Append-only адаптер с собственной PG-схемой и проверкой роли на старте."""

    def __init__(self, dsn: str, *, schema: str = "brain_actions") -> None:
        """Принимает доверенный DSN роли приложения; миграции здесь не выполняет."""
        try:
            import psycopg
            from psycopg import sql
            from psycopg.conninfo import make_conninfo
            from psycopg.types.json import Jsonb

            from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
        except ImportError as exc:
            raise FaultError(
                new_fault(
                    "action.extra_missing", "установите brain-fabric[action-postgres]"
                )
            ) from exc
        self._pg = psycopg
        self._sql = sql
        self._jsonb = Jsonb
        bounded_dsn = make_conninfo(dsn, connect_timeout=5)
        self._scoped = ScopedPostgres(bounded_dsn)
        self._definitions = sql.Identifier(checked_action_schema(schema), "definitions")
        self._audit = sql.Identifier(schema, "publication_audit")
        try:
            self._scoped.verify_role_discipline()
            with psycopg.connect(bounded_dsn) as connection:
                connection.execute("SET LOCAL statement_timeout = '5s'")
                rows = connection.execute(
                    "SELECT c.relrowsecurity, c.relforcerowsecurity, "
                    "pg_has_role(current_user,c.relowner,'MEMBER') OR "
                    "pg_has_role(current_user,n.nspowner,'MEMBER') "
                    "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                    "WHERE n.nspname=%s AND "
                    "c.relname IN ('definitions','publication_audit')",
                    (schema,),
                ).fetchall()
                if len(rows) != 2:
                    raise_fault(
                        "action.unavailable", "миграция каталога не установлена"
                    )
                if any(not row[0] or not row[1] or row[2] for row in rows):
                    raise_fault(
                        "scope.escalation_denied", "роль/таблицы допускают обход RLS"
                    )
        except psycopg.Error as exc:
            raise FaultError(new_fault("action.unavailable", "PG недоступен")) from exc

    def publish(
        self, scope: TenantScope, definition: ActionDefinition, audit: AuditRecord
    ) -> ActionDefinition:
        """Вставляет версию и аудит атомарно; одинаковый повтор не добавляет аудит."""
        checked = require_scope(scope)
        if (
            definition.tenant_id != checked.tenant_id
            or audit.context.tenant_id != checked.tenant_id
        ):
            raise_fault("scope.escalation_denied", "tenant публикации не совпадает")
        snapshot = ActionDefinition.model_validate_json(definition.model_dump_json())
        audit = AuditRecord.model_validate_json(audit.model_dump_json())
        if (
            audit.actor != audit.context.actor
            or audit.object_type != "action.definition"
            or audit.object_id != f"{snapshot.id}:{snapshot.version}"
            or audit.result != "success"
            or audit.before is not None
            or audit.after != snapshot.model_dump(mode="json")
        ):
            raise_fault("action.invalid_input", "audit не соответствует определению")
        compensation = snapshot.compensation
        with self._connection(checked) as connection:
            inserted = connection.execute(
                self._sql.SQL("""
                INSERT INTO {} (tenant_id, id, version, body,
                    compensation_id, compensation_version)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, id, version) DO NOTHING RETURNING body
            """).format(self._definitions),
                (
                    checked.tenant_id,
                    snapshot.id,
                    snapshot.version,
                    self._jsonb(snapshot.model_dump(mode="json")),
                    compensation.id if compensation else None,
                    compensation.version if compensation else None,
                ),
            ).fetchone()
            if inserted is None:
                existing = self._get(connection, snapshot.reference)
                if existing != snapshot:
                    raise_fault(
                        "action.conflict", "версия уже имеет другое определение"
                    )
                return snapshot
            connection.execute(
                self._sql.SQL("""
                INSERT INTO {} (tenant_id, action_id, action_version, record)
                VALUES (%s, %s, %s, %s)
            """).format(self._audit),
                (
                    checked.tenant_id,
                    snapshot.id,
                    snapshot.version,
                    self._jsonb(audit.model_dump(mode="json")),
                ),
            )
        return snapshot

    def get(
        self, scope: TenantScope | None, reference: ActionReference
    ) -> ActionDefinition | None:
        """Читает точную версию, чужая/отсутствующая даёт None."""
        with self._connection(scope) as connection:
            return self._get(connection, reference)

    def list(
        self,
        scope: TenantScope | None,
        *,
        after: ActionReference | None = None,
        limit: int = 100,
    ) -> tuple[ActionDefinition, ...]:
        """Возвращает страницу версий в порядке id/version без latest-алиаса."""
        if isinstance(limit, bool) or not 1 <= limit <= 100:
            raise_fault("action.invalid_input", "limit должен быть от 1 до 100")
        with self._connection(scope) as connection:
            rows = connection.execute(
                self._sql.SQL("""
                SELECT body::text FROM {} WHERE (id, version) > (%s, %s)
                ORDER BY id, version LIMIT %s
            """).format(self._definitions),
                (
                    after.id if after else "",
                    after.version if after else 0,
                    limit,
                ),
            ).fetchall()
            return tuple(ActionDefinition.model_validate_json(row[0]) for row in rows)

    def audit_records(
        self, scope: TenantScope | None, reference: ActionReference
    ) -> tuple[AuditRecord, ...]:
        """Читает атомарный аудит публикации версии с тем же tenant RLS."""
        with self._connection(scope) as connection:
            rows = connection.execute(
                self._sql.SQL("""
                SELECT record FROM {} WHERE action_id = %s AND action_version = %s
            """).format(self._audit),
                (reference.id, reference.version),
            ).fetchall()
            return tuple(AuditRecord.model_validate(row[0]) for row in rows)

    def _get(
        self, connection: psycopg.Connection, reference: ActionReference
    ) -> ActionDefinition | None:
        """Читает на уже открытой транзакции, включая путь conflict recovery."""
        row = connection.execute(
            self._sql.SQL("""
            SELECT body::text FROM {} WHERE id = %s AND version = %s
        """).format(self._definitions),
            (reference.id, reference.version),
        ).fetchone()
        return None if row is None else ActionDefinition.model_validate_json(row[0])

    @contextmanager
    def _connection(self, scope: TenantScope | None) -> Iterator[psycopg.Connection]:
        """Переводит ошибки драйвера/хранимого payload в структурный отказ."""
        try:
            with self._scoped.connection(scope) as connection:
                connection.execute("SET LOCAL statement_timeout = '5s'")
                connection.execute("SET LOCAL lock_timeout = '2s'")
                yield connection
        except (self._pg.Error, ValidationError) as exc:
            raise FaultError(
                new_fault("action.unavailable", "PG-каталог недоступен")
            ) from exc
