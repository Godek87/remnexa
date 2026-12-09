"""Эталонное append-only хранилище аудита (CH-003, PostgreSQL).

Неизменяемость принуждается СУБД, а не соглашением в коде:

* роль приложения лишена UPDATE/DELETE (REVOKE) — попытка отвергается
  привилегиями до какого-либо кода;
* административный путь (владелец таблицы, суперпользователь) ловится
  триггером-стражем BEFORE UPDATE OR DELETE: он пишет новую запись аудита
  о попытке нарушения (``result = 'fault'``) через автономную транзакцию
  ``dblink`` — запись переживает откат — и поднимает исключение
  ``audit.immutable_violation``.

Чтение скоупится RLS по ``current_setting('app.tenant_id', true)`` — тот же
паттерн, что у ``scoped_records`` (CH-002, ``postgres_scope``).
"""

from typing import TYPE_CHECKING

from psycopg.types.json import Jsonb

from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

AUDIT_SCHEMA_SQL = """
CREATE EXTENSION IF NOT EXISTS dblink;
DROP TABLE IF EXISTS audit_records;
CREATE TABLE audit_records (
    id text PRIMARY KEY,
    tenant_id text NOT NULL,
    context jsonb NOT NULL,
    actor text NOT NULL,
    object_type text NOT NULL,
    object_id text NOT NULL,
    before jsonb,
    after jsonb,
    result text NOT NULL CHECK (result IN ('success', 'denied', 'fault')),
    recorded_at timestamptz NOT NULL
);
CREATE INDEX ON audit_records (tenant_id);
ALTER TABLE audit_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_records FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON audit_records;
CREATE POLICY tenant_isolation ON audit_records
    USING (tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT ON audit_records TO brain_app;
REVOKE UPDATE, DELETE ON audit_records FROM brain_app;
CREATE OR REPLACE FUNCTION audit_records_immutable_guard() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS $guard$
BEGIN
    -- Автономная транзакция: запись о нарушении переживает откат statement'а.
    PERFORM dblink_exec(
        'dbname=' || current_database(),
        format(
            'INSERT INTO audit_records'
            ' (id, tenant_id, context, actor, object_type, object_id,'
            '  before, after, result, recorded_at)'
            ' VALUES (%L, %L, %L::jsonb, %L, %L, %L, %L::jsonb, NULL, %L, now())',
            'aud_' || replace(gen_random_uuid()::text, '-', ''),
            OLD.tenant_id,
            jsonb_build_object(
                'tenant_id', OLD.tenant_id,
                'operation_id', 'op_audit_guard',
                'trace_id', md5(OLD.id || clock_timestamp()::text),
                'actor', current_user
            )::text,
            current_user,
            'audit_record',
            OLD.id,
            to_jsonb(OLD)::text,
            'fault'
        )
    );
    RAISE EXCEPTION 'audit.immutable_violation: % по audit_records отвергнут',
        TG_OP;
END;
$guard$;
CREATE TRIGGER audit_records_immutable
    BEFORE UPDATE OR DELETE ON audit_records
    FOR EACH ROW EXECUTE FUNCTION audit_records_immutable_guard();
"""

_INSERT_SQL = (
    "INSERT INTO audit_records"
    " (id, tenant_id, context, actor, object_type, object_id,"
    "  before, after, result, recorded_at)"
    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)

_SELECT_SQL = (
    "SELECT id, context, actor, object_type, object_id,"
    " before, after, result, recorded_at"
    " FROM audit_records ORDER BY recorded_at, id"
)


class PostgresAuditStore:
    """Append-only хранилище записей аудита поверх RLS и триггера-стража."""

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (SELECT + INSERT, без UPDATE/DELETE)."""
        self._scoped = ScopedPostgres(dsn)

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Дописывает запись аудита в скоупе её арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор записи не совпадает
                со скоупом.
        """
        checked = require_scope(scope)
        if record.context.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"запись аудита арендатора {record.context.tenant_id!r}"
                f" в скоупе {checked.tenant_id!r}",
            )
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _INSERT_SQL,
                (
                    record.id,
                    record.context.tenant_id,
                    Jsonb(record.context.model_dump(mode="json")),
                    record.actor,
                    record.object_type,
                    record.object_id,
                    Jsonb(record.before) if record.before is not None else None,
                    Jsonb(record.after) if record.after is not None else None,
                    record.result,
                    record.recorded_at,
                ),
            )
        return record

    def read(self, scope: TenantScope | None) -> list[AuditRecord]:
        """Возвращает записи аудита только своего арендатора (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            rows = conn.execute(_SELECT_SQL).fetchall()
        return [
            AuditRecord(
                id=row[0],
                context=BrainContext.model_validate(row[1]),
                actor=row[2],
                object_type=row[3],
                object_id=row[4],
                before=row[5],
                after=row[6],
                result=row[7],
                recorded_at=row[8],
            )
            for row in rows
        ]
