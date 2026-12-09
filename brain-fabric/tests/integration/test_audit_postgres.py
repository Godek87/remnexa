"""Интеграционные тесты append-only аудита (CH-003, сценарий 3.2).

Требуют живой PostgreSQL: DSN суперпользователя в BRAIN_FABRIC_PG_ADMIN_DSN
(по умолчанию локальная БД fabric). Без доступной БД тесты пропускаются.
"""

import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import psycopg
import pytest

from brain_fabric import AuditRecord, TenantScope, create_root_context
from brain_fabric.infrastructure.postgres_audit import (
    AUDIT_SCHEMA_SQL,
    PostgresAuditStore,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

ADMIN_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)


@pytest.fixture(scope="module")
def audit_db() -> Iterator[str]:
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            conn.execute(AUDIT_SCHEMA_SQL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционные аудит-тесты пропущены")
    yield APP_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS audit_records")
        conn.execute("DROP FUNCTION IF EXISTS audit_records_immutable_guard()")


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
        recorded_at=datetime.now(UTC),
    )


def test_audit_update_and_delete_are_rejected(audit_db: str) -> None:
    """Scenario 3.2: попытка UPDATE/DELETE записи аудита отвергается хранилищем."""
    store = PostgresAuditStore(audit_db)
    scope = TenantScope.for_tenant("tenant_a")
    store.append(scope, _record("aud_pg_1", "tenant_a"))

    # Роль приложения: UPDATE/DELETE отозваны на уровне привилегий.
    with psycopg.connect(audit_db, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                "UPDATE audit_records SET actor = 'hacker' WHERE id = 'aud_pg_1'"
            )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM audit_records WHERE id = 'aud_pg_1'")

    # Административный путь (владелец таблицы): ловится триггером-стражем.
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        with pytest.raises(
            psycopg.errors.RaiseException, match=r"audit\.immutable_violation"
        ):
            conn.execute(
                "UPDATE audit_records SET actor = 'hacker' WHERE id = 'aud_pg_1'"
            )
        with pytest.raises(
            psycopg.errors.RaiseException, match=r"audit\.immutable_violation"
        ):
            conn.execute("DELETE FROM audit_records WHERE id = 'aud_pg_1'")

    # Попытки нарушения сами породили записи аудита; исходная запись цела.
    records = store.read(scope)
    assert any(r.id == "aud_pg_1" and r.result == "success" for r in records)
    violations = [
        r for r in records if r.result == "fault" and r.object_id == "aud_pg_1"
    ]
    assert len(violations) == 2
    assert all(v.object_type == "audit_record" for v in violations)


def test_audit_read_is_tenant_scoped_in_postgres(audit_db: str) -> None:
    """Scenario 3.3 (эталонное хранилище): чтение аудита скоупится RLS."""
    store = PostgresAuditStore(audit_db)
    store.append(TenantScope.for_tenant("tenant_a"), _record("aud_pg_a", "tenant_a"))
    store.append(TenantScope.for_tenant("tenant_b"), _record("aud_pg_b", "tenant_b"))
    read_a = store.read(TenantScope.for_tenant("tenant_a"))
    read_b = store.read(TenantScope.for_tenant("tenant_b"))
    assert {r.id for r in read_a} >= {"aud_pg_a"}
    assert all(r.context.tenant_id == "tenant_a" for r in read_a)
    assert "aud_pg_b" not in {r.id for r in read_a}
    assert [r.id for r in read_b] == ["aud_pg_b"]
