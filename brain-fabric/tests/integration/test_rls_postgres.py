"""Интеграционные тесты RLS-принуждения (CH-002, задачи 2.2 / 2.4 / 3.8).

Требуют живой PostgreSQL: DSN суперпользователя в BRAIN_FABRIC_PG_ADMIN_DSN
(по умолчанию локальная БД fabric). Без доступной БД тесты пропускаются.
"""

import os
import statistics
import time
from typing import TYPE_CHECKING

import psycopg
import pytest

from brain_fabric import FaultError, TenantScope
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

if TYPE_CHECKING:
    from collections.abc import Iterator

ADMIN_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

SCHEMA_SQL = """
DROP TABLE IF EXISTS scoped_records;
CREATE TABLE scoped_records (
    id text PRIMARY KEY,
    tenant_id text NOT NULL,
    kind text NOT NULL,
    data jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX ON scoped_records (tenant_id);
ALTER TABLE scoped_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE scoped_records FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON scoped_records;
CREATE POLICY tenant_isolation ON scoped_records
    USING (tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT, UPDATE, DELETE ON scoped_records TO brain_app;
INSERT INTO scoped_records (id, tenant_id, kind) VALUES
    ('a1', 'tenant_a', 'order'),
    ('a2', 'tenant_a', 'order'),
    ('b1', 'tenant_b', 'order');
"""


@pytest.fixture(scope="module")
def rls_db() -> Iterator[str]:
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            conn.execute(SCHEMA_SQL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционные RLS-тесты пропущены")
    yield APP_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS scoped_records")


def test_rls_cross_tenant_read_is_empty(rls_db: str) -> None:
    """Scenario 3.4 (RLS): чужие строки невидимы даже по точному id."""
    factory = ScopedPostgres(rls_db)
    scope_a = TenantScope.for_tenant("tenant_a")
    with factory.connection(scope_a) as conn:
        own = conn.execute("SELECT id FROM scoped_records ORDER BY id").fetchall()
        foreign = conn.execute(
            "SELECT id FROM scoped_records WHERE id = %s", ("b1",)
        ).fetchall()
    assert own == [("a1",), ("a2",)]
    assert foreign == []


def test_rls_without_scope_yields_nothing(rls_db: str) -> None:
    """Scenario 3.2 (RLS): соединение без GUC не видит ни одной строки."""
    with psycopg.connect(rls_db) as conn:
        rows = conn.execute("SELECT id FROM scoped_records").fetchall()
    assert rows == []


def test_factory_refuses_missing_scope(rls_db: str) -> None:
    """Scenario 3.2: фабрика не выдаёт соединение без скоупа."""
    factory = ScopedPostgres(rls_db)
    with pytest.raises(FaultError) as excinfo, factory.connection(None):
        pass
    assert excinfo.value.fault.type == "scope.missing_tenant"


def test_rls_insert_of_foreign_tenant_is_denied(rls_db: str) -> None:
    """Scenario 3.1/3.3 (RLS): вставка строки чужого арендатора отвергается СУБД."""
    factory = ScopedPostgres(rls_db)
    scope_a = TenantScope.for_tenant("tenant_a")
    with factory.connection(scope_a) as conn, pytest.raises(psycopg.errors.Error):
        conn.execute(
            "INSERT INTO scoped_records (id, tenant_id, kind)"
            " VALUES ('x1', 'tenant_b', 'order')"
        )


def test_role_discipline_app_role_cannot_bypass(rls_db: str) -> None:
    """Scenario 3.8: роль приложения без SUPERUSER/BYPASSRLS; обходная — отвергается."""
    ScopedPostgres(rls_db).verify_role_discipline()
    with pytest.raises(FaultError) as excinfo:
        ScopedPostgres(ADMIN_DSN).verify_role_discipline()
    assert excinfo.value.fault.type == "scope.escalation_denied"


def test_rls_overhead_measurement(rls_db: str) -> None:
    """Задача 2.4: накладные расходы RLS-предиката на целевом запросе.

    Сравнивает медианную латентность SELECT по tenant_id через RLS-роль и
    через суперпользователя (политика для него не применяется). Порог мягкий:
    замер фиксирует порядок величины, а не микробенчмарк.
    """

    def median_select_ms(dsn: str, *, set_guc: bool) -> float:
        timings: list[float] = []
        with psycopg.connect(dsn) as conn:
            if set_guc:
                conn.execute("SELECT set_config('app.tenant_id', 'tenant_a', false)")
            for _ in range(100):
                start = time.perf_counter()
                conn.execute(
                    "SELECT id FROM scoped_records WHERE tenant_id = 'tenant_a'"
                ).fetchall()
                timings.append((time.perf_counter() - start) * 1000)
        return statistics.median(timings)

    rls_ms = median_select_ms(APP_DSN, set_guc=True)
    raw_ms = median_select_ms(ADMIN_DSN, set_guc=False)
    assert rls_ms < max(raw_ms * 5, 5.0), (
        f"RLS-медиана {rls_ms:.3f}ms против {raw_ms:.3f}ms без RLS — "
        "перепроверить план запроса"
    )
