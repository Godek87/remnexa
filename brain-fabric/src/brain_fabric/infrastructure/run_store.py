"""Персистенция метаданных BrainRun со скоупом арендатора (CH-005, задача 2.3).

Наследует скоуп-слой CH-002: таблица ``brain_runs`` защищена RLS по
``current_setting('app.tenant_id')`` — тот же паттерн, что ``scoped_records``;
эталон — :class:`PostgresRunStore` поверх ``ScopedPostgres``, референс
семантики — :class:`InMemoryRunStore` (та же scope-проверка).
"""

from typing import TYPE_CHECKING, Protocol

from psycopg.types.json import Jsonb

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.run import BrainRun
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

BRAIN_RUNS_SCHEMA_SQL = """
DROP TABLE IF EXISTS brain_runs;
CREATE TABLE brain_runs (
    id text PRIMARY KEY,
    tenant_id text NOT NULL,
    type text NOT NULL,
    state text NOT NULL CHECK (
        state IN ('pending', 'running', 'completed', 'compensated', 'failed')
    ),
    idempotency_key text NOT NULL,
    run jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON brain_runs (tenant_id);
ALTER TABLE brain_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE brain_runs FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON brain_runs;
CREATE POLICY tenant_isolation ON brain_runs
    USING (tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT, UPDATE ON brain_runs TO brain_app;
"""

_UPSERT_SQL = (
    "INSERT INTO brain_runs (id, tenant_id, type, state, idempotency_key, run)"
    " VALUES (%s, %s, %s, %s, %s, %s)"
    " ON CONFLICT (id) DO UPDATE"
    " SET state = EXCLUDED.state, run = EXCLUDED.run, updated_at = now()"
)

_SELECT_SQL = "SELECT run FROM brain_runs WHERE id = %s"


class RunStore(Protocol):
    """Порт персистенции метаданных run: каждая точка доступа требует скоуп."""

    def record(self, scope: TenantScope | None, run: BrainRun) -> None:
        """Записывает (upsert) состояние run в скоупе его арендатора."""
        ...

    def get(self, scope: TenantScope | None, run_id: str) -> BrainRun | None:
        """Возвращает run своего арендатора; чужой неотличим от отсутствующего."""
        ...


def _check_tenant(scope: TenantScope | None, run: BrainRun) -> TenantScope:
    """Проверяет скоуп и совпадение арендатора run со скоупом.

    Raises:
        FaultError: ``scope.missing_tenant`` — доступ без скоупа;
            ``scope.escalation_denied`` — арендатор run не совпадает
            со скоупом.
    """
    checked = require_scope(scope)
    if run.context.tenant_id != checked.tenant_id:
        raise_fault(
            "scope.escalation_denied",
            f"run арендатора {run.context.tenant_id!r} в скоупе {checked.tenant_id!r}",
        )
    return checked


class InMemoryRunStore:
    """In-memory хранилище метаданных run со scope-проверкой (референс)."""

    def __init__(self) -> None:
        """Создаёт пустое хранилище."""
        self._runs: dict[str, BrainRun] = {}

    def record(self, scope: TenantScope | None, run: BrainRun) -> None:
        """Записывает (upsert) состояние run в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор run не совпадает
                со скоупом.
        """
        _check_tenant(scope, run)
        self._runs[run.run_id] = run

    def get(self, scope: TenantScope | None, run_id: str) -> BrainRun | None:
        """Возвращает run своего арендатора; чужой неотличим от отсутствующего.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        run = self._runs.get(run_id)
        if run is None or run.context.tenant_id != checked.tenant_id:
            return None
        return run


class PostgresRunStore:
    """Эталонное хранилище метаданных run поверх RLS (``brain_runs``)."""

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (без BYPASSRLS) явной зависимостью."""
        self._scoped = ScopedPostgres(dsn)

    def record(self, scope: TenantScope | None, run: BrainRun) -> None:
        """Записывает (upsert) состояние run в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор run не совпадает
                со скоупом.
        """
        checked = _check_tenant(scope, run)
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _UPSERT_SQL,
                (
                    run.run_id,
                    run.context.tenant_id,
                    run.type,
                    run.state,
                    run.idempotency_key,
                    Jsonb(run.model_dump(mode="json")),
                ),
            )

    def get(self, scope: TenantScope | None, run_id: str) -> BrainRun | None:
        """Возвращает run своего арендатора; чужой скрыт RLS.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            row = conn.execute(_SELECT_SQL, (run_id,)).fetchone()
        if row is None:
            return None
        return BrainRun.model_validate(row[0])
