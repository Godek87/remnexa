"""Иммутабельное хранилище epoch поверх RLS и триггера-стража (CH-008).

Форма — та же, что у скоуп-сторов brain-fabric (CH-002) и append-only аудита
(CH-003): каждая точка доступа требует ``TenantScope`` первым аргументом, чужой
арендатор неотличим от «не существует». Неизменяемость принуждается СУБД, а не
соглашением в коде (приём CH-003, ``postgres_audit``):

* роль приложения лишена UPDATE/DELETE (REVOKE) — попытка отвергается
  привилегиями до какого-либо кода;
* административный путь (владелец таблицы, суперпользователь) ловится
  триггером-стражем BEFORE UPDATE OR DELETE: он поднимает исключение
  ``epoch.immutable_violation``; слой стора преобразует нарушение в
  ``FaultError`` того же типа (:meth:`PostgresEpochStore.update_position`).

Чтение скоупится RLS по ``current_setting('app.tenant_id', true)`` — тот же
паттерн, что у ``scoped_records`` (CH-002) и ``audit_records`` (CH-003).

:class:`InMemoryEpochStore` — референс той же формы для юнит-тестов и семантики.
"""

from typing import TYPE_CHECKING, cast

import psycopg
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg.types.json import Jsonb

from brain_data.domain.epoch import EnterpriseEpoch, EpochPosition

if TYPE_CHECKING:
    from datetime import datetime

    from brain_fabric.domain.scope import TenantScope

    from brain_data.domain.epoch import EpochClass

EPOCH_SCHEMA_SQL = """
DROP TABLE IF EXISTS enterprise_epochs;
CREATE TABLE enterprise_epochs (
    id text PRIMARY KEY,
    tenant_id text NOT NULL,
    epoch_class text NOT NULL CHECK (epoch_class IN ('STRICT', 'BEST_EFFORT')),
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    positions jsonb NOT NULL,
    provenance jsonb NOT NULL
);
CREATE INDEX ON enterprise_epochs (tenant_id);
ALTER TABLE enterprise_epochs ENABLE ROW LEVEL SECURITY;
ALTER TABLE enterprise_epochs FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON enterprise_epochs;
CREATE POLICY tenant_isolation ON enterprise_epochs
    USING (tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT ON enterprise_epochs TO brain_app;
REVOKE UPDATE, DELETE ON enterprise_epochs FROM brain_app;
CREATE OR REPLACE FUNCTION enterprise_epochs_immutable_guard() RETURNS trigger
LANGUAGE plpgsql AS $guard$
BEGIN
    RAISE EXCEPTION 'epoch.immutable_violation: % по enterprise_epochs отвергнут',
        TG_OP;
END;
$guard$;
CREATE TRIGGER enterprise_epochs_immutable
    BEFORE UPDATE OR DELETE ON enterprise_epochs
    FOR EACH ROW EXECUTE FUNCTION enterprise_epochs_immutable_guard();
"""

_INSERT_SQL = (
    "INSERT INTO enterprise_epochs"
    " (id, tenant_id, epoch_class, window_start, window_end, positions, provenance)"
    " VALUES (%s, %s, %s, %s, %s, %s, %s)"
)

_SELECT_SQL = (
    "SELECT id, tenant_id, epoch_class, window_start, window_end,"
    " positions, provenance"
    " FROM enterprise_epochs ORDER BY window_start, id"
)

_UPDATE_POSITIONS_SQL = "UPDATE enterprise_epochs SET positions = %s WHERE id = %s"


def _to_epoch(row: tuple[object, ...]) -> EnterpriseEpoch:
    """Собирает ``EnterpriseEpoch`` из строки таблицы (positions/provenance — JSONB).

    Значения приходят из psycopg типизированными как ``object``; сборка идёт
    через ``model_validate`` (принимает ``object``), pydantic валидирует типы
    по схеме моделей — рассинхрон схемы БД и модели даст явную ошибку валидации.
    """
    raw_positions = cast("list[object]", row[5])
    positions = tuple(EpochPosition.model_validate(p) for p in raw_positions)
    return EnterpriseEpoch(
        id=cast("str", row[0]),
        tenant_id=cast("str", row[1]),
        epoch_class=cast("EpochClass", row[2]),
        window_start=cast("datetime", row[3]),
        window_end=cast("datetime", row[4]),
        positions=positions,
        provenance=BrainProvenance.model_validate(row[6]),
    )


class InMemoryEpochStore:
    """In-memory иммутабельное хранилище epoch со скоупингом по арендатору."""

    def __init__(self) -> None:
        """Создаёт пустое хранилище."""
        self._epochs: dict[str, EnterpriseEpoch] = {}

    def append(
        self, scope: TenantScope | None, epoch: EnterpriseEpoch
    ) -> EnterpriseEpoch:
        """Дописывает epoch в скоупе его арендатора (append-only).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор epoch не совпадает со
                скоупом; ``epoch.immutable_violation`` — попытка перезаписать
                существующий epoch.
        """
        checked = require_scope(scope)
        if epoch.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"epoch арендатора {epoch.tenant_id!r} в скоупе {checked.tenant_id!r}",
            )
        if epoch.id in self._epochs:
            raise_fault(
                "epoch.immutable_violation",
                f"перезапись существующего epoch {epoch.id!r} отвергнута",
            )
        self._epochs[epoch.id] = epoch
        return epoch

    def get(self, scope: TenantScope | None, epoch_id: str) -> EnterpriseEpoch | None:
        """Возвращает epoch своего арендатора; чужой неотличим от отсутствия.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        epoch = self._epochs.get(epoch_id)
        if epoch is None or epoch.tenant_id != checked.tenant_id:
            return None
        return epoch

    def read(self, scope: TenantScope | None) -> list[EnterpriseEpoch]:
        """Возвращает epoch только своего арендатора (скоупленный листинг).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return [
            epoch
            for epoch in self._epochs.values()
            if epoch.tenant_id == checked.tenant_id
        ]


class PostgresEpochStore:
    """Иммутабельное хранилище epoch поверх RLS и триггера-стража (CH-003)."""

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (SELECT + INSERT, без UPDATE/DELETE)."""
        self._scoped = ScopedPostgres(dsn)

    def append(
        self, scope: TenantScope | None, epoch: EnterpriseEpoch
    ) -> EnterpriseEpoch:
        """Дописывает epoch в скоупе его арендатора (append-only).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор epoch не совпадает со
                скоупом.
        """
        checked = require_scope(scope)
        if epoch.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"epoch арендатора {epoch.tenant_id!r} в скоупе {checked.tenant_id!r}",
            )
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _INSERT_SQL,
                (
                    epoch.id,
                    epoch.tenant_id,
                    epoch.epoch_class,
                    epoch.window_start,
                    epoch.window_end,
                    Jsonb([p.model_dump(mode="json") for p in epoch.positions]),
                    Jsonb(epoch.provenance.model_dump(mode="json")),
                ),
            )
        return epoch

    def read(self, scope: TenantScope | None) -> list[EnterpriseEpoch]:
        """Возвращает epoch только своего арендатора (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            rows = conn.execute(_SELECT_SQL).fetchall()
        return [_to_epoch(row) for row in rows]

    def update_position(
        self,
        scope: TenantScope | None,
        epoch: EnterpriseEpoch,
        new_positions: tuple[EpochPosition, ...],
    ) -> None:
        """Пытается изменить позиции epoch — всегда отвергается (иммутабельность).

        Существует ради явного контракта отказа: даже если код приложения
        сформирует UPDATE, страж БД поднимает ``epoch.immutable_violation``, а
        этот метод преобразует его в ``FaultError`` того же типа.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``epoch.immutable_violation`` — изменение позиций отвергнуто
                стражем БД (всегда).
        """
        checked = require_scope(scope)
        payload = Jsonb([p.model_dump(mode="json") for p in new_positions])
        try:
            with self._scoped.connection(checked) as conn:
                conn.execute(_UPDATE_POSITIONS_SQL, (payload, epoch.id))
        except psycopg.errors.RaiseException, psycopg.errors.InsufficientPrivilege:
            raise_fault(
                "epoch.immutable_violation",
                f"изменение позиций epoch {epoch.id!r} отвергнуто стражем БД",
            )
