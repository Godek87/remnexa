"""Тест 3.3 CH-008: попытка изменить epoch отвергается (живой PostgreSQL).

Ровно один тест на Scenario «Попытка изменить epoch отвергается» спек-дельты
enterprise-epoch (привязка — в докстринге). Приём CH-003 (``postgres_audit``):
неизменяемость принуждается СУБД — REVOKE UPDATE/DELETE у роли приложения +
триггер-страж для административного пути. Требует живой PostgreSQL 17: DSN
суперпользователя в ``BRAIN_DATA_PG_ADMIN_DSN`` и роли приложения в
``BRAIN_DATA_PG_APP_DSN`` (по умолчанию локальная БД ``fabric``). Без доступной
БД тест пропускается; свои таблицы/функции снимаются в teardown.
"""

import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import BrainProvenance, FaultError, TenantScope

from brain_data import (
    EPOCH_SCHEMA_SQL,
    EnterpriseEpoch,
    EpochPosition,
    PostgresEpochStore,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


@pytest.fixture()
def epoch_db() -> Iterator[str]:
    """Создаёт таблицу epoch с RLS + стражем в живом PG; снимает после теста."""
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            conn.execute(EPOCH_SCHEMA_SQL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный epoch-тест пропущен")
    yield APP_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS enterprise_epochs")
        conn.execute("DROP FUNCTION IF EXISTS enterprise_epochs_immutable_guard()")


def _epoch(epoch_id: str, tenant: str) -> EnterpriseEpoch:
    return EnterpriseEpoch(
        id=epoch_id,
        tenant_id=tenant,
        epoch_class="STRICT",
        window_start=T1,
        window_end=T1,
        positions=(
            EpochPosition(
                source_id="src_pg",
                kind="pg_lsn",
                value="0/16B6C50",
                accuracy="exact",
            ),
        ),
        provenance=BrainProvenance(
            source=f"epoch:{epoch_id}",
            producer="brain-data",
            inputs=("src_pg",),
            created_at=T1,
        ),
    )


def test_epoch_position_update_is_rejected(epoch_db: str) -> None:
    """Scenario: Попытка изменить epoch отвергается.

    WHEN код пытается изменить позицию существующего epoch — THEN операция
    отвергается — AND порождается BrainFault типа ``epoch.immutable_violation``.
    Проверяется оба уровня: страж БД (raw UPDATE/DELETE) и слой стора
    (``FaultError`` типа ``epoch.immutable_violation``).
    """
    store = PostgresEpochStore(epoch_db)
    scope = TenantScope.for_tenant("tenant_a")
    epoch = _epoch("epc_pg_1", "tenant_a")
    store.append(scope, epoch)

    # Роль приложения: UPDATE/DELETE отозваны на уровне привилегий.
    with psycopg.connect(epoch_db, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                "UPDATE enterprise_epochs SET epoch_class = 'BEST_EFFORT'"
                " WHERE id = 'epc_pg_1'"
            )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM enterprise_epochs WHERE id = 'epc_pg_1'")

    # Административный путь (владелец таблицы): ловится триггером-стражем.
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        with pytest.raises(
            psycopg.errors.RaiseException, match=r"epoch\.immutable_violation"
        ):
            conn.execute(
                "UPDATE enterprise_epochs SET epoch_class = 'BEST_EFFORT'"
                " WHERE id = 'epc_pg_1'"
            )
        with pytest.raises(
            psycopg.errors.RaiseException, match=r"epoch\.immutable_violation"
        ):
            conn.execute("DELETE FROM enterprise_epochs WHERE id = 'epc_pg_1'")

    # Слой стора: изменение позиции преобразуется в FaultError нужного типа.
    changed = (
        EpochPosition(
            source_id="src_pg",
            kind="pg_lsn",
            value="9/99999999",
            accuracy="exact",
        ),
    )
    with pytest.raises(FaultError) as excinfo:
        store.update_position(scope, epoch, changed)
    assert excinfo.value.fault.type == "epoch.immutable_violation"

    # Исходный epoch цел и неизменён.
    stored = store.read(scope)
    assert [e.id for e in stored] == ["epc_pg_1"]
    assert stored[0].positions[0].value == "0/16B6C50"
