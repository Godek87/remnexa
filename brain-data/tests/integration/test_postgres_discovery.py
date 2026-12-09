"""Тест 3.5 CH-007: discovery возвращает схему с провенансом (живой PostgreSQL).

Ровно один тест на Scenario «Discovery возвращает схему с провенансом»
(привязка — в докстринге). Требует живой PostgreSQL 17: DSN в
``BRAIN_DATA_PG_DSN`` (по умолчанию локальная БД ``fabric``). Тест создаёт свою
таблицу с первичным ключом, регистрирует источник в реестре, снимает схему
через ``PostgresConnector`` (секрет-DSN приходит из ``SecretStore`` по
``credential_ref``) и удаляет таблицу после проверки. Помечен ``integration`` —
живой прогон обязателен (не скипается при доступной БД).
"""

import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import BrainProvenance, InMemoryAuditStore, create_root_context

from brain_data import (
    InMemorySourceStore,
    PostgresConnector,
    SourceManifest,
    SourceRegistry,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

PG_DSN = os.environ.get("BRAIN_DATA_PG_DSN", "postgresql://localhost:5432/fabric")

# Уникальные имена, чтобы не пересекаться с прочими объектами БД fabric.
_SCHEMA = "brain_data_ch007_it"
_TABLE = "orders"


class _StaticSecretStore:
    """Секрет-стор теста: ``credential_ref`` → DSN живого PostgreSQL."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn

    def get(self, credential_ref: str) -> str:
        return self._dsn


class _FixedClock:
    def __init__(self, moment: datetime) -> None:
        self._moment = moment

    def now(self) -> datetime:
        return self._moment


@pytest.fixture()
def discovery_table() -> Iterator[str]:
    """Создаёт тестовую таблицу с PK в живом PG; удаляет после теста."""
    try:
        conn = psycopg.connect(PG_DSN, autocommit=True)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный discovery-тест пропущен")
    with conn:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {_SCHEMA}")
        conn.execute(f"DROP TABLE IF EXISTS {_SCHEMA}.{_TABLE}")
        conn.execute(
            f"CREATE TABLE {_SCHEMA}.{_TABLE} ("
            "  order_id bigint PRIMARY KEY,"
            "  customer text NOT NULL,"
            "  amount numeric"
            ")"
        )
    yield PG_DSN
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")


def test_discovery_returns_schema_with_provenance(discovery_table: str) -> None:
    """Scenario: Discovery возвращает схему с провенансом (живой PostgreSQL).

    WHEN для зарегистрированного PostgreSQL-источника запрошен discovery — THEN
    возвращается схема (реальные таблицы/колонки/типы/ключи) — AND результат
    несёт ``BrainProvenance`` со ссылкой на источник.
    """
    dsn = discovery_table
    moment = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)
    ctx = create_root_context(tenant_id="tenant_it", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_FixedClock(moment),
    )
    manifest = SourceManifest(
        source_id="src_pg_it",
        tenant_id="tenant_it",
        kind="postgresql",
        mode="READ_ONLY",
        credential_ref="pg_orders_ro",
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=("src_pg_it",),
            created_at=moment,
        ),
    )
    registry.register(manifest)

    # Секрет-DSN приходит из SecretStore в момент вызова — коннектор его не хранит.
    secrets = _StaticSecretStore(dsn)
    resolved = registry.get("src_pg_it")
    connector = PostgresConnector(_FixedClock(moment))
    artifact = connector.discover(resolved, secrets.get(resolved.credential_ref))

    # Наша таблица есть среди снятых, с реальными колонками/типами/ключом.
    tables = {(t.namespace, t.name): t for t in artifact.tables}
    assert (_SCHEMA, _TABLE) in tables
    orders = tables[(_SCHEMA, _TABLE)]
    columns = {c.name: c for c in orders.columns}
    assert set(columns) == {"order_id", "customer", "amount"}
    assert columns["order_id"].data_type == "bigint"
    assert columns["order_id"].is_primary_key is True
    assert columns["order_id"].is_nullable is False
    assert columns["customer"].data_type == "text"
    assert columns["customer"].is_nullable is False
    assert columns["amount"].is_nullable is True
    assert orders.primary_key == ("order_id",)

    # Провенанс со ссылкой на источник.
    assert artifact.source_id == "src_pg_it"
    assert artifact.provenance.source == "data-source:src_pg_it"
    assert artifact.provenance.producer == "brain-data"
    assert artifact.provenance.inputs == ("src_pg_it",)
    assert artifact.provenance.created_at == moment
