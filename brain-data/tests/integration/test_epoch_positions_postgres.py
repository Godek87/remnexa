"""Тест 3.1 CH-008: epoch фиксирует LSN и binlog position одновременно.

Ровно один тест на Scenario «Epoch фиксирует LSN и binlog position одновременно»
спек-дельты enterprise-epoch (привязка — в докстринге). Координатор снимает
позиции двух зарегистрированных источников: PostgreSQL — LSN *живьём* через
``PostgresPositionProvider`` (``pg_current_wal_flush_lsn()``), MySQL — binlog
через фейковый поставщик (живой MySQL локально недоступен — контракт binlog
проверяется на фейке, как коннекторы CH-007). Проверяется: обе позиции с их
видом точности, PG = ``lower_bound`` (семантика DbHook v2). Требует живой
PostgreSQL 17: DSN в ``BRAIN_DATA_PG_DSN`` (по умолчанию локальная БД
``fabric``); помечен ``integration`` — живой прогон обязателен.
"""

import os
from datetime import UTC, datetime
from itertools import count
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import (
    BrainProvenance,
    InMemoryAuditStore,
    TenantScope,
    create_root_context,
)

from brain_data import (
    EpochCoordinator,
    EpochKind,
    EpochPosition,
    InMemoryEpochStore,
    InMemorySourceStore,
    PostgresPositionProvider,
    SourceManifest,
    SourceRegistry,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

PG_DSN = os.environ.get("BRAIN_DATA_PG_DSN", "postgresql://localhost:5432/fabric")

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


class _StepClock:
    """Возрастающие моменты — окно среза наблюдаемо (первая/последняя позиция)."""

    def __init__(self, start: datetime) -> None:
        self._start = start
        self._ticks = count()

    def now(self) -> datetime:
        from datetime import timedelta

        return self._start + timedelta(seconds=next(self._ticks))


class _SecretStore:
    """credential_ref → секрет: DSN живого PG для src_pg, заглушка для src_mysql."""

    def __init__(self, pg_dsn: str) -> None:
        self._pg_dsn = pg_dsn

    def get(self, credential_ref: str) -> str:
        if credential_ref == "src_pg_ref":
            return self._pg_dsn
        return "mysql://user:pass@mysql.local:3306/shop"


class _FakeMySQLPositionProvider:
    """Фейковый поставщик binlog (живой MySQL недоступен) — точная позиция."""

    @property
    def kind(self) -> EpochKind:
        return "mysql_binlog"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        return EpochPosition(
            source_id=manifest.source_id,
            kind="mysql_binlog",
            value="binlog.000007:4096",
            accuracy="exact",
        )


def _manifest(source_id: str, kind: str, ref: str) -> SourceManifest:
    return SourceManifest(
        source_id=source_id,
        tenant_id="tenant_e2",
        kind=kind,  # type: ignore[arg-type]
        mode="READ_ONLY",
        credential_ref=ref,
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T1,
        ),
    )


@pytest.fixture()
def pg_dsn() -> Iterator[str]:
    """Проверяет доступность живого PG; иначе пропускает интеграционный тест."""
    try:
        with psycopg.connect(PG_DSN) as conn:
            conn.execute("SELECT 1")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный epoch-тест пропущен")
    yield PG_DSN


def test_epoch_captures_lsn_and_binlog_together(pg_dsn: str) -> None:
    """Scenario: Epoch фиксирует LSN и binlog position одновременно.

    WHEN создаётся epoch по двум зарегистрированным источникам (PostgreSQL и
    MySQL) — THEN манифест epoch содержит обе позиции с их видом точности — AND
    позиция PostgreSQL из DbHook v2 несёт точность ``lower_bound``.
    """
    ctx = create_root_context(tenant_id="tenant_e2", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest("src_pg", "postgresql", "src_pg_ref"))
    registry.register(_manifest("src_mysql", "mysql", "src_mysql_ref"))

    store = InMemoryEpochStore()
    coordinator = EpochCoordinator(
        registry=registry,
        providers={
            "postgresql": PostgresPositionProvider(),  # LSN живьём
            "mysql": _FakeMySQLPositionProvider(),  # binlog на фейке
        },
        secrets=_SecretStore(pg_dsn),
        store=store,
        clock=_StepClock(T1),
        per_source_timeout_seconds=10.0,
    )

    epoch = coordinator.create_epoch()  # скоуп — из реестра (единый источник истины)

    # Обе позиции сняты, каждая — со своим видом точности.
    by_source = {p.source_id: p for p in epoch.positions}
    assert set(by_source) == {"src_pg", "src_mysql"}

    pg_position = by_source["src_pg"]
    assert pg_position.kind == "pg_lsn"
    assert pg_position.accuracy == "lower_bound"  # семантика DbHook v2
    assert pg_position.value is not None
    assert "/" in pg_position.value  # форма LSN: '<hi>/<lo>'

    mysql_position = by_source["src_mysql"]
    assert mysql_position.kind == "mysql_binlog"
    assert mysql_position.accuracy == "exact"
    assert mysql_position.value == "binlog.000007:4096"

    # Класс — BEST_EFFORT: PG lower_bound делает срез best-effort (ADR-0005).
    assert epoch.epoch_class == "BEST_EFFORT"
    assert [p.source_id for p in epoch.imprecise] == ["src_pg"]

    # Окно среза корректно (первая ≤ последняя снятая позиция).
    assert epoch.window_start <= epoch.window_end

    # Epoch сохранён в скоупе арендатора реестра.
    assert epoch.tenant_id == "tenant_e2"
    assert [e.id for e in store.read(TenantScope.for_tenant("tenant_e2"))] == [epoch.id]
