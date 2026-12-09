"""Тест 3.1 CH-010: материализация создаёт датасет, пиненный на epoch (живой PG).

Ровно один тест на Scenario «Материализация создаёт датасет, пиненный на epoch»
спек-дельты dataset-materialization (привязка — в докстринге). Материализуется
реальная таблица живого PostgreSQL: одна операция читает строки и тем же
моментом создаёт epoch (координатор CH-008) — датасет пинит созданный epoch,
манифест ссылается на его id и класс (STRICT/BEST_EFFORT). Каталог — PostgreSQL
под RLS (роль приложения без UPDATE/DELETE). Проверяется: датасета без epoch не
существует ни в каком исходе — включая ветку отказа (материализация на прошлый
epoch без клона отвергается ``dataset.epoch_not_current``, ничего не записав).

Требует живой PostgreSQL 17: DSN суперпользователя в ``BRAIN_DATA_PG_ADMIN_DSN``
и роли приложения в ``BRAIN_DATA_PG_APP_DSN`` (по умолчанию локальная БД
``fabric``). Помечен ``integration`` — живой прогон обязателен; extra ``datasets``
(pyarrow) обязателен для писателя. Свои таблицы/схема снимаются в teardown.
"""

import os
from datetime import UTC, datetime
from itertools import count
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import (
    BrainProvenance,
    FaultError,
    InMemoryAuditStore,
    TenantScope,
    create_root_context,
)

from brain_data import (
    DatasetCatalogService,
    DatasetMaterializer,
    DatasetSelector,
    EnterpriseEpoch,
    EpochCoordinator,
    EpochPosition,
    InMemoryEpochStore,
    InMemorySourceStore,
    ParquetDatasetWriter,
    PostgresDatasetCatalogStore,
    PostgresPositionProvider,
    PostgresRowReader,
    SourceManifest,
    SourceRegistry,
)
from brain_data.infrastructure.dataset_catalog_store import DATASET_CATALOG_SCHEMA_SQL

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

pytest.importorskip("pyarrow")

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)

_SCHEMA = "brain_data_ch010_it"
_TABLE = "orders"


class _StepClock:
    """Возрастающие моменты — окно среза и провенанс наблюдаемы."""

    def __init__(self, start: datetime) -> None:
        self._start = start
        self._ticks = count()

    def now(self) -> datetime:
        from datetime import timedelta

        return self._start + timedelta(seconds=next(self._ticks))


class _StaticSecretStore:
    """credential_ref → DSN живого PostgreSQL (админ: право чтения таблицы)."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn

    def get(self, credential_ref: str) -> str:
        return self._dsn


def _manifest(source_id: str) -> SourceManifest:
    return SourceManifest(
        source_id=source_id,
        tenant_id="tenant_it10",
        kind="postgresql",
        mode="READ_ONLY",
        credential_ref="pg_orders_ro",
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T1,
        ),
    )


def _past_epoch() -> EnterpriseEpoch:
    return EnterpriseEpoch(
        id="epc_past_it10",
        tenant_id="tenant_it10",
        epoch_class="STRICT",
        window_start=T1,
        window_end=T1,
        positions=(
            EpochPosition(
                source_id="src_pg_it10",
                kind="pg_lsn",
                value="0/16B6C50",
                accuracy="exact",
            ),
        ),
        provenance=BrainProvenance(
            source="epoch:epc_past_it10",
            producer="brain-data",
            inputs=("src_pg_it10",),
            created_at=T1,
        ),
    )


@pytest.fixture()
def dataset_db() -> Iterator[str]:
    """Создаёт таблицу-источник и каталог датасетов (RLS) в живом PG; снимает после."""
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {_SCHEMA}")
            conn.execute(f"DROP TABLE IF EXISTS {_SCHEMA}.{_TABLE}")
            conn.execute(
                f"CREATE TABLE {_SCHEMA}.{_TABLE} ("
                "  order_id bigint PRIMARY KEY,"
                "  customer text NOT NULL"
                ")"
            )
            conn.execute(
                f"INSERT INTO {_SCHEMA}.{_TABLE} (order_id, customer)"  # noqa: S608 — тестовые константы схемы/таблицы, не пользовательский ввод
                " VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')"
            )
            conn.execute(DATASET_CATALOG_SCHEMA_SQL)
            conn.execute(f"GRANT USAGE ON SCHEMA {_SCHEMA} TO brain_app")
            conn.execute(f"GRANT SELECT ON {_SCHEMA}.{_TABLE} TO brain_app")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный dataset-тест пропущен")
    yield ADMIN_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS dataset_artifacts")
        conn.execute("DROP FUNCTION IF EXISTS dataset_artifacts_immutable_guard()")
        conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")


def _build_materializer(
    source_dsn: str, tmp_path: Path
) -> tuple[DatasetMaterializer, DatasetCatalogService]:
    """Собирает материализатор и каталог (PG под RLS) для живого прогона."""
    ctx = create_root_context(tenant_id="tenant_it10", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest("src_pg_it10"))
    secrets = _StaticSecretStore(source_dsn)
    coordinator = EpochCoordinator(
        registry=registry,
        providers={"postgresql": PostgresPositionProvider()},
        secrets=secrets,
        store=InMemoryEpochStore(),
        clock=_StepClock(T1),
        per_source_timeout_seconds=10.0,
    )
    catalog = DatasetCatalogService(
        context=ctx,
        store=PostgresDatasetCatalogStore(APP_DSN),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    materializer = DatasetMaterializer(
        registry=registry,
        coordinator=coordinator,
        reader=PostgresRowReader(),
        writer=ParquetDatasetWriter(tmp_path),
        catalog=catalog,
        secrets=secrets,
        clock=_StepClock(T1),
        clone=None,
    )
    return materializer, catalog


def test_second_epoch_makes_monotonic_version_on_live_catalog(
    dataset_db: str, tmp_path: Path
) -> None:
    """Scenario: Новый epoch порождает новую версию, версии сравнимы (живой PG).

    WHEN тот же селектор материализован дважды (два разных epoch) на живом
    каталоге под RLS — THEN версии присвоены атомарно и монотонно (1, затем 2) с
    разными epoch в манифестах — AND сравнение уровня каталога видит смену epoch —
    AND повторная материализация пары (селектор, epoch V1) отвергается
    ``dataset.duplicate``. Присвоение версии — единым ``INSERT … SELECT
    MAX(version)+1`` в одной транзакции (закрытие гонки монотонности ревью F1):
    провизорный номер манифеста (всегда 1) корректируется каталогом.
    """
    materializer, catalog = _build_materializer(dataset_db, tmp_path)
    selector = DatasetSelector(
        source_id="src_pg_it10",
        table=_TABLE,
        namespace=_SCHEMA,
        columns=("order_id", "customer"),
    )

    v1 = materializer.materialize(selector)
    v2 = materializer.materialize(selector)

    # Версии присвоены каталогом монотонно, несмотря на провизорный номер 1.
    assert v1.manifest.version == 1
    assert v2.manifest.version == 2
    assert v1.manifest.epoch_id != v2.manifest.epoch_id

    # Сравнение уровня каталога видит смену epoch (счётчики/схема совпали).
    fingerprint = selector.fingerprint()
    diff = catalog.compare_versions(fingerprint, 1, 2)
    assert diff.epoch_changed is True
    assert diff.row_count_delta == 0
    assert diff.added_columns == ()
    assert diff.removed_columns == ()

    # Повторная материализация пары (селектор, epoch V1) отвергается дублем:
    # прямая регистрация артефакта того же (fingerprint, epoch) — UNIQUE-пара.
    with pytest.raises(FaultError) as excinfo:
        catalog.register(v1)
    assert excinfo.value.fault.type == "dataset.duplicate"

    # После отказа каталог не вырос — дубль ничего не записал.
    stored = sorted(a.manifest.version for a in catalog.list_datasets())
    assert stored == [1, 2]


def test_materialize_pins_dataset_to_epoch(dataset_db: str, tmp_path: Path) -> None:
    """Scenario: Материализация создаёт датасет, пиненный на epoch.

    WHEN запрошена материализация селектора (источник, таблица, колонки) — THEN
    создаётся DatasetArtifact, манифест которого ссылается на конкретный epoch с
    его классом (STRICT/BEST_EFFORT) — AND датасет без epoch не существует ни в
    каком исходе операции (проверяется и ветка отказа).
    """
    source_dsn = dataset_db
    ctx = create_root_context(tenant_id="tenant_it10", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest("src_pg_it10"))
    secrets = _StaticSecretStore(source_dsn)
    coordinator = EpochCoordinator(
        registry=registry,
        providers={"postgresql": PostgresPositionProvider()},
        secrets=secrets,
        store=InMemoryEpochStore(),
        clock=_StepClock(T1),
        per_source_timeout_seconds=10.0,
    )
    catalog = DatasetCatalogService(
        context=ctx,
        store=PostgresDatasetCatalogStore(APP_DSN),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    materializer = DatasetMaterializer(
        registry=registry,
        coordinator=coordinator,
        reader=PostgresRowReader(),
        writer=ParquetDatasetWriter(tmp_path),
        catalog=catalog,
        secrets=secrets,
        clock=_StepClock(T1),
        clone=None,
    )
    selector = DatasetSelector(
        source_id="src_pg_it10",
        table=_TABLE,
        namespace=_SCHEMA,
        columns=("order_id", "customer"),
    )

    artifact = materializer.materialize(selector)

    # Датасет пиненён на конкретный epoch с его классом.
    manifest = artifact.manifest
    assert manifest.epoch_id.startswith("epc_")
    assert manifest.epoch_class in ("STRICT", "BEST_EFFORT")
    assert manifest.source_id == "src_pg_it10"
    assert manifest.row_count == 3
    assert manifest.version == 1
    assert manifest.provenance.inputs == ("src_pg_it10", manifest.epoch_id)
    assert Path(artifact.content_path).exists()
    assert len(artifact.checksum) == 64

    # Датасет виден в каталоге под скоупом, пиненный на тот же epoch.
    stored = catalog.list_datasets()
    assert [a.manifest.dataset_id for a in stored] == [manifest.dataset_id]
    assert stored[0].manifest.epoch_id == manifest.epoch_id

    # Ветка отказа: материализация на прошлый epoch без клона отвергается,
    # ничего не записав — датасета без «своего» epoch не появляется.
    with pytest.raises(FaultError) as excinfo:
        materializer.materialize_at(selector, _past_epoch())
    assert excinfo.value.fault.type == "dataset.epoch_not_current"
    after = catalog.list_datasets()
    assert [a.manifest.dataset_id for a in after] == [manifest.dataset_id]

    # Скоуп каталога и epoch согласованы (единый источник истины — реестр).
    assert catalog.scope == TenantScope.for_tenant("tenant_it10")
