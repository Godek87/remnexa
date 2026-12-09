"""Тесты 3.1/3.2/3.4 CH-011: SqlProjection живьём (живой PostgreSQL 17).

Три сценария спеки data-projection, по одному тесту на Scenario (привязка — в
докстрингах):

* 3.1 «Build создаёт артефакт проекции из датасета» — материализованный датасет
  CH-010 → build ЧЕРЕЗ ``ProjectionTypeRegistry`` (адаптер зарегистрирован по
  порту ``DataProjection`` — совместимость с Protocol статически проверяет mypy
  аннотацией ``adapter: DataProjection``) → артефакт с провенансом на
  ``dataset_id``, таблица-проекция читается под скоупом арендатора (RLS), чужой
  скоуп строк не видит;
* 3.2 «Refresh применяет дельту без полного перестроения» — refresh дельтой →
  новая версия: кумулятивный срез содержит строки дельты, прежняя версия
  неизменна, validate нетронутой проекции после refresh положителен;
* 3.4 «Валидация ловит расхождение с источником» — удаление строки из
  проекционной таблицы → validate ловит расхождение счётчиков, ``mismatches``
  перечисляет измерения.

Датасет-источник материализуется реальным конвейером CH-010 (реестр → координатор
epoch → читатель PostgreSQL → Parquet-писатель → каталог под RLS) из живой
таблицы — фикстура повторяет живой паттерн
``tests/integration/test_dataset_materialize_postgres.py``. Проекция строится под
той же ролью приложения (RLS-скоуп, роль без BYPASSRLS); скоуп и резолвер
датасета — зависимости конструктора адаптера (сигнатуры операций строго по
порту G1, fix-раунд 1).

Требует живой PostgreSQL 17: DSN суперпользователя в ``BRAIN_DATA_PG_ADMIN_DSN`` и
роли приложения в ``BRAIN_DATA_PG_APP_DSN`` (по умолчанию локальная БД
``fabric``). Помечен ``integration``; extra ``datasets`` (pyarrow) обязателен.
Свои таблицы/схема снимаются в teardown.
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
    DataDelta,
    DataProjection,
    DatasetArtifact,
    DatasetCatalogService,
    DatasetMaterializer,
    DatasetSelector,
    EpochCoordinator,
    InMemoryEpochStore,
    InMemorySourceStore,
    ParquetDatasetWriter,
    PostgresDatasetCatalogStore,
    PostgresPositionProvider,
    PostgresRowReader,
    ProjectionSpec,
    ProjectionTypeRegistry,
    SourceManifest,
    SourceRegistry,
    SqlProjection,
)
from brain_data.infrastructure.dataset_catalog_store import DATASET_CATALOG_SCHEMA_SQL

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

pytestmark = pytest.mark.integration

pytest.importorskip("pyarrow")

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)

_TENANT = "tenant_it11"
_SCHEMA = "brain_data_ch011_it"
_TABLE = "orders"
_SOURCE_ID = "src_pg_it11"
_PROJECTION_TABLE = "orders_sql_projection"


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


def _manifest() -> SourceManifest:
    return SourceManifest(
        source_id=_SOURCE_ID,
        tenant_id=_TENANT,
        kind="postgresql",
        mode="READ_ONLY",
        credential_ref="pg_orders_ro",
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(_SOURCE_ID,),
            created_at=T1,
        ),
    )


@pytest.fixture()
def projection_db() -> Iterator[str]:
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
                f"INSERT INTO {_SCHEMA}.{_TABLE} (order_id, customer)"  # noqa: S608 — тестовые константы схемы, не пользовательский ввод
                " VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')"
            )
            conn.execute(DATASET_CATALOG_SCHEMA_SQL)
            conn.execute(f"DROP TABLE IF EXISTS {_PROJECTION_TABLE} CASCADE")
            conn.execute(f"GRANT USAGE ON SCHEMA {_SCHEMA} TO brain_app")
            conn.execute(f"GRANT SELECT ON {_SCHEMA}.{_TABLE} TO brain_app")
            # Роль приложения создаёт таблицу-проекцию в public — нужна привилегия.
            conn.execute("GRANT CREATE ON SCHEMA public TO brain_app")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный projection-тест пропущен")
    yield ADMIN_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {_PROJECTION_TABLE} CASCADE")
        conn.execute(
            f"DROP FUNCTION IF EXISTS {_PROJECTION_TABLE}_immutable_guard() CASCADE"
        )
        conn.execute("DROP TABLE IF EXISTS dataset_artifacts")
        conn.execute("DROP FUNCTION IF EXISTS dataset_artifacts_immutable_guard()")
        conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")


def _materialize_dataset(source_dsn: str, tmp_path: Path) -> DatasetArtifact:
    """Материализует датасет-источник реальным конвейером CH-010 (живой PG)."""
    ctx = create_root_context(tenant_id=_TENANT, actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest())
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
        source_id=_SOURCE_ID,
        table=_TABLE,
        namespace=_SCHEMA,
        columns=("order_id", "customer"),
    )
    return materializer.materialize(selector)


def _sql_projection(
    dataset: DatasetArtifact, tenant_id: str = _TENANT
) -> SqlProjection:
    """Собирает адаптер: скоуп, часы и резолвер датасета — зависимости конструктора."""

    def _dataset_for(dataset_id: str) -> DatasetArtifact:
        assert dataset_id == dataset.manifest.dataset_id
        return dataset

    return SqlProjection(
        APP_DSN,
        TenantScope.for_tenant(tenant_id),
        _StepClock(T1).now,
        _dataset_for,
    )


def _spec(dataset: DatasetArtifact) -> ProjectionSpec:
    return ProjectionSpec(
        dataset_id=dataset.manifest.dataset_id,
        projection_type="sql",
        parameters={"projection_id": _PROJECTION_TABLE},
    )


def test_build_creates_projection_artifact_from_dataset(
    projection_db: str, tmp_path: Path
) -> None:
    """Scenario: Build создаёт артефакт проекции из датасета (живой PostgreSQL).

    WHEN для материализованного датасета CH-010 запрошен ``build`` sql-проекции
    ЧЕРЕЗ реестр типов (адаптер зарегистрирован по порту ``DataProjection``) —
    THEN создаётся ProjectionArtifact с провенансом, ссылающимся на ``dataset_id``,
    и версией — AND содержимое проекции доступно потребителю (таблица в PostgreSQL
    читается под скоупом арендатора, RLS; чужой скоуп строк не видит). Каждая
    строка несёт идентификатор исходной записи (``_source_row_id`` из ключей
    discovery).
    """
    dataset = _materialize_dataset(projection_db, tmp_path)
    projection = _sql_projection(dataset)

    # Совместимость с портом — статически (mypy) и структурно (Protocol):
    # адаптер регистрируется в реестре и build идёт ЧЕРЕЗ реестр (Important-1).
    adapter: DataProjection = projection
    registry = ProjectionTypeRegistry()
    registry.register("sql", adapter)
    artifact = registry.build(_spec(dataset), dataset)

    # Артефакт производен по построению: провенанс ссылается на dataset_id.
    assert artifact.dataset_id == dataset.manifest.dataset_id
    assert artifact.provenance.inputs == (dataset.manifest.dataset_id,)
    assert artifact.projection_type == "sql"
    assert artifact.version == 1
    assert artifact.row_count == 3

    # Содержимое проекции доступно под скоупом: строки читаются, каждая несёт
    # идентификатор исходной записи (по ключу discovery order_id).
    rows = projection.read_rows(artifact)
    assert len(rows) == 3
    order_ids = {row.values["order_id"] for row in rows}
    assert order_ids == {"1", "2", "3"}
    for row in rows:
        assert f"order_id={row.values['order_id']!s}" == row.source_row_id

    # Негативная изоляция: чужой tenant-скоуп не видит строк проекции (RLS —
    # чужой арендатор неотличим от «не существует»: пустой результат).
    foreign = _sql_projection(dataset, tenant_id="tenant_other_it11")
    assert foreign.read_rows(artifact) == ()


def test_refresh_appends_delta_as_new_version(
    projection_db: str, tmp_path: Path
) -> None:
    """Scenario: Refresh применяет дельту без полного перестроения (живой PostgreSQL).

    WHEN к существующей проекции применён ``refresh`` с ``DataDelta`` (append-набор
    строк) — THEN возвращается новый ProjectionArtifact следующей версии,
    содержащий строки дельты (кумулятивный срез: строки базы + дельты; в таблицу
    записаны ТОЛЬКО строки дельты — без полного перестроения) — AND прежняя
    версия артефакта неизменна (её срез — те же три записи) — AND validate
    нетронутой проекции после refresh положителен (легитимная проекция не
    проваливается — Important-2 fix-раунда 1).
    """
    dataset = _materialize_dataset(projection_db, tmp_path)
    projection = _sql_projection(dataset)
    v1 = projection.build(_spec(dataset), dataset)

    delta = DataDelta(
        source_epoch=dataset.manifest.epoch_id,
        rows=({"order_id": "4", "customer": "dave"},),
    )
    v2 = projection.refresh(v1, delta)

    # Новая версия следующего номера; кумулятивный счётчик; провенанс на датасет.
    assert v2.version == 2
    assert v2.row_count == 4
    assert v2.dataset_id == v1.dataset_id
    assert v2.provenance.inputs == (dataset.manifest.dataset_id,)

    # Срез новой версии кумулятивен: все 4 строки (база + дельта), счётчик
    # артефакта сходится с чтением (Important-2).
    v2_rows = projection.read_rows(v2)
    assert len(v2_rows) == 4
    assert {row.values["order_id"] for row in v2_rows} == {"1", "2", "3", "4"}

    # Прежняя версия неизменна: её срез — те же три записи.
    v1_rows = projection.read_rows(v1)
    assert len(v1_rows) == 3
    assert {row.values["order_id"] for row in v1_rows} == {"1", "2", "3"}

    # Валидация нетронутой проекции после refresh положительна: кумулятивный
    # счётчик сходится, все исходные записи датасета в проекции, схема та же.
    result = projection.validate(v2)
    assert result.is_valid is True
    assert result.checked_dimensions == ("row_count", "row_identity", "schema")
    assert result.mismatches == ()


def test_validate_catches_row_count_mismatch(
    projection_db: str, tmp_path: Path
) -> None:
    """Scenario: Валидация ловит расхождение с источником (живой PostgreSQL).

    WHEN проекция потеряла строку относительно датасета-источника (строка удалена
    из проекционной таблицы напрямую) — THEN ``validate`` возвращает отрицательный
    ValidationResult с расхождением счётчиков — AND результат перечисляет
    проверенные измерения (счётчики, идентичность, схема).
    """
    dataset = _materialize_dataset(projection_db, tmp_path)
    projection = _sql_projection(dataset)
    artifact = projection.build(_spec(dataset), dataset)

    # Валидная проекция сходится по всем измерениям.
    ok = projection.validate(artifact)
    assert ok.is_valid is True
    assert ok.checked_dimensions == ("row_count", "row_identity", "schema")
    assert ok.mismatches == ()

    # Удаляем строку напрямую под админ-DSN: реальный страж иммутабельности —
    # триггер (не REVOKE), суперпользователь временно отключает его; это
    # тестовая инъекция расхождения, роли приложения этот путь недоступен.
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(f"ALTER TABLE {_PROJECTION_TABLE} DISABLE TRIGGER ALL")
        conn.execute(f"DELETE FROM {_PROJECTION_TABLE} WHERE order_id = '2'")  # noqa: S608 — константное имя таблицы теста
        conn.execute(f"ALTER TABLE {_PROJECTION_TABLE} ENABLE TRIGGER ALL")

    # Валидация ловит расхождение: счётчики и идентичность разошлись, измерения
    # перечислены; результат явно невалиден (не используется молча).
    result = projection.validate(artifact)
    assert result.is_valid is False
    assert result.checked_dimensions == ("row_count", "row_identity", "schema")
    assert any("row_count" in m for m in result.mismatches)
    assert any("row_identity" in m for m in result.mismatches)
