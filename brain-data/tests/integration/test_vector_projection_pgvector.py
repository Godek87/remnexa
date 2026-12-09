"""Тесты 4.1/4.8 CH-012: векторная проекция живьём (PostgreSQL 17 + pgvector).

Два сценария спеки vectorization-runtime, по одному тесту на Scenario (привязка
— в докстрингах):

* 4.1 «Build строит векторную проекцию из датасета» — материализованный датасет
  CH-010 → build ЧЕРЕЗ ``ProjectionTypeRegistry`` (``VectorProjection``
  зарегистрирован как тип ``vector`` по порту ``DataProjection``) → полный
  13-шаговый пайплайн → :class:`VectorProjectionArtifact` с провенансом на
  ``dataset_id`` (+ epoch), по вектору на каждую запись в живой
  pgvector-таблице под RLS-скоупом; артефакт — не канонический источник
  (INV-DATA-002);
* 4.8 «Вектор разрешается обратно в исходную запись (INV-DATA-009)» — по
  ``VectorRecord.source``/``source_version`` из pgvector-таблицы находится
  исходная запись артефакта датасета (:func:`resolve_vector_source_row`,
  паттерн ``resolve_source_row`` CH-011), а обход ``provenance.inputs``
  доводит до идентификатора снапшота (``manifest.epoch_id``).

Датасет-источник материализуется реальным конвейером CH-010 (фикстура — живой
паттерн ``test_sql_projection_postgres.py``); писатель векторов —
:class:`PgVectorWriter` (живой pgvector 0.8.6). Живой прогон ОБЯЗАН исполняться
(правило проекта «скипается = не готово»); skip-паттерн — только для окружений
без extension (проверка через ``pg_extension``, design.md «Открытые вопросы»
п. 2) или без самого PostgreSQL.

Требует живой PostgreSQL 17 c extension ``vector``: DSN суперпользователя в
``BRAIN_DATA_PG_ADMIN_DSN`` и роли приложения в ``BRAIN_DATA_PG_APP_DSN``
(по умолчанию локальная БД ``fabric``). Помечен ``integration``; extra
``datasets`` (pyarrow) обязателен. Свои таблицы/схема снимаются в teardown.
"""

import os
from datetime import UTC, datetime
from itertools import count
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import (
    BrainContext,
    BrainProvenance,
    FaultError,
    InMemoryAuditStore,
    InMemoryRunStore,
    JournalRunEngine,
    PolicyRuntime,
    StubPiiClassifier,
    TenantScope,
    create_root_context,
)

from brain_data import (
    ChunkingStrategyRegistry,
    DataProjection,
    DatasetArtifact,
    DatasetCatalogService,
    DatasetMaterializer,
    DatasetSelector,
    EmbeddingModelRegistry,
    EpochCoordinator,
    InMemoryEpochStore,
    InMemorySourceStore,
    ParquetDatasetWriter,
    PgVectorWriter,
    PostgresDatasetCatalogStore,
    PostgresPositionProvider,
    PostgresRowReader,
    ProjectionSpec,
    ProjectionTypeRegistry,
    SchemaAwareRowEmbedding,
    SourceManifest,
    SourceRegistry,
    StubEmbeddingModel,
    VectorizationPipeline,
    VectorProjection,
    VectorProjectionArtifact,
    ensure_canonical_source,
    resolve_vector_source_row,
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

T1 = datetime(2026, 9, 4, 12, 0, 0, tzinfo=UTC)

_TENANT = "tenant_it12"
_SCHEMA = "brain_data_ch012_it"
_TABLE = "orders"
_SOURCE_ID = "src_pg_it12"
_COLLECTION = "orders_vector_projection"
_MODEL_ID = "stub-embed"
_DIMENSION = 8
_STRATEGY = "schema_aware_row_embedding"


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
def pgvector_db() -> Iterator[str]:
    """Готовит живой PG: extension vector, таблица-источник, каталог; снимает после."""
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            extension = conn.execute(
                "SELECT 1 FROM pg_extension WHERE extname = 'vector'"
            ).fetchone()
            if extension is None:
                pytest.skip(
                    "extension pgvector не установлен в БД — живой тест CH-012 "
                    "исполним только с pgvector (см. design.md «Открытые вопросы»)"
                )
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
            conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
            conn.execute(f"GRANT USAGE ON SCHEMA {_SCHEMA} TO brain_app")
            conn.execute(f"GRANT SELECT ON {_SCHEMA}.{_TABLE} TO brain_app")
            # Роль приложения создаёт таблицу коллекции в public — привилегия.
            conn.execute("GRANT CREATE ON SCHEMA public TO brain_app")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный pgvector-тест пропущен")
    yield ADMIN_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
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


def _vector_stack(
    dataset: DatasetArtifact,
) -> tuple[VectorProjection, PgVectorWriter, BrainContext]:
    """Собирает живой стек CH-012: пайплайн + PgVectorWriter + адаптер проекции."""
    context = create_root_context(tenant_id=_TENANT, actor="data_admin")
    scope = TenantScope.for_tenant(_TENANT)
    writer = PgVectorWriter(APP_DSN, scope)

    strategies = ChunkingStrategyRegistry()
    strategies.register(_STRATEGY, SchemaAwareRowEmbedding(version="cv1"))
    models = EmbeddingModelRegistry()
    models.register(StubEmbeddingModel(model_id=_MODEL_ID, dimension=_DIMENSION))
    pii = StubPiiClassifier()
    pipeline = VectorizationPipeline(
        run_engine=JournalRunEngine(store=InMemoryRunStore()),
        policy_runtime=PolicyRuntime(policy_id="vec_policy_it", pii_classifier=pii),
        pii_classifier=pii,
        strategy_registry=strategies,
        model_registry=models,
        writer=writer,
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
        batch_size=2,
    )

    def _dataset_for(dataset_id: str) -> DatasetArtifact:
        assert dataset_id == dataset.manifest.dataset_id
        return dataset

    projection = VectorProjection(
        pipeline=pipeline,
        writer=writer,
        context=context,
        model_id=_MODEL_ID,
        dataset_for=_dataset_for,
    )
    return projection, writer, context


def _spec(dataset: DatasetArtifact) -> ProjectionSpec:
    return ProjectionSpec(
        dataset_id=dataset.manifest.dataset_id,
        projection_type="vector",
        parameters={"projection_id": _COLLECTION, "strategy": _STRATEGY},
    )


def test_build_creates_vector_projection_from_dataset(
    pgvector_db: str, tmp_path: Path
) -> None:
    """Scenario: Build строит векторную проекцию из датасета (живой pgvector).

    WHEN для материализованного датасета запрошена векторизация допущенных
    колонок стратегией ``schema_aware_row_embedding`` (build ЧЕРЕЗ реестр
    типов: ``VectorProjection`` зарегистрирован как тип ``vector`` по порту
    ``DataProjection``) — THEN создаётся ``VectorProjectionArtifact`` с
    провенансом на dataset_id и версией, содержащий по вектору на каждую
    допущенную запись (векторы физически в pgvector-таблице под RLS-скоупом)
    — AND артефакт зарегистрирован как проекция типа ``vector`` (не
    канонический источник, INV-DATA-002).
    """
    dataset = _materialize_dataset(pgvector_db, tmp_path)
    projection, writer, _context = _vector_stack(dataset)

    # Совместимость с портом — статически (mypy) и структурно (Protocol):
    # адаптер регистрируется как тип vector, build идёт ЧЕРЕЗ реестр типов.
    adapter: DataProjection = projection
    registry = ProjectionTypeRegistry()
    registry.register("vector", adapter)
    assert registry.is_registered("vector")
    artifact = registry.build(_spec(dataset), dataset)

    # Артефакт векторной проекции: тип vector, версия, провенанс на dataset_id
    # и epoch (запись шага 13 Lineage Recorder), модель и версия (INV-DATA-005).
    assert isinstance(artifact, VectorProjectionArtifact)
    assert artifact.projection_type == "vector"
    assert artifact.version == 1
    assert artifact.dataset_id == dataset.manifest.dataset_id
    assert artifact.provenance.inputs == (
        dataset.manifest.dataset_id,
        dataset.manifest.epoch_id,
    )
    assert artifact.strategy == _STRATEGY
    assert artifact.model.model_id == _MODEL_ID
    assert artifact.model.model_version == "v1"
    assert artifact.dimension == _DIMENSION

    # По вектору на каждую допущенную запись — физически в pgvector-таблице:
    # счётчик, полный провенанс каждой записи и вектор в колонке vector(8).
    assert artifact.vector_count == 3
    assert writer.count(_COLLECTION) == 3
    records = writer.records(_COLLECTION)
    assert {r.source.primary_key["order_id"] for r in records} == {"1", "2", "3"}
    for record in records:
        stored = writer.embedding_of(_COLLECTION, record.vector_id)
        assert len(stored) == _DIMENSION
        # pgvector хранит float4 — сверка с точностью одинарной точности.
        assert stored == pytest.approx(record.values, rel=1e-6, abs=1e-7)
        assert record.embedding.model_id == _MODEL_ID
        assert record.source_version.snapshot_id == dataset.manifest.epoch_id

    # Валидация счётчиков: бэкенд сходится с артефактом и датасетом.
    result = projection.validate(artifact)
    assert result.is_valid is True
    assert result.checked_dimensions == ("vector_count", "dataset_coverage")

    # INV-DATA-002: артефакт проекции — не канонический источник.
    with pytest.raises(FaultError) as excinfo:
        ensure_canonical_source(artifact)
    assert excinfo.value.fault.type == "projection.not_canonical"

    # Негативная изоляция: чужой tenant-скоуп не видит векторов (RLS).
    foreign = PgVectorWriter(APP_DSN, TenantScope.for_tenant("tenant_other_it12"))
    assert foreign.count(_COLLECTION) == 0


def test_vector_resolves_back_to_source_row_and_snapshot(
    pgvector_db: str, tmp_path: Path
) -> None:
    """Scenario: Вектор разрешается обратно в исходную запись (INV-DATA-009).

    WHEN из векторной проекции взят произвольный ``VectorRecord`` (прочитан из
    живой pgvector-таблицы) — THEN по его провенансу (``source`` /
    ``source_version``) находится исходная запись датасета (по PK и
    source_version; ``resolve_vector_source_row`` — паттерн
    ``resolve_source_row`` CH-011) — AND обход ``provenance.inputs`` доводит до
    идентификатора снапшота источника (артефакт → dataset_id → манифест →
    epoch_id == ``source_version.snapshot_id``).
    """
    dataset = _materialize_dataset(pgvector_db, tmp_path)
    projection, writer, _context = _vector_stack(dataset)
    artifact = projection.build(_spec(dataset), dataset)

    # Произвольный вектор из бэкенда (полный VectorRecord восстановлен из
    # pgvector-таблицы — провенанс живёт рядом с вектором).
    record = writer.records(_COLLECTION)[1]

    # Вектор → исходная запись: по PK провенанса находится строка артефакта
    # датасета, значения сходятся с источником.
    row = resolve_vector_source_row(dataset, record)
    assert row is not None
    assert str(row["order_id"]) == record.source.primary_key["order_id"]
    assert row["customer"] in {"alice", "bob", "carol"}

    # Вектор → версия датасета → снапшот: source_version записи несёт epoch
    # датасета, а обход provenance.inputs (артефакт → датасет → манифест)
    # доводит до того же идентификатора снапшота (INV-DATA-009).
    assert record.source_version.snapshot_id == dataset.manifest.epoch_id
    assert dataset.manifest.dataset_id in artifact.provenance.inputs
    assert dataset.manifest.epoch_id in artifact.provenance.inputs
    assert dataset.manifest.epoch_id in dataset.manifest.provenance.inputs

    # Контроль ложного разрешения: чужой PK не разрешается в строку.
    fake = record.model_copy(
        update={
            "source": record.source.model_copy(
                update={"primary_key": {"order_id": "999"}}
            )
        }
    )
    assert resolve_vector_source_row(dataset, fake) is None
