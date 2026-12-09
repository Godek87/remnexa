"""Сквозной e2e-тест приёмки волны 1 (§30 Data_Storage_Fabric, 10 пунктов).

ОДИН живой тест исполняет критерий выхода волны 1 одной цепочкой на реальном
PostgreSQL 17 + pgvector (прецедент — ``test_wave0_e2e.py`` волны 0)::

    таблица PG (FORCE RLS) → реестр источников (CH-007)
        → векторизация full с причиной §18 (CH-012 пайплайн через CH-015)
        → векторная проекция в живом pgvector (CH-012/013)
        → провенанс до снапшота источника (CH-008 epoch + CH-010 датасет)
        → семантический поиск со ссылкой на источник (CH-014)
        → выбор ПРОШЛОГО снапшота (epoch T из PG-стора + датасет версии T
          из PG-каталога) → живой реплей моделью эпохи (CH-015)
        → обе версии индекса различимы и сосуществуют (указатель CH-015 /
          читатель CH-014)
        → права: tenant B изолирован; отзыв права актора A сужает выдачу
          ТЕКУЩИМИ правами и для исторической версии
        → все действия наблюдаемы в живом append-only аудите (CH-003).

Каждый пункт §30 — отдельный assert-блок с комментарием ``# §30 п.N``.

Живые стыки: реестр CH-007 (стор — in-memory эталон, аудит — живой PG),
``PostgresEpochStore`` (CH-008), ``PostgresDatasetCatalogStore`` +
``ParquetDatasetWriter`` (CH-010), ``VectorizationPipeline`` +
``PgVectorBackend`` (CH-012/013), ``SearchService`` + ``SqlVectorIdMapper`` +
``PgPublishedIndexPointer`` (CH-014/015), ``PostgresAuditStore`` (CH-003).
Мокируется ТОЛЬКО embedding-модель (детерминированный ``StubEmbeddingModel``
— прецедент CH-012/014/015: §30 требует пересчёт из снапшота, не конкретную
модель). Прошлый снапшот для реплея ВЫБИРАЕТСЯ из живого PG-каталога CH-010
(артефакт, пиненный на epoch T): продуктовый ``DatasetMaterializer.
materialize_at`` честно требует клон-материализатор CH-009a (brain-storage
заморожен), а хранимый артефакт датасета версии T — и есть снапшот §30 п.6.

Тест уживается с CI: env ``BRAIN_DATA_PG_ADMIN_DSN`` / ``BRAIN_DATA_PG_APP_DSN``
(как существующие integration-тесты), все свои объекты — под UUID-суффиксом
(схема источника, коллекции), чистка в teardown. БЕЗ skip: живой PostgreSQL
обязателен — при недоступной БД тест ПАДАЕТ, а не пропускается (правило
change add-wave1-acceptance-e2e, задача 1.4). Продуктовые таблицы с
фиксированными именами (audit_records, dataset_artifacts, enterprise_epochs,
vector_id_map, index_pointer/index_replay) создаются схем-SQL продукта и
снимаются в teardown — их имена зашиты в продуктовом коде.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import TYPE_CHECKING, cast
from uuid import uuid4

import psycopg
import pytest
from brain_fabric import (
    BrainCapability,
    BrainProvenance,
    CapabilityHealthRegistry,
    FaultError,
    InMemoryRunStore,
    JournalRunEngine,
    PolicyRuntime,
    PostgresAuditStore,
    StubPiiClassifier,
    TenantScope,
    create_root_context,
)
from brain_fabric.infrastructure.postgres_audit import AUDIT_SCHEMA_SQL
from psycopg import sql

from brain_data import (
    DATASET_CATALOG_SCHEMA_SQL,
    EPOCH_SCHEMA_SQL,
    LEXICAL_SEARCH_CAPABILITY,
    VECTOR_ID_MAP_SCHEMA_SQL,
    VECTOR_SEARCH_CAPABILITY,
    BackendProvenanceLookup,
    ChunkingStrategyRegistry,
    DatasetCatalogService,
    DatasetMaterializer,
    DatasetSelector,
    EmbeddingModelRegistry,
    EpochCoordinator,
    InMemoryAllowedEntityResolver,
    InMemoryProjectionRowState,
    InMemorySourceStore,
    InMemoryTombstoneRegistry,
    ModelRegistryQueryEmbedder,
    ParquetDatasetWriter,
    PgLexicalSearchProvider,
    PgPublishedIndexPointer,
    PgVectorBackend,
    PostgresDatasetCatalogStore,
    PostgresEpochStore,
    PostgresPositionProvider,
    PostgresRowReader,
    ProjectionSpec,
    ProvenanceSourceResolver,
    RevectorizationReason,
    RevectorizationRequest,
    RevectorizationService,
    RevectorizationTriggerRegistry,
    SchemaAwareRowEmbedding,
    SearchQuery,
    SearchService,
    SourceManifest,
    SourceRegistry,
    SqlVectorIdMapper,
    StubEmbeddingModel,
    VectorBackendRegistry,
    VectorizationPipeline,
    VectorProjection,
    resolve_vector_source_row,
)
from brain_data.application.vector_backend import BackendCapabilities

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence
    from pathlib import Path

    from brain_fabric.domain.audit import AuditRecord
    from brain_fabric.domain.context import BrainContext

    from brain_data import (
        DatasetArtifact,
        EnterpriseEpoch,
        SearchResponse,
        TriggerType,
        VectorRecord,
    )

pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

# UUID-суффикс прогона: свои объекты БД не пересекаются ни с чем (задача 1.4).
_UID = uuid4().hex[:10]
_SCHEMA = f"brain_data_w1e2e_{_UID}"
_TABLE = "orders"
COL_V1 = f"w1e2e_{_UID}_vec_v1"
COL_CUR = f"w1e2e_{_UID}_vec_cur"
COL_REPLAY = f"w1e2e_{_UID}_vec_replay"
TENANT_A = f"tenant_w1e2e_{_UID}"
TENANT_B = f"{TENANT_A}_b"

SOURCE_ID = f"src_w1e2e_{_UID}"
SUBJECT = "analyst"
BACKEND_NAME = "pgvector"
POLICY_ID = "w1e2e_policy"
STRATEGY = "schema_aware_row_embedding"
CHUNKER_VERSION = "cv1"
MODEL_A = "stub-embed"  # модель эпохи T (пишет v1, ею же идёт реплей)
MODEL_B = "stub-embed-next"  # новая модель текущей версии (триггер §18)
MODEL_VERSION = "v1"
DIMENSION = 8

T0 = datetime(2026, 9, 7, 12, 0, 0, tzinfo=UTC)

# Продуктовые таблицы фиксированных имён (имена зашиты в продуктовом коде) +
# наши UUID-коллекции: всё снимается в teardown.
_OWNED_TABLES = (
    COL_V1,
    COL_CUR,
    COL_REPLAY,
    f"{COL_V1}_lexical",
    f"{COL_CUR}_lexical",
    f"{COL_REPLAY}_lexical",
    "index_pointer",
    "index_replay",
    "vector_id_map",
    "dataset_artifacts",
    "enterprise_epochs",
    "audit_records",
)


class _StepClock:
    """Возрастающие моменты: аудит/провенанс упорядочены и наблюдаемы."""

    def __init__(self, start: datetime) -> None:
        self._start = start
        self._ticks = count()

    def now(self) -> datetime:
        return self._start + timedelta(seconds=next(self._ticks))


class _FixedClock:
    """Часы реестра здоровья: фиксированный момент — heartbeat не просрочен."""

    def now(self) -> datetime:
        return T0


class _StaticSecretStore:
    """Секрет-стор теста: ``credential_ref`` → DSN живого PostgreSQL."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn

    def get(self, credential_ref: str) -> str:
        _ = credential_ref
        return self._dsn


class _CatalogSnapshotMaterializer:
    """Выбор ПРОШЛОГО снапшота из живого PG-каталога CH-010 (§30 п.6).

    Порт ``EpochDatasetMaterializer`` CH-015: возвращает хранимый артефакт
    датасета, пиненный на запрошенный epoch T (тот самый Parquet-снапшот,
    записанный в момент T). Продуктовый ``DatasetMaterializer.materialize_at``
    честно отказывает без клон-материализатора CH-009a (brain-storage
    заморожен) — но §30 п.6 требует именно ВЫБОР прошлого снапшота, а он
    хранится каталогом CH-010 живьём.
    """

    def __init__(self, catalog: DatasetCatalogService) -> None:
        self._catalog = catalog

    def materialize_at(
        self, selector: DatasetSelector, epoch: EnterpriseEpoch
    ) -> DatasetArtifact:
        fingerprint = selector.fingerprint()
        for artifact in self._catalog.list_datasets():
            manifest = artifact.manifest
            if (
                manifest.epoch_id == epoch.id
                and manifest.selector_fingerprint == fingerprint
            ):
                return artifact
        raise LookupError(epoch.id)


@dataclass
class _SearchStack:
    """Собранный живой стек поиска CH-014 + управляемые права/маппинг."""

    service: SearchService
    allowed: InMemoryAllowedEntityResolver
    mapper: SqlVectorIdMapper


@pytest.fixture()
def wave1_db() -> Iterator[str]:
    """Готовит живой PG (источник FORCE RLS + продуктовые таблицы); чистит после.

    БЕЗ skip (задача 1.4): недоступный PostgreSQL или отсутствующий pgvector —
    ПАДЕНИЕ теста, не пропуск.
    """
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        extension = conn.execute(
            "SELECT 1 FROM pg_extension WHERE extname = 'vector'"
        ).fetchone()
        assert extension is not None, "pgvector обязан быть установлен (без skip)"
        conn.execute(f"CREATE SCHEMA {_SCHEMA}")
        conn.execute(
            f"CREATE TABLE {_SCHEMA}.{_TABLE} ("
            "  order_id bigint PRIMARY KEY,"
            "  customer text NOT NULL,"
            "  note text NOT NULL"
            ")"
        )
        # §30 п.1: таблица источника под FORCE ROW LEVEL SECURITY — читать её
        # через роль приложения может только арендатор A (суперпользователь
        # читает для материализации: RLS его не касается по правилам PG).
        conn.execute(f"ALTER TABLE {_SCHEMA}.{_TABLE} ENABLE ROW LEVEL SECURITY")
        conn.execute(f"ALTER TABLE {_SCHEMA}.{_TABLE} FORCE ROW LEVEL SECURITY")
        conn.execute(
            f"CREATE POLICY orders_tenant_a ON {_SCHEMA}.{_TABLE}"
            f" USING (current_setting('app.tenant_id', true) = '{TENANT_A}')"
        )
        conn.execute(f"GRANT USAGE ON SCHEMA {_SCHEMA} TO brain_app")
        conn.execute(f"GRANT SELECT ON {_SCHEMA}.{_TABLE} TO brain_app")
        conn.execute(
            f"INSERT INTO {_SCHEMA}.{_TABLE} (order_id, customer, note)"  # noqa: S608 — тестовые константы схемы, не пользовательский ввод
            " VALUES (1, 'alice', 'loves fresh apples'),"
            " (2, 'bob', 'ships heavy cargo'),"
            " (3, 'carol', 'paints tiny boats')"
        )
        conn.execute(AUDIT_SCHEMA_SQL)
        conn.execute(DATASET_CATALOG_SCHEMA_SQL)
        conn.execute(EPOCH_SCHEMA_SQL)
        conn.execute(VECTOR_ID_MAP_SCHEMA_SQL)
        conn.execute("DROP TABLE IF EXISTS index_pointer")
        conn.execute("DROP TABLE IF EXISTS index_replay")
        conn.execute("GRANT CREATE ON SCHEMA public TO brain_app")
    yield ADMIN_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        for table in _OWNED_TABLES:
            conn.execute(
                sql.SQL("DROP TABLE IF EXISTS {table} CASCADE").format(
                    table=sql.Identifier(table)
                )
            )
        conn.execute("DROP FUNCTION IF EXISTS dataset_artifacts_immutable_guard()")
        conn.execute("DROP FUNCTION IF EXISTS enterprise_epochs_immutable_guard()")
        conn.execute("DROP FUNCTION IF EXISTS audit_records_immutable_guard()")
        conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")


# --- сборка живых стеков ----------------------------------------------------- #


def _projection_factory(
    context: BrainContext,
    backend: PgVectorBackend,
    audit: PostgresAuditStore,
    clock: _StepClock,
    catalog: DatasetCatalogService,
) -> Callable[[str], VectorProjection]:
    """Фабрика ``VectorProjection`` CH-012 по model_id (порт CH-015).

    Каждый вызов собирает живой пайплайн под запрошенную модель (инкремент —
    модель артефакта, full — новая модель, реплей — модель эпохи); датасеты
    разрешаются из живого PG-каталога CH-010.
    """

    def dataset_for(dataset_id: str) -> DatasetArtifact:
        for artifact in catalog.list_datasets():
            if artifact.manifest.dataset_id == dataset_id:
                return artifact
        raise KeyError(dataset_id)

    def projection_for(model_id: str) -> VectorProjection:
        strategies = ChunkingStrategyRegistry()
        strategies.register(STRATEGY, SchemaAwareRowEmbedding(version=CHUNKER_VERSION))
        models = EmbeddingModelRegistry()
        models.register(
            StubEmbeddingModel(
                model_id=model_id, model_version=MODEL_VERSION, dimension=DIMENSION
            )
        )
        pii = StubPiiClassifier()
        pipeline = VectorizationPipeline(
            run_engine=JournalRunEngine(store=InMemoryRunStore()),
            policy_runtime=PolicyRuntime(policy_id=POLICY_ID, pii_classifier=pii),
            pii_classifier=pii,
            strategy_registry=strategies,
            model_registry=models,
            writer=backend,
            audit=audit,
            clock=clock,
        )
        return VectorProjection(
            pipeline=pipeline,
            writer=backend,
            context=context,
            model_id=model_id,
            dataset_for=dataset_for,
        )

    return projection_for


def _build_search_stack(
    context: BrainContext,
    scope: TenantScope,
    backend: PgVectorBackend,
    pointer: PgPublishedIndexPointer,
    audit: PostgresAuditStore,
    clock: _StepClock,
) -> _SearchStack:
    """Собирает живой SearchService CH-014 над продуктовыми PG-адаптерами."""
    mapper = SqlVectorIdMapper(APP_DSN)
    allowed = InMemoryAllowedEntityResolver()
    models = EmbeddingModelRegistry()
    models.register(
        StubEmbeddingModel(
            model_id=MODEL_A, model_version=MODEL_VERSION, dimension=DIMENSION
        )
    )
    models.register(
        StubEmbeddingModel(
            model_id=MODEL_B, model_version=MODEL_VERSION, dimension=DIMENSION
        )
    )
    backend_registry = VectorBackendRegistry()
    backend_registry.register(
        BACKEND_NAME,
        lambda: backend,
        BackendCapabilities(
            filtered_search=True,
            snapshot=True,
            native_tenant_scope=True,
            metric="cosine",
            backend_id_kind="uuid",
        ),
    )
    health = CapabilityHealthRegistry(
        context, clock=_FixedClock(), heartbeat_ttl=timedelta(hours=1)
    )
    health.register(
        BrainCapability(
            name=VECTOR_SEARCH_CAPABILITY,
            owner="storage-runtime",
            fallback_chain=(LEXICAL_SEARCH_CAPABILITY,),
        )
    )
    health.register(
        BrainCapability(name=LEXICAL_SEARCH_CAPABILITY, owner="storage-runtime")
    )
    service = SearchService(
        backend_registry=backend_registry,
        id_mapper=mapper,
        published_pointer=pointer,
        query_embedder=ModelRegistryQueryEmbedder(models),
        policy_runtime=PolicyRuntime(policy_id=POLICY_ID),
        allowed_resolver=allowed,
        health_registry=health,
        lexical_provider=PgLexicalSearchProvider(APP_DSN, scope),
        source_resolver=ProvenanceSourceResolver(
            id_mapper=mapper, provenance=BackendProvenanceLookup(backend)
        ),
        tombstones=InMemoryTombstoneRegistry(),
        audit=audit,
        clock=clock,
    )
    return _SearchStack(service=service, allowed=allowed, mapper=mapper)


# --- малые помощники (комплексность цепочки — в них, asserts — в тесте) ------ #


def _request(
    trigger: TriggerType, details: dict[str, str], *, epoch_id: str | None = None
) -> RevectorizationRequest:
    """Строит запрос ревекторизации с причиной §18 (режим — по реестру)."""
    mode = RevectorizationTriggerRegistry().mode_for(trigger)
    return RevectorizationRequest(
        mode=mode,
        reason=RevectorizationReason(trigger=trigger, details=details),
        epoch_id=epoch_id,
    )


def _spec(dataset: DatasetArtifact, collection: str) -> ProjectionSpec:
    """Спецификация векторной проекции: коллекция версии == projection_id."""
    return ProjectionSpec(
        dataset_id=dataset.manifest.dataset_id,
        projection_type="vector",
        parameters={"projection_id": collection, "strategy": STRATEGY},
    )


def _expose_for_search(
    stack: _SearchStack,
    scope: TenantScope,
    collection: str,
    records: tuple[VectorRecord, ...],
) -> None:
    """Аллоцирует маппинг ID (CH-013, живой PG) и выдаёт subject'у права."""
    for record in records:
        stack.mapper.allocate(scope, collection, record.vector_id)
    stack.allowed.grant(
        scope,
        SUBJECT,
        collection,
        frozenset(record.vector_id for record in records),
    )


def _assert_vectors_physical(
    backend: PgVectorBackend, collection: str, records: tuple[VectorRecord, ...]
) -> None:
    """Каждый вектор физически лежит в pgvector-колонке коллекции."""
    for record in records:
        stored = backend.embedding_of(collection, record.vector_id)
        assert len(stored) == DIMENSION
        assert stored == pytest.approx(record.values, rel=1e-6, abs=1e-7)


def _assert_records_resolve_to_snapshot(
    records: tuple[VectorRecord, ...], dataset: DatasetArtifact, epoch_id: str
) -> None:
    """Каждая запись разрешается к исходной строке датасета и снапшоту T."""
    for record in records:
        assert record.source_version.snapshot_id == epoch_id
        row = resolve_vector_source_row(dataset, record)
        assert row is not None
        assert str(row["order_id"]) == record.source.primary_key["order_id"]


def _source_rows_as(tenant_id: str) -> int:
    """Число строк таблицы источника глазами роли приложения в скоупе tenant."""
    with psycopg.connect(APP_DSN) as conn:
        conn.execute("SELECT set_config('app.tenant_id', %s, false)", (tenant_id,))
        row = conn.execute(
            sql.SQL("SELECT count(*) FROM {schema}.{table}").format(
                schema=sql.Identifier(_SCHEMA), table=sql.Identifier(_TABLE)
            )
        ).fetchone()
    return int(cast("tuple[int]", row)[0])


def _source_row(order_id: str) -> tuple[object, ...] | None:
    """Живая строка источника по PK из ссылки результата поиска."""
    with psycopg.connect(ADMIN_DSN) as conn:
        return conn.execute(
            sql.SQL(
                "SELECT customer, note FROM {schema}.{table} WHERE order_id = %s"
            ).format(schema=sql.Identifier(_SCHEMA), table=sql.Identifier(_TABLE)),
            (int(order_id),),
        ).fetchone()


def _result_pks(response: SearchResponse) -> set[str]:
    """Первичные ключи источника из ссылок результатов поиска."""
    return {
        result.source_record_ref.primary_key["order_id"] for result in response.results
    }


def _result_snapshots(response: SearchResponse) -> set[str]:
    """Идентификаторы снапшотов источника в результатах поиска."""
    return {result.source_version.snapshot_id for result in response.results}


def _result_entities(response: SearchResponse) -> set[str]:
    """Canonical entity_id результатов поиска."""
    return {result.entity_id for result in response.results}


def _values_by_id(
    records: tuple[VectorRecord, ...],
) -> dict[str, tuple[float, ...]]:
    """Карта ``vector_id → координаты`` для сверки пересчёта из снапшота."""
    return {record.vector_id: record.values for record in records}


def _record_of(records: tuple[VectorRecord, ...], order_id: str) -> VectorRecord:
    """Запись вектора конкретной строки источника (по PK провенанса)."""
    return next(
        record
        for record in records
        if record.source.primary_key["order_id"] == order_id
    )


def _audited(
    trail: Sequence[AuditRecord],
    object_type: str,
    *,
    object_id: str | None = None,
    **expected: object,
) -> bool:
    """Есть ли в аудите запись типа с совпадающим содержимым ``after``."""
    return any(
        record.object_type == object_type
        and record.result == "success"
        and (object_id is None or record.object_id == object_id)
        and record.after is not None
        and all(record.after.get(key) == value for key, value in expected.items())
        for record in trail
    )


def _mutate_source() -> None:
    """Меняет источник ПОСЛЕ снапшота T: правка записи 1 + новая запись 4."""
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(
            sql.SQL(
                "UPDATE {schema}.{table} SET note = 'now hates apples'"
                " WHERE order_id = 1"
            ).format(schema=sql.Identifier(_SCHEMA), table=sql.Identifier(_TABLE))
        )
        conn.execute(
            sql.SQL(
                "INSERT INTO {schema}.{table} (order_id, customer, note)"
                " VALUES (4, 'dave', 'sails big ships')"
            ).format(schema=sql.Identifier(_SCHEMA), table=sql.Identifier(_TABLE))
        )


# --- сам сквозной тест -------------------------------------------------------- #


def test_wave1_acceptance_criteria_end_to_end(wave1_db: str, tmp_path: Path) -> None:
    """Критерий выхода волны 1 (§30, 10 пунктов) — одной живой цепочкой.

    Каждый пункт §30 закрыт отдельным assert-блоком (``# §30 п.N``); шаги
    строго последовательны — артефакт каждого шага является входом следующего
    (дефекты стыков не маскируются раздельными тестами).
    """
    assert wave1_db
    scope_a = TenantScope.for_tenant(TENANT_A)
    context_a = create_root_context(tenant_id=TENANT_A, actor="data_admin")
    clock = _StepClock(T0)
    audit = PostgresAuditStore(APP_DSN)  # живой append-only аудит CH-003

    registry = SourceRegistry(
        context=context_a, store=InMemorySourceStore(), audit=audit, clock=clock
    )
    registered = registry.register(
        SourceManifest(
            source_id=SOURCE_ID,
            tenant_id=TENANT_A,
            kind="postgresql",
            mode="READ_ONLY",
            credential_ref="pg_w1e2e_ro",
            provenance=BrainProvenance(
                source="registration",
                producer="brain-data",
                inputs=(SOURCE_ID,),
                created_at=T0,
            ),
        )
    )

    # §30 п.1: таблица PG под FORCE RLS зарегистрирована в реестре источников
    # (CH-007): манифест читается из реестра, незарегистрированный источник
    # отвергается, RLS на таблице — принудительный (relforcerowsecurity).
    assert registered.source_id == SOURCE_ID
    assert registry.get(SOURCE_ID).kind == "postgresql"
    assert registry.get(SOURCE_ID).mode == "READ_ONLY"
    with pytest.raises(FaultError) as unregistered:
        registry.get("src_ghost")
    assert unregistered.value.fault.type == "source.not_registered"
    with psycopg.connect(ADMIN_DSN) as conn:
        rls = conn.execute(
            "SELECT relrowsecurity, relforcerowsecurity FROM pg_class"
            " WHERE oid = %s::regclass",
            (f"{_SCHEMA}.{_TABLE}",),
        ).fetchone()
    assert rls == (True, True)

    # Живой конвейер CH-008/010: epoch в PG-сторе, каталог датасетов в PG.
    secrets = _StaticSecretStore(ADMIN_DSN)
    epoch_store = PostgresEpochStore(APP_DSN)
    coordinator = EpochCoordinator(
        registry=registry,
        providers={"postgresql": PostgresPositionProvider()},
        secrets=secrets,
        store=epoch_store,
        clock=clock,
        per_source_timeout_seconds=10.0,
    )
    catalog = DatasetCatalogService(
        context=context_a,
        store=PostgresDatasetCatalogStore(APP_DSN),
        audit=audit,
        clock=clock,
    )
    materializer = DatasetMaterializer(
        registry=registry,
        coordinator=coordinator,
        reader=PostgresRowReader(),
        writer=ParquetDatasetWriter(tmp_path),
        catalog=catalog,
        secrets=secrets,
        clock=clock,
        clone=None,
    )
    selector = DatasetSelector(
        source_id=SOURCE_ID,
        table=_TABLE,
        namespace=_SCHEMA,
        columns=("order_id", "customer", "note"),
    )
    dataset_v1 = materializer.materialize(selector)
    epoch1_id = dataset_v1.manifest.epoch_id

    backend = PgVectorBackend(APP_DSN, scope_a)
    pointer = PgPublishedIndexPointer(APP_DSN, scope_a)
    projection_for = _projection_factory(context_a, backend, audit, clock, catalog)
    revectorizer = RevectorizationService(
        projection_for=projection_for,
        backend=backend,
        backend_name=BACKEND_NAME,
        pointer=pointer,
        tombstones=InMemoryTombstoneRegistry(),
        materializer=_CatalogSnapshotMaterializer(catalog),
        policy_runtime=PolicyRuntime(
            policy_id=POLICY_ID, pii_classifier=StubPiiClassifier()
        ),
        row_state=InMemoryProjectionRowState(),
        audit=audit,
        clock=clock,
    )

    initial_request = _request(
        "embedding_model_changed", {"model": f"none->{MODEL_A}:{MODEL_VERSION}"}
    )
    artifact_v1 = revectorizer.rebuild_full(
        spec=_spec(dataset_v1, COL_V1),
        dataset=dataset_v1,
        model_id=MODEL_A,
        request=initial_request,
        context=context_a,
    )
    version_v1 = pointer.visible(scope_a)

    # §30 п.2: векторизация запрошена пайплайном CH-012 в режиме full с
    # записанной причиной §18 (CH-015): причина разрешима из провенанса
    # артефакта и lineage опубликованной версии.
    assert initial_request.mode == "full"
    assert initial_request.reason.trigger == "embedding_model_changed"
    marker_v1 = initial_request.reason.provenance_marker()
    assert marker_v1 in artifact_v1.provenance.inputs
    assert marker_v1 in version_v1.lineage
    assert artifact_v1.strategy == STRATEGY
    assert artifact_v1.model.model_id == MODEL_A

    # §30 п.3: векторная проекция ПОСТРОЕНА — по вектору на каждую запись,
    # физически в живой pgvector-таблице (CH-012/013), validate сходится.
    records_v1 = backend.records(COL_V1)
    assert artifact_v1.projection_type == "vector"
    assert artifact_v1.vector_count == 3
    assert backend.count(COL_V1) == 3
    assert {r.source.primary_key["order_id"] for r in records_v1} == {"1", "2", "3"}
    _assert_vectors_physical(backend, COL_V1, records_v1)
    validation = projection_for(MODEL_A).validate(artifact_v1)
    assert validation.is_valid is True

    # §30 п.4: провенанс ПОЛОН — lineage от вектора до снапшота источника:
    # артефакт → dataset_id + epoch_id; каждая запись → исходная строка
    # датасета; epoch T лежит в живом PG-сторе CH-008 с позицией источника.
    assert dataset_v1.manifest.dataset_id in artifact_v1.provenance.inputs
    assert epoch1_id in artifact_v1.provenance.inputs
    assert f"snapshot:{epoch1_id}" in version_v1.lineage
    _assert_records_resolve_to_snapshot(records_v1, dataset_v1, epoch1_id)
    epoch_v1 = {epoch.id: epoch for epoch in epoch_store.read(scope_a)}[epoch1_id]
    assert epoch_v1.tenant_id == TENANT_A
    assert epoch_v1.positions[0].source_id == SOURCE_ID
    assert epoch_v1.positions[0].kind == "pg_lsn"

    # §30 п.5: семантический поиск возвращает результат СО ССЫЛКОЙ НА
    # ИСТОЧНИК (CH-014): каждая ссылка разрешается к живой строке таблицы PG.
    search = _build_search_stack(context_a, scope_a, backend, pointer, audit, clock)
    _expose_for_search(search, scope_a, COL_V1, records_v1)
    response_v1 = search.service.search(
        SearchQuery(text="alice loves fresh apples", k=10, subject=SUBJECT),
        context_a,
    )
    assert response_v1.provider == "vector"
    assert response_v1.degraded is False
    assert response_v1.index_version == version_v1.index_version
    assert response_v1.results
    assert _result_pks(response_v1) == {"1", "2", "3"}
    top = response_v1.results[0]
    assert top.source_record_ref.system == SOURCE_ID
    assert top.source_record_ref.database == _SCHEMA
    assert top.source_record_ref.table == _TABLE
    assert top.lineage[-1] == f"snapshot:{epoch1_id}"
    live_row = _source_row(top.source_record_ref.primary_key["order_id"])
    assert live_row is not None  # ссылка ведёт к реальной строке источника

    # Источник живёт дальше: правка записи 1 + новая запись 4; текущая версия
    # пересобирается full по триггеру §18 «смена embedding-модели» (A → B).
    _mutate_source()
    dataset_v2 = materializer.materialize(selector)
    epoch2_id = dataset_v2.manifest.epoch_id
    current_request = _request(
        "embedding_model_changed",
        {"model": f"{MODEL_A}:{MODEL_VERSION}->{MODEL_B}:{MODEL_VERSION}"},
    )
    artifact_cur = revectorizer.rebuild_full(
        spec=_spec(dataset_v2, COL_CUR),
        dataset=dataset_v2,
        model_id=MODEL_B,
        request=current_request,
        context=context_a,
    )
    version_cur = pointer.visible(scope_a)
    assert artifact_cur.vector_count == 4
    assert version_cur.index_version != version_v1.index_version

    # §30 п.6: выбирается ПРОШЛЫЙ снапшот: epoch T — из живого PG-стора
    # CH-008, датасет версии T — из живого PG-каталога CH-010 (пиненный на T).
    assert epoch2_id != epoch1_id
    assert dataset_v2.manifest.version == 2
    dataset_t = {
        artifact.manifest.epoch_id: artifact for artifact in catalog.list_datasets()
    }[epoch1_id]
    assert dataset_t.manifest.version == 1
    assert dataset_t.manifest.dataset_id == dataset_v1.manifest.dataset_id
    assert dataset_t.checksum == dataset_v1.checksum
    epoch_t = {epoch.id: epoch for epoch in epoch_store.read(scope_a)}[epoch1_id]
    assert epoch_t.id == epoch1_id

    # §30 п.7: эмбеддинги ПЕРЕСЧИТЫВАЮТСЯ из этого снапшота — живой реплей
    # CH-015 моделью ТОЙ эпохи (MODEL_A): пайплайн реально гоняется над
    # Parquet-снапшотом T и пишет отдельную коллекцию.
    replay_request = _request(
        "historical_replay_requested", {"as_of": epoch1_id}, epoch_id=epoch1_id
    )
    replay_version = revectorizer.replay(
        selector=selector,
        spec=_spec(dataset_t, COL_REPLAY),
        epoch=epoch_t,
        epoch_model_id=MODEL_A,
        request=replay_request,
        context=context_a,
    )
    replay_records = backend.records(COL_REPLAY)
    assert backend.count(COL_REPLAY) == 3  # записи 4 в снапшоте T не было
    assert _values_by_id(replay_records) == _values_by_id(records_v1)
    assert {r.source_version.snapshot_id for r in replay_records} == {epoch1_id}
    assert replay_version.model_ref.model_id == MODEL_A  # модель эпохи T
    assert f"epoch:{epoch1_id}" in replay_version.lineage
    assert replay_request.reason.provenance_marker() in replay_version.lineage

    # §30 п.8: ОБЕ версии индекса различимы и сосуществуют: указатель CH-015
    # отдаёт текущую и реплей-версии раздельно, читатель CH-014 исполняет
    # поиск по каждой; содержимое версий различно (запись 1 менялась после T).
    assert pointer.visible(scope_a) == version_cur
    assert pointer.replay(scope_a, epoch1_id) == replay_version
    assert replay_version.index_version != version_cur.index_version
    assert version_cur.collection == COL_CUR
    assert replay_version.collection == COL_REPLAY
    assert backend.count(COL_CUR) == 4
    assert backend.count(COL_REPLAY) == 3
    records_cur = backend.records(COL_CUR)
    _expose_for_search(search, scope_a, COL_CUR, records_cur)
    _expose_for_search(search, scope_a, COL_REPLAY, replay_records)
    current_response = search.service.search(
        SearchQuery(text="orders", k=10, subject=SUBJECT), context_a
    )
    assert current_response.index_version == version_cur.index_version
    assert _result_pks(current_response) == {"1", "2", "3", "4"}
    assert _result_snapshots(current_response) == {epoch2_id}
    historical_response = search.service.search(
        SearchQuery(text="orders", k=10, subject=SUBJECT, as_of_epoch=epoch1_id),
        context_a,
    )
    assert historical_response.index_version == replay_version.index_version
    assert _result_pks(historical_response) == {"1", "2", "3"}
    assert _result_snapshots(historical_response) == {epoch1_id}
    cur_order1 = _record_of(records_cur, "1")
    replay_order1 = _record_of(replay_records, "1")
    assert cur_order1.values != replay_order1.values  # версии различимы содержимым

    # §30 п.9 (а): права сохранены — tenant B не видит ни ДАННЫХ (RLS
    # источника), ни ИНДЕКСА (RLS коллекций), ни РЕЗУЛЬТАТОВ/ВЕРСИЙ
    # (указатель/маппер/каталог/epoch/аудит пусты для B).
    scope_b = TenantScope.for_tenant(TENANT_B)
    assert _source_rows_as(TENANT_A) == 4  # роль приложения в скоупе A видит
    assert _source_rows_as(TENANT_B) == 0  # блокирует именно RLS, не привилегии
    backend_b = PgVectorBackend(APP_DSN, scope_b)
    assert backend_b.count(COL_V1) == 0
    assert backend_b.count(COL_CUR) == 0
    assert backend_b.count(COL_REPLAY) == 0
    assert backend_b.records(COL_CUR) == ()
    pointer_b = PgPublishedIndexPointer(APP_DSN, scope_b)
    with pytest.raises(FaultError) as b_visible:
        pointer_b.visible(scope_b)
    assert b_visible.value.fault.type == "search.provider_unavailable"
    with pytest.raises(FaultError) as b_replay:
        pointer_b.replay(scope_b, epoch1_id)
    assert b_replay.value.fault.type == "search.epoch_unresolved"
    with pytest.raises(FaultError) as b_mapping:
        search.mapper.backend_id_of(scope_b, COL_CUR, cur_order1.vector_id)
    assert b_mapping.value.fault.type == "vector_id.mapping_missing"
    assert PostgresEpochStore(APP_DSN).read(scope_b) == []
    assert PostgresDatasetCatalogStore(APP_DSN).read(scope_b) == []
    assert audit.read(scope_b) == []

    # §30 п.9 (б): отзыв права у актора A сужает выдачу ТЕКУЩИМИ правами даже
    # для ИСТОРИЧЕСКОЙ версии: до отзыва запись 1 в реплей-выдаче есть, после
    # отзыва — нет (сам индекс не тронут: сузились права, не данные).
    revoked_entity = replay_order1.vector_id
    assert revoked_entity in _result_entities(historical_response)
    search.allowed.revoke(scope_a, SUBJECT, COL_REPLAY, revoked_entity)
    narrowed_response = search.service.search(
        SearchQuery(text="orders", k=10, subject=SUBJECT, as_of_epoch=epoch1_id),
        context_a,
    )
    assert narrowed_response.index_version == replay_version.index_version
    assert revoked_entity not in _result_entities(narrowed_response)
    assert _result_pks(narrowed_response) == {"2", "3"}
    assert backend.count(COL_REPLAY) == 3  # данные на месте — сузились права

    # §30 п.10: все действия наблюдаемы в живом append-only аудите CH-003 —
    # проверка ПО СОДЕРЖИМОМУ записей (не по счётчику): регистрация,
    # векторизация с причиной, публикация (старая→новая версия), реплей, поиск.
    trail = audit.read(scope_a)
    assert _audited(trail, "data_source", object_id=SOURCE_ID)
    assert _audited(  # векторизация v1 с причиной §18 + публикация первой версии
        trail,
        "revectorization",
        object_id=COL_V1,
        trigger="embedding_model_changed",
        mode="full",
        old_index_version=None,
        new_index_version=version_v1.index_version,
        epoch=epoch1_id,
    )
    assert _audited(  # публикация текущей версии: старая→новая наблюдаема
        trail,
        "revectorization",
        object_id=COL_CUR,
        mode="full",
        old_index_version=version_v1.index_version,
        new_index_version=version_cur.index_version,
        epoch=epoch2_id,
    )
    assert _audited(  # реплей из прошлого epoch с причиной §18
        trail,
        "revectorization",
        object_id=COL_REPLAY,
        trigger="historical_replay_requested",
        mode="replay",
        new_index_version=replay_version.index_version,
        epoch=epoch1_id,
    )
    assert _audited(  # поиск по текущей версии
        trail,
        "semantic_search",
        subject=SUBJECT,
        provider="vector",
        degraded=False,
        index_version=version_v1.index_version,
        as_of_epoch=None,
    )
    assert _audited(  # исторический поиск по реплей-версии
        trail,
        "semantic_search",
        subject=SUBJECT,
        index_version=replay_version.index_version,
        as_of_epoch=epoch1_id,
    )
    assert _audited(  # регистрация датасетов обоих снапшотов (CH-010)
        trail, "dataset", object_id=dataset_v1.manifest.dataset_id
    )
    assert _audited(trail, "dataset", object_id=dataset_v2.manifest.dataset_id)
