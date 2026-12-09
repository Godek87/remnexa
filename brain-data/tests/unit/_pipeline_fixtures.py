"""Общие построители фикстур пайплайна векторизации (CH-012, не тест-модуль).

Имя с ведущим подчёркиванием — pytest не собирает модуль как тесты. Держит
сборку :class:`VectorizationPipeline` со всеми портами (RunEngine CH-005, policy
CH-003, реестры, writer, аудит, часы) и типовой вход, чтобы пять тест-файлов
CH-012 не дублировали одну и ту же обвязку.
"""

from __future__ import annotations

from datetime import UTC, datetime

from brain_fabric import (
    BrainContext,
    InMemoryAuditStore,
    InMemoryRunStore,
    JournalRunEngine,
    PolicyRuntime,
    StubPiiClassifier,
    create_root_context,
)

from brain_data import (
    ChunkingStrategyRegistry,
    DatasetRow,
    EmbeddingModelRegistry,
    InMemoryVectorWriter,
    SchemaAwareRowEmbedding,
    StubEmbeddingModel,
    VectorizationInput,
    VectorizationPipeline,
    VectorizationRequest,
    VectorSourceVersion,
)

TENANT = "tenant_a"
DATASET_ID = "ds_customers"
COLLECTION = "customers_vec"
STRATEGY = "schema_aware_row_embedding"
CHUNKER_VERSION = "cv1"
SNAPSHOT_ID = "epc_2026_09_04"
SCHEMA_COLUMNS = ("customer_id", "full_name", "city", "email")


class _FixedClock:
    """Часы фиксированного момента (детерминизм провенанса в тестах)."""

    def now(self) -> datetime:
        """Возвращает фиксированный момент UTC."""
        return datetime(2026, 9, 4, 12, 0, 0, tzinfo=UTC)


def make_context() -> BrainContext:
    """Строит корневой контекст арендатора для прогона пайплайна."""
    return create_root_context(tenant_id=TENANT, actor="data_admin")


def make_source(row_count: int = 3) -> VectorizationInput:
    """Строит вход пайплайна: строки датасета, схема, версия источника.

    Колонка ``email`` — PII (для сценариев исключения); ``customer_id`` — PK.
    """
    rows = tuple(
        DatasetRow(
            values={
                "customer_id": index,
                "full_name": f"Person {index}",
                "city": "Berlin",
                "email": f"person{index}@example.com",
            },
            primary_key={"customer_id": str(index)},
        )
        for index in range(row_count)
    )
    return VectorizationInput(
        dataset_id=DATASET_ID,
        system="postgresql",
        database="crm",
        table="customers",
        schema_columns=SCHEMA_COLUMNS,
        source_version=VectorSourceVersion(snapshot_id=SNAPSHOT_ID, lsn="0/1A2B3C"),
        rows=rows,
    )


def make_request(
    *, target_collection: str = COLLECTION, columns: tuple[str, ...] = ()
) -> VectorizationRequest:
    """Строит запрос векторизации на стратегию ``schema_aware_row_embedding``."""
    return VectorizationRequest(
        dataset_id=DATASET_ID,
        columns=columns,
        strategy=STRATEGY,
        target_backend="pgvector",
        target_collection=target_collection,
        mode="full",
    )


def build_pipeline(
    *,
    pii_columns: tuple[str, ...] = (),
    forbidden_columns: tuple[str, ...] = (),
    denied_tenants: tuple[str, ...] = (),
    model_id: str = "stub-embed",
    model_version: str = "v1",
    dimension: int = 8,
    register_strategy: bool = True,
    register_model: bool = True,
    batch_size: int = 32,
    run_engine: JournalRunEngine | None = None,
    writer: InMemoryVectorWriter | None = None,
    audit: InMemoryAuditStore | None = None,
) -> tuple[
    VectorizationPipeline, InMemoryVectorWriter, InMemoryAuditStore, JournalRunEngine
]:
    """Собирает пайплайн со всеми портами; возвращает его и наблюдаемые хранилища.

    Args:
        pii_columns: колонки, классифицируемые как PII (StubPiiClassifier).
        forbidden_columns: column-level запреты политики.
        denied_tenants: tenant-level запреты политики.
        model_id / model_version / dimension: параметры стаб-модели.
        register_strategy: регистрировать ли стратегию (False — для негативного
            сценария незарегистрированной стратегии).
        register_model: регистрировать ли модель (False — для негативного
            сценария незарегистрированной модели).
        batch_size: размер батча Batch Embedding / Vector Writer.
        run_engine / writer / audit: переиспользуемые порты (durability/детерминизм).

    Returns:
        Кортеж (pipeline, writer, audit, run_engine).
    """
    audit = audit or InMemoryAuditStore()
    writer = writer or InMemoryVectorWriter()
    run_engine = run_engine or JournalRunEngine(store=InMemoryRunStore())

    strategies = ChunkingStrategyRegistry()
    if register_strategy:
        strategies.register(STRATEGY, SchemaAwareRowEmbedding(version=CHUNKER_VERSION))

    models = EmbeddingModelRegistry()
    if register_model:
        models.register(
            StubEmbeddingModel(
                model_id=model_id,
                model_version=model_version,
                dimension=dimension,
            )
        )

    pii = StubPiiClassifier(names=pii_columns)
    policy = PolicyRuntime(
        policy_id="vec_policy",
        forbidden_columns=forbidden_columns,
        denied_tenants=denied_tenants,
        pii_classifier=pii,
    )
    pipeline = VectorizationPipeline(
        run_engine=run_engine,
        policy_runtime=policy,
        pii_classifier=pii,
        strategy_registry=strategies,
        model_registry=models,
        writer=writer,
        audit=audit,
        clock=_FixedClock(),
        batch_size=batch_size,
    )
    return pipeline, writer, audit, run_engine
