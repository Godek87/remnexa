"""Фикстуры юнит-тестов RevectorizationService (CH-015, не тест-модуль).

Имя с ведущим подчёркиванием — pytest не собирает модуль как тесты. Собирает
стенд §17/§18-процесса на in-memory эталонах портов: живой пайплайн CH-012
(``JournalRunEngine``) пишет в ``InMemoryVectorBackend``; датасет-источник —
реальный Parquet-артефакт CH-010 (``ParquetDatasetWriter``); указатель версии —
``InMemoryPublishedIndexPointer``; tombstone-реестр — ``InMemoryTombstoneRegistry``;
прежнее состояние записи — ТОЛЬКО ``InMemoryProjectionRowState`` (рулинг F1:
нет снимка → консервативная перевекторизация; fallback'а на Parquet нет).
Колонка ``email`` — PII (исключается Policy/PII-фильтром → несемантическая для
детектора); ``order_id`` — PK.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric import (
    BrainContext,
    BrainProvenance,
    InMemoryRunStore,
    JournalRunEngine,
    PolicyRuntime,
    StubPiiClassifier,
    TenantScope,
    create_root_context,
)

from brain_data import (
    ChunkingStrategyRegistry,
    ColumnInfo,
    DataProductManifest,
    DatasetArtifact,
    DatasetSelector,
    EmbeddingModelRegistry,
    EnterpriseEpoch,
    EpochPosition,
    InMemoryProjectionRowState,
    InMemoryPublishedIndexPointer,
    InMemoryTombstoneRegistry,
    InMemoryVectorBackend,
    ParquetDatasetWriter,
    ProjectionSpec,
    RevectorizationReason,
    RevectorizationRequest,
    RevectorizationService,
    RevectorizationTriggerRegistry,
    SchemaAwareRowEmbedding,
    StubEmbeddingModel,
    TableSchema,
    VectorizationPipeline,
    VectorProjection,
)

if TYPE_CHECKING:
    from pathlib import Path

    from brain_fabric.domain.audit import AuditRecord

    from brain_data import (
        RevectorizationMode,
        TriggerType,
        VectorProjectionArtifact,
    )

TENANT = "tenant_ch015"
COLLECTION = "ch015_vec"
SOURCE_ID = "src_ch015"
MODEL_ID = "stub-embed"
DIMENSION = 8
STRATEGY = "schema_aware_row_embedding"
CHUNKER_VERSION = "cv1"

T1 = datetime(2026, 9, 6, 12, 0, 0, tzinfo=UTC)

SCHEMA = TableSchema(
    name="orders",
    namespace="public",
    columns=(
        ColumnInfo(name="order_id", data_type="bigint", is_primary_key=True),
        ColumnInfo(name="customer", data_type="text"),
        ColumnInfo(name="note", data_type="text"),
        ColumnInfo(name="email", data_type="text"),
    ),
    primary_key=("order_id",),
)


class _FixedClock:
    """Часы фиксированного момента (детерминизм провенанса/аудита)."""

    def now(self) -> datetime:
        """Возвращает фиксированный момент UTC."""
        return T1


class _CollectingAudit:
    """Приёмник аудита, копящий записи (проверяем skip/причину ревекторизации)."""

    def __init__(self) -> None:
        """Создаёт пустой список записей."""
        self.records: list[AuditRecord] = []

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Копит запись аудита в скоупе."""
        _ = scope
        self.records.append(record)
        return record


class _StaticRows:
    """RowRead-совместимое содержимое: схема и строки-кортежи (порядок колонок)."""

    def __init__(
        self, schema: TableSchema, rows: tuple[tuple[object, ...], ...]
    ) -> None:
        self._schema = schema
        self._rows = rows

    @property
    def schema(self) -> TableSchema:
        return self._schema

    @property
    def rows(self) -> tuple[tuple[object, ...], ...]:
        return self._rows


class _StubMaterializer:
    """Материализатор реплея: датасеты прошлых epoch, зарегистрированные стендом."""

    def __init__(self) -> None:
        self.datasets: dict[str, DatasetArtifact] = {}

    def materialize_at(
        self, selector: DatasetSelector, epoch: EnterpriseEpoch
    ) -> DatasetArtifact:
        _ = selector
        return self.datasets[epoch.id]


@dataclass
class RevectorizationHarness:
    """Собранный стенд CH-015: сервис + управляемые эталоны портов."""

    scope: TenantScope
    context: BrainContext
    backend: InMemoryVectorBackend
    pointer: InMemoryPublishedIndexPointer
    tombstones: InMemoryTombstoneRegistry
    row_state: InMemoryProjectionRowState
    audit: _CollectingAudit
    materializer: _StubMaterializer
    datasets: dict[str, DatasetArtifact]
    model_versions: dict[str, str] = field(default_factory=dict)
    service: RevectorizationService = field(init=False)

    def dataset_for(self, dataset_id: str) -> DatasetArtifact:
        """Резолвер каталога CH-010 для адаптера проекции."""
        return self.datasets[dataset_id]

    def projection_for(self, model_id: str) -> VectorProjection:
        """Фабрика ``VectorProjection`` CH-012 по model_id (свой пайплайн)."""
        strategies = ChunkingStrategyRegistry()
        strategies.register(STRATEGY, SchemaAwareRowEmbedding(version=CHUNKER_VERSION))
        models = EmbeddingModelRegistry()
        models.register(
            StubEmbeddingModel(
                model_id=model_id,
                model_version=self.model_versions.get(model_id, "v1"),
                dimension=DIMENSION,
            )
        )
        pii = StubPiiClassifier(names=("email",))
        pipeline = VectorizationPipeline(
            run_engine=JournalRunEngine(store=InMemoryRunStore()),
            policy_runtime=PolicyRuntime(policy_id="ch015", pii_classifier=pii),
            pii_classifier=pii,
            strategy_registry=strategies,
            model_registry=models,
            writer=self.backend,
            audit=self.audit,
            clock=_FixedClock(),
        )
        return VectorProjection(
            pipeline=pipeline,
            writer=self.backend,
            context=self.context,
            model_id=model_id,
            dataset_for=self.dataset_for,
        )


def make_dataset(
    tmp_path: Path,
    *,
    dataset_id: str,
    epoch_id: str,
    rows: tuple[tuple[object, object, object, object], ...],
) -> DatasetArtifact:
    """Пишет реальный Parquet-артефакт датасета CH-010 (orders)."""
    manifest = DataProductManifest(
        dataset_id=dataset_id,
        tenant_id=TENANT,
        source_id=SOURCE_ID,
        epoch_id=epoch_id,
        epoch_class="STRICT",
        selector_fingerprint="fp_ch015",
        schema=SCHEMA,
        row_count=len(rows),
        provenance_completeness=1.0,
        version=1,
        provenance=BrainProvenance(
            source=f"dataset:{dataset_id}",
            producer="brain-data",
            inputs=(SOURCE_ID, epoch_id),
            created_at=T1,
        ),
    )
    writer = ParquetDatasetWriter(tmp_path / dataset_id)
    return writer.write(manifest, _StaticRows(SCHEMA, rows))


def make_epoch(epoch_id: str) -> EnterpriseEpoch:
    """Строит STRICT EnterpriseEpoch CH-008 для реплея (одна точная позиция)."""
    return EnterpriseEpoch(
        id=epoch_id,
        tenant_id=TENANT,
        epoch_class="STRICT",
        window_start=T1,
        window_end=T1,
        positions=(
            EpochPosition(
                source_id=SOURCE_ID, kind="pg_lsn", value="0/1A2B3C", accuracy="exact"
            ),
        ),
        provenance=BrainProvenance(
            source=f"epoch:{epoch_id}",
            producer="brain-data",
            inputs=(SOURCE_ID,),
            created_at=T1,
        ),
    )


def make_spec(dataset_id: str) -> ProjectionSpec:
    """Спецификация векторной проекции стенда (коллекция == COLLECTION)."""
    return ProjectionSpec(
        dataset_id=dataset_id,
        projection_type="vector",
        parameters={"projection_id": COLLECTION, "strategy": STRATEGY},
    )


def make_request(
    trigger: TriggerType,
    *,
    mode: RevectorizationMode | None = None,
    details: dict[str, str] | None = None,
    epoch_id: str | None = None,
) -> RevectorizationRequest:
    """Строит запрос ревекторизации с причиной §18 (mode — по реестру триггеров)."""
    resolved_mode = mode or RevectorizationTriggerRegistry().mode_for(trigger)
    return RevectorizationRequest(
        mode=resolved_mode,
        reason=RevectorizationReason(trigger=trigger, details=details or {}),
        epoch_id=epoch_id,
    )


def build_harness(
    *,
    backend: InMemoryVectorBackend | None = None,
    pointer: InMemoryPublishedIndexPointer | None = None,
) -> RevectorizationHarness:
    """Собирает стенд CH-015 на in-memory эталонах портов (без датасетов).

    Args:
        backend: подменный бэкенд (например, с fault-injection delete для
            теста порядка рулинга 2); ``None`` — обычный in-memory эталон.
        pointer: подменный указатель версии (fault-injection publish для
            теста F3); ``None`` — обычный in-memory эталон.
    """
    scope = TenantScope.for_tenant(TENANT)
    context = create_root_context(tenant_id=TENANT, actor="data_admin")
    backend = backend or InMemoryVectorBackend(metric="cosine")
    pointer = pointer or InMemoryPublishedIndexPointer()
    tombstones = InMemoryTombstoneRegistry()
    row_state = InMemoryProjectionRowState()
    audit = _CollectingAudit()
    materializer = _StubMaterializer()
    datasets: dict[str, DatasetArtifact] = {}
    pii = StubPiiClassifier(names=("email",))

    harness = RevectorizationHarness(
        scope=scope,
        context=context,
        backend=backend,
        pointer=pointer,
        tombstones=tombstones,
        row_state=row_state,
        audit=audit,
        materializer=materializer,
        datasets=datasets,
    )
    service = RevectorizationService(
        projection_for=harness.projection_for,
        backend=backend,
        backend_name="inmem",
        pointer=pointer,
        tombstones=tombstones,
        materializer=materializer,
        policy_runtime=PolicyRuntime(policy_id="ch015", pii_classifier=pii),
        row_state=row_state,
        audit=audit,
        clock=_FixedClock(),
    )
    harness.service = service
    return harness


def build_initial(
    harness: RevectorizationHarness,
    tmp_path: Path,
    *,
    dataset_id: str = "ds_ch015",
    epoch_id: str = "epc_1",
    rows: tuple[tuple[object, object, object, object], ...] = (
        (1, "alice", "loves orders", "alice@example.com"),
        (2, "bob", "hates orders", "bob@example.com"),
        (3, "carol", "neutral", "carol@example.com"),
    ),
) -> VectorProjectionArtifact:
    """Материализует датасет и строит начальную векторную проекцию (v1)."""
    dataset = make_dataset(
        tmp_path, dataset_id=dataset_id, epoch_id=epoch_id, rows=rows
    )
    harness.datasets[dataset_id] = dataset
    projection = harness.projection_for(MODEL_ID)
    return projection.build(make_spec(dataset_id), dataset)
