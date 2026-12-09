"""Фикстуры юнит-тестов SearchService (CH-014): сборка сервиса на in-memory.

Собирает :class:`SearchService` над эталонами портов (in-memory backend/mapper,
published pointer, tombstone-реестр, allow-резолвер, эмбеддер по реестру моделей,
lexical provider, резолвер источника поверх провенанса) — общий вход для
сценарных тестов 6.1–6.6, 6.8–6.11. Живые PG-пути (6.7) — в integration.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from brain_fabric import (
    BrainCapability,
    BrainContext,
    CapabilityHealthRegistry,
    PolicyRuntime,
    TenantScope,
    create_root_context,
)

from brain_data import (
    EmbeddingModelRegistry,
    IndexVersion,
    InMemoryAllowedEntityResolver,
    InMemoryLexicalSearchProvider,
    InMemoryPublishedIndexPointer,
    InMemoryTombstoneRegistry,
    InMemoryVectorBackend,
    InMemoryVectorIdMapper,
    ModelRegistryQueryEmbedder,
    ProvenanceSourceResolver,
    SearchService,
    StubEmbeddingModel,
    VectorBackendRegistry,
    VectorRecord,
)
from brain_data.application.vector_backend import BackendCapabilities
from brain_data.infrastructure.provenance_source_resolver import BackendProvenanceLookup

if TYPE_CHECKING:
    from brain_fabric.domain.audit import AuditRecord

VECTOR_SEARCH = "vector-search"
LEXICAL_SEARCH = "lexical-search"
_TENANT = "tenant_ch014"
_COLLECTION = "ch014_search"
_BACKEND = "inmem"
_MODEL_ID = "stub-embed"
_MODEL_VERSION = "v1"
_DIMENSION = 8
_TTL = timedelta(seconds=30)


class _Clock:
    """Часы аудита: фиксированный момент (аудит не зависит от реального времени)."""

    def now(self) -> datetime:
        """Возвращает фиксированный момент UTC."""
        return datetime(2026, 9, 6, 12, 0, 0, tzinfo=UTC)


class _HealthClock:
    """Управляемые часы реестра здоровья: время двигается явным ``advance``."""

    def __init__(self, now: datetime) -> None:
        """Стартует с заданного момента."""
        self._now = now

    def now(self) -> datetime:
        """Возвращает текущий (управляемый) момент."""
        return self._now

    def advance(self, delta: timedelta) -> None:
        """Двигает время вперёд на ``delta`` (для просрочки heartbeat)."""
        self._now += delta


class _CollectingAudit:
    """Приёмник аудита, копящий записи (проверяем факт аудита поиска)."""

    def __init__(self) -> None:
        """Создаёт пустой список записей."""
        self.records: list[AuditRecord] = []

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Копит запись аудита в скоупе."""
        _ = scope
        self.records.append(record)
        return record


@dataclass
class SearchHarness:
    """Собранный стенд поиска: сервис + управляемые эталоны портов."""

    service: SearchService
    scope: TenantScope
    context: BrainContext
    backend: InMemoryVectorBackend
    id_mapper: InMemoryVectorIdMapper
    pointer: InMemoryPublishedIndexPointer
    tombstones: InMemoryTombstoneRegistry
    allowed: InMemoryAllowedEntityResolver
    lexical: InMemoryLexicalSearchProvider
    health: CapabilityHealthRegistry
    health_clock: _HealthClock
    audit: _CollectingAudit
    model_registry: EmbeddingModelRegistry
    collection: str = _COLLECTION
    backend_name: str = _BACKEND
    tenant: str = _TENANT
    model_id: str = _MODEL_ID
    model_version: str = _MODEL_VERSION
    dimension: int = _DIMENSION
    published: dict[str, IndexVersion] = field(default_factory=dict)


def make_index_version(
    *, index_version: str, collection: str = _COLLECTION, backend: str = _BACKEND
) -> IndexVersion:
    """Строит :class:`IndexVersion` со стаб-моделью версии индекса."""
    return IndexVersion(
        index_version=index_version,
        backend=backend,
        collection=collection,
        model_ref=StubEmbeddingModel(
            model_id=_MODEL_ID, model_version=_MODEL_VERSION, dimension=_DIMENSION
        ).ref,
        lineage=(f"index:{index_version}", "snapshot:epc_1"),
    )


def make_record(
    canonical: str,
    values: tuple[float, ...],
    *,
    snapshot_id: str = "epc_1",
    lsn: str | None = None,
    pk: str | None = None,
) -> VectorRecord:
    """Строит provenance-first ``VectorRecord`` (backend_id == canonical UUID)."""
    from brain_data import (
        VectorEmbedding,
        VectorSource,
        VectorSourceVersion,
        VectorTransformation,
    )

    return VectorRecord(
        vector_id=canonical,
        values=values,
        source=VectorSource(
            system="pg",
            database="fabric",
            table="orders",
            primary_key={"id": pk or canonical},
        ),
        source_version=VectorSourceVersion(snapshot_id=snapshot_id, lsn=lsn),
        transformation=VectorTransformation(
            strategy="schema_aware_row_embedding", chunker_version="cv1"
        ),
        embedding=VectorEmbedding(
            model_id=_MODEL_ID, model_version=_MODEL_VERSION, dimension=_DIMENSION
        ),
    )


def build_harness(
    *, denied_tenants: tuple[str, ...] = (), register_lexical: bool = True
) -> SearchHarness:
    """Собирает стенд поиска на in-memory эталонах портов.

    Args:
        denied_tenants: арендаторы, которым policy-runtime отказывает (pre-read).
        register_lexical: регистрировать ли ``lexical-search`` в реестре здоровья
            (для теста «деградировать некуда» — не регистрировать).

    Returns:
        :class:`SearchHarness` — готовый сервис и управляемые эталоны.
    """
    scope = TenantScope.for_tenant(_TENANT)
    context = create_root_context(tenant_id=_TENANT, actor="user-1")

    backend = InMemoryVectorBackend(metric="cosine")
    id_mapper = InMemoryVectorIdMapper()
    pointer = InMemoryPublishedIndexPointer()
    tombstones = InMemoryTombstoneRegistry()
    allowed = InMemoryAllowedEntityResolver()
    lexical = InMemoryLexicalSearchProvider()
    audit = _CollectingAudit()

    model_registry = EmbeddingModelRegistry()
    model_registry.register(
        StubEmbeddingModel(
            model_id=_MODEL_ID, model_version=_MODEL_VERSION, dimension=_DIMENSION
        )
    )
    embedder = ModelRegistryQueryEmbedder(model_registry)

    backend_registry = VectorBackendRegistry()
    backend_registry.register(
        _BACKEND,
        lambda: backend,
        BackendCapabilities(
            filtered_search=True,
            snapshot=True,
            native_tenant_scope=True,
            metric="cosine",
            backend_id_kind="uuid",
        ),
    )

    source_resolver = ProvenanceSourceResolver(
        id_mapper=id_mapper, provenance=BackendProvenanceLookup(backend)
    )

    policy = PolicyRuntime(policy_id="ch014", denied_tenants=denied_tenants)

    health_clock = _HealthClock(datetime(2026, 9, 6, 12, 0, 0, tzinfo=UTC))
    health = CapabilityHealthRegistry(context, clock=health_clock, heartbeat_ttl=_TTL)
    health.register(
        BrainCapability(
            name=VECTOR_SEARCH,
            owner="storage-runtime",
            fallback_chain=(LEXICAL_SEARCH,),
        )
    )
    if register_lexical:
        health.register(BrainCapability(name=LEXICAL_SEARCH, owner="storage-runtime"))

    service = SearchService(
        backend_registry=backend_registry,
        id_mapper=id_mapper,
        published_pointer=pointer,
        query_embedder=embedder,
        policy_runtime=policy,
        allowed_resolver=allowed,
        health_registry=health,
        lexical_provider=lexical,
        source_resolver=source_resolver,
        tombstones=tombstones,
        audit=audit,
        clock=_Clock(),
    )

    return SearchHarness(
        service=service,
        scope=scope,
        context=context,
        backend=backend,
        id_mapper=id_mapper,
        pointer=pointer,
        tombstones=tombstones,
        allowed=allowed,
        lexical=lexical,
        health=health,
        health_clock=health_clock,
        audit=audit,
        model_registry=model_registry,
    )


def seed_entity(
    harness: SearchHarness,
    canonical: str,
    values: tuple[float, ...],
    *,
    content: str = "",
    snapshot_id: str = "epc_1",
) -> None:
    """Записывает сущность в backend + маппинг + lexical-индекс + allow (subject).

    Аллоцирует backend_id (== canonical для in-memory), пишет вектор с
    провенансом, индексирует lexical-документ и выдаёт subject'у право на неё.
    """
    harness.id_mapper.allocate(harness.scope, harness.collection, canonical)
    harness.backend.upsert(
        harness.collection,
        (make_record(canonical, values, snapshot_id=snapshot_id),),
    )
    if content:
        harness.lexical.index_document(
            harness.scope, harness.collection, canonical, content
        )


def publish(harness: SearchHarness, index_version: str) -> IndexVersion:
    """Публикует новую видимую версию индекса и запоминает её в стенде."""
    version = make_index_version(index_version=index_version)
    harness.pointer.publish(harness.scope, version)
    harness.published[index_version] = version
    return version
