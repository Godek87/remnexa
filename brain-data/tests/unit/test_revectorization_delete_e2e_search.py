"""Тест fix-раунда 1 CH-015 (M2): удаление через дельту сквозняком до CH-014.

Рулинг контроллера: идентичность tombstone совпадает с той, по которой читатель
CH-014 проверяет видимость, — canonical entity id (== ``vector_id`` CH-012,
деривация пишущего пути; маппер uuid-kind тождественен). E2e на стыке: запись
удалена дельтой через ``RevectorizationService`` → живой ``SearchService``
CH-014 (резолвер ``ProvenanceSourceResolver`` + ``TombstoneRegistry``) запись
НЕ отдаёт — включая поздний/out-of-order CDC, физически вернувший chunk в
бэкенд. Невоскрешение собрано сквозняком, а не в двух несостыкованных реестрах.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest
from _revectorization_fixtures import (
    COLLECTION,
    DIMENSION,
    MODEL_ID,
    RevectorizationHarness,
    build_harness,
    build_initial,
    make_request,
)
from brain_fabric import (
    BrainCapability,
    CapabilityHealthRegistry,
    PolicyRuntime,
    create_root_context,
)

from brain_data import (
    BackendCapabilities,
    DataDelta,
    EmbeddingModelRegistry,
    IndexVersion,
    InMemoryAllowedEntityResolver,
    InMemoryLexicalSearchProvider,
    InMemoryVectorIdMapper,
    ModelRegistryQueryEmbedder,
    ProvenanceSourceResolver,
    SearchQuery,
    SearchService,
    StubEmbeddingModel,
    VectorBackendRegistry,
)
from brain_data.infrastructure.provenance_source_resolver import (
    BackendProvenanceLookup,
)

if TYPE_CHECKING:
    from pathlib import Path

    from brain_fabric import TenantScope
    from brain_fabric.domain.audit import AuditRecord

pytest.importorskip("pyarrow")

_SUBJECT = "user-1"


class _Clock:
    """Часы аудита поиска: фиксированный момент."""

    def now(self) -> datetime:
        """Возвращает фиксированный момент UTC."""
        return datetime(2026, 9, 6, 12, 0, 0, tzinfo=UTC)


class _NoopAudit:
    """Приёмник аудита поиска: без побочных эффектов."""

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Возвращает запись как есть."""
        _ = scope
        return record


def _build_search_reader(
    harness: RevectorizationHarness,
    id_mapper: InMemoryVectorIdMapper,
    allowed: InMemoryAllowedEntityResolver,
) -> SearchService:
    """Собирает живой читатель CH-014 над ТЕМИ ЖЕ backend/tombstones/pointer."""
    model_registry = EmbeddingModelRegistry()
    model_registry.register(
        StubEmbeddingModel(model_id=MODEL_ID, model_version="v1", dimension=DIMENSION)
    )
    backend_registry = VectorBackendRegistry()
    backend_registry.register(
        "inmem",
        lambda: harness.backend,
        BackendCapabilities(
            filtered_search=True,
            snapshot=True,
            native_tenant_scope=True,
            metric="cosine",
            backend_id_kind="uuid",
        ),
    )
    health = CapabilityHealthRegistry(
        create_root_context(tenant_id=harness.scope.tenant_id, actor=_SUBJECT),
        clock=_Clock(),
        heartbeat_ttl=timedelta(seconds=3600),
    )
    health.register(BrainCapability(name="vector-search", owner="storage-runtime"))
    return SearchService(
        backend_registry=backend_registry,
        id_mapper=id_mapper,
        published_pointer=harness.pointer,
        query_embedder=ModelRegistryQueryEmbedder(model_registry),
        policy_runtime=PolicyRuntime(policy_id="ch015_e2e"),
        allowed_resolver=allowed,
        health_registry=health,
        lexical_provider=InMemoryLexicalSearchProvider(),
        source_resolver=ProvenanceSourceResolver(
            id_mapper=id_mapper,
            provenance=BackendProvenanceLookup(harness.backend),
        ),
        tombstones=harness.tombstones,
        audit=_NoopAudit(),
        clock=_Clock(),
    )


def _sync_grants(
    harness: RevectorizationHarness,
    id_mapper: InMemoryVectorIdMapper,
    allowed: InMemoryAllowedEntityResolver,
) -> None:
    """Аллоцирует маппинг и права на ВСЕ chunks коллекции (canonical == vector_id).

    Права заведомо ШИРОКИЕ (включая chunks удалённой записи): невоскрешение
    обязана держать видимость tombstone, а не случайное отсутствие прав.
    """
    for record in harness.backend.records(COLLECTION):
        id_mapper.allocate(harness.scope, COLLECTION, record.vector_id)
        allowed.grant(
            harness.scope, _SUBJECT, COLLECTION, frozenset({record.vector_id})
        )


def _search_pks(service: SearchService, harness: RevectorizationHarness) -> set[str]:
    """Ищет по всей коллекции и возвращает PK записей из выдачи."""
    response = service.search(
        SearchQuery(
            query_vector=(1.0,) + (0.0,) * (DIMENSION - 1),
            k=10,
            subject=_SUBJECT,
        ),
        harness.context,
    )
    return {
        result.source_record_ref.primary_key["order_id"] for result in response.results
    }


def test_delta_deletion_is_invisible_to_live_ch014_reader(tmp_path: Path) -> None:
    """Fix M2: удаление через дельту не отдаётся живым читателем CH-014.

    WHEN запись удалена дельтой (RevectorizationService, tombstone-первым) —
    THEN живой ``SearchService`` CH-014 (canonical-резолвер + tombstone-реестр)
    запись НЕ отдаёт — AND поздний/повторный/out-of-order CDC, физически
    вернувший chunk записи в бэкенд, её НЕ воскрешает в выдаче (tombstone на
    canonical id chunk'а доминирует), а строго более новая вставка легитимно
    воскрешает (граница компаратора).
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)  # записи 1..3 @ epc_1
    id_mapper = InMemoryVectorIdMapper()
    allowed = InMemoryAllowedEntityResolver()
    reader = _build_search_reader(harness, id_mapper, allowed)
    _sync_grants(harness, id_mapper, allowed)
    harness.pointer.publish(
        harness.scope,
        IndexVersion(
            index_version="idx-e2e",
            backend="inmem",
            collection=COLLECTION,
            model_ref=artifact.model,
            lineage=("snapshot:epc_1",),
        ),
    )

    # До удаления читатель отдаёт все три записи.
    assert _search_pks(reader, harness) == {"1", "2", "3"}

    # Удаление записи 2 дельтой: tombstone (запись + canonical chunks) → delete.
    request = make_request("source_record_changed")
    after_delete = harness.service.apply_delta(
        artifact,
        DataDelta(source_epoch="epc_2", deleted=({"order_id": "2"},)),
        request,
        harness.context,
    )
    assert _search_pks(reader, harness) == {"1", "3"}

    # Поздний out-of-order CDC той же записи со СТАРЫМ epoch (epc_1 < epc_2):
    # chunk физически возвращается в бэкенд (тот же vector_id), права/маппинг
    # заведомо выданы — но читатель CH-014 запись НЕ отдаёт: tombstone на
    # canonical id chunk'а доминирует (ключ не строго новее).
    late_row = {
        "order_id": 2,
        "customer": "bobby",
        "note": "hates orders",
        "email": "bob@example.com",
    }
    after_late = harness.service.apply_delta(
        after_delete,
        DataDelta(source_epoch="epc_1", rows=(late_row,)),
        request,
        harness.context,
    )
    _sync_grants(harness, id_mapper, allowed)
    assert any(
        record.source.primary_key == {"order_id": "2"}
        for record in harness.backend.records(COLLECTION)
    )  # chunk физически в бэкенде...
    assert _search_pks(reader, harness) == {"1", "3"}  # ...но не в выдаче

    # Граница компаратора: вставка СТРОГО новее ключа tombstone (epc_3 > epc_2)
    # легитимно воскрешает запись в выдаче.
    harness.service.apply_delta(
        after_late,
        DataDelta(source_epoch="epc_3", rows=({**late_row, "customer": "bob"},)),
        request,
        harness.context,
    )
    _sync_grants(harness, id_mapper, allowed)
    assert _search_pks(reader, harness) == {"1", "2", "3"}
