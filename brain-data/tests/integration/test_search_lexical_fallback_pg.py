"""Тест 6.7 CH-014 живьём: отказ vector backend → поиск уходит на lexical (PG).

Привязка — Scenario «Векторный бэкенд недоступен — поиск уходит на лексический
(интеграционный)» (Req «Деградация на лексический провайдер через реестр
здоровья», spec.md CH-014).

Реально гасим ``vector-search`` (просрочка heartbeat через управляемый ``Clock``
реестра здоровья CH-006 → ``UNAVAILABLE``); резолвер отдаёт ``lexical-search``;
запрос исполняет ЖИВОЙ ``PgLexicalSearchProvider`` на PostgreSQL ``tsvector``;
результат помечен ``provider=lexical``, ``degraded=true`` и несёт те же
tenant/policy-ограничения и ту же форму, что vector-путь.

Живой прогон ОБЯЗАН исполняться (правило проекта «скипается = не готово»); skip —
только окружение без PostgreSQL. Требует DSN суперпользователя в
``BRAIN_DATA_PG_ADMIN_DSN`` и роли приложения в ``BRAIN_DATA_PG_APP_DSN``. Свои
таблицы снимаются в teardown. Помечен ``integration``.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import (
    BrainCapability,
    CapabilityHealthRegistry,
    PolicyRuntime,
    TenantScope,
    create_root_context,
)

from brain_data import (
    VECTOR_ID_MAP_SCHEMA_SQL,
    EmbeddingModelRegistry,
    IndexVersion,
    InMemoryAllowedEntityResolver,
    InMemoryTombstoneRegistry,
    ModelRegistryQueryEmbedder,
    PgLexicalSearchProvider,
    PgVectorBackend,
    ProvenanceSourceResolver,
    SearchQuery,
    SearchService,
    SqlVectorIdMapper,
    StubEmbeddingModel,
    VectorBackendRegistry,
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)
from brain_data.application.vector_backend import BackendCapabilities
from brain_data.infrastructure.provenance_source_resolver import BackendProvenanceLookup

if TYPE_CHECKING:
    from collections.abc import Iterator

    from brain_fabric.domain.audit import AuditRecord

pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

_TENANT = "tenant_ch014_it"
_COLLECTION = "ch014_search_it"
_BACKEND = "pgvector"
_DIMENSION = 8
_TTL = timedelta(seconds=30)

VECTOR_SEARCH = "vector-search"
LEXICAL_SEARCH = "lexical-search"


class _Clock:
    """Часы аудита: фиксированный момент."""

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
        """Двигает время вперёд (для просрочки heartbeat vector-search)."""
        self._now += delta


class _Audit:
    """Приёмник аудита: no-op (факт аудита проверяется в юнит-тестах 6.1/6.4)."""

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Возвращает запись без побочных эффектов."""
        _ = scope
        return record


def _make_record(canonical: str, values: tuple[float, ...]) -> VectorRecord:
    """Строит provenance-first ``VectorRecord`` (backend_id == canonical UUID)."""
    return VectorRecord(
        vector_id=canonical,
        values=values,
        source=VectorSource(
            system="pg",
            database="fabric",
            table="orders",
            primary_key={"id": canonical},
        ),
        source_version=VectorSourceVersion(snapshot_id="epc_1", lsn=None),
        transformation=VectorTransformation(
            strategy="schema_aware_row_embedding", chunker_version="cv1"
        ),
        embedding=VectorEmbedding(
            model_id="stub-embed", model_version="v1", dimension=_DIMENSION
        ),
    )


@pytest.fixture()
def pg_search_db() -> Iterator[str]:
    """Готовит живой PG: extension vector, таблица маппинга; снимает после."""
    lexical_table = f"{_COLLECTION}_lexical"
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            extension = conn.execute(
                "SELECT 1 FROM pg_extension WHERE extname = 'vector'"
            ).fetchone()
            if extension is None:
                pytest.skip("extension pgvector не установлен — живой CH-014-тест")
            conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
            conn.execute(f"DROP TABLE IF EXISTS {lexical_table} CASCADE")
            conn.execute(VECTOR_ID_MAP_SCHEMA_SQL)
            conn.execute("GRANT CREATE ON SCHEMA public TO brain_app")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный CH-014-тест пропущен")
    yield ADMIN_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
        conn.execute(f"DROP TABLE IF EXISTS {lexical_table} CASCADE")
        conn.execute("DROP TABLE IF EXISTS vector_id_map")


def test_vector_down_search_falls_back_to_live_lexical(pg_search_db: str) -> None:
    """Scenario: vector-search UNAVAILABLE → живой lexical на PG tsvector.

    WHEN capability ``vector-search`` = ``UNAVAILABLE``, а реально выполняется
    ``SearchService.search`` — THEN резолвер здоровья отдаёт ``lexical-search``;
    запрос исполняет lexical provider на живом PostgreSQL ``tsvector`` — AND
    результат помечен ``provider=lexical``, ``degraded=true`` и несёт те же
    tenant/policy-ограничения и ту же форму, что vector-путь.
    """
    assert pg_search_db
    scope = TenantScope.for_tenant(_TENANT)
    context = create_root_context(tenant_id=_TENANT, actor="user-1")

    backend = PgVectorBackend(APP_DSN, scope)
    id_mapper = SqlVectorIdMapper(APP_DSN)
    lexical = PgLexicalSearchProvider(APP_DSN, scope)

    # Данные: две сущности, обе матчатся лексически по "orders"; subject имеет
    # право ТОЛЬКО на "allowed" (тот же pre-filter, что у vector-пути).
    for canonical, values, content in (
        ("allowed", (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0), "orders report"),
        ("forbidden", (0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0), "orders summary"),
    ):
        id_mapper.allocate(scope, _COLLECTION, canonical)
        backend.upsert(_COLLECTION, (_make_record(canonical, values),))
        lexical.index_document(_COLLECTION, canonical, content)
    backend.build_index(_COLLECTION)

    allowed = InMemoryAllowedEntityResolver()
    allowed.grant(scope, "user-1", _COLLECTION, frozenset({"allowed"}))

    model_registry = EmbeddingModelRegistry()
    model_registry.register(
        StubEmbeddingModel(
            model_id="stub-embed", model_version="v1", dimension=_DIMENSION
        )
    )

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

    pointer_version = IndexVersion(
        index_version="idx-v1",
        backend=_BACKEND,
        collection=_COLLECTION,
        model_ref=model_registry.resolve("stub-embed").ref,
        lineage=("index:idx-v1", "snapshot:epc_1"),
    )

    class _Pointer:
        def visible(self, _: object) -> IndexVersion:
            return pointer_version

        def replay(self, _: object, epoch_id: str) -> IndexVersion:
            _ = epoch_id
            return pointer_version

    health_clock = _HealthClock(datetime(2026, 9, 6, 12, 0, 0, tzinfo=UTC))
    health = CapabilityHealthRegistry(context, clock=health_clock, heartbeat_ttl=_TTL)
    health.register(
        BrainCapability(
            name=VECTOR_SEARCH,
            owner="storage-runtime",
            fallback_chain=(LEXICAL_SEARCH,),
        )
    )
    health.register(BrainCapability(name=LEXICAL_SEARCH, owner="storage-runtime"))

    service = SearchService(
        backend_registry=backend_registry,
        id_mapper=id_mapper,
        published_pointer=_Pointer(),
        query_embedder=ModelRegistryQueryEmbedder(model_registry),
        policy_runtime=PolicyRuntime(policy_id="ch014"),
        allowed_resolver=allowed,
        health_registry=health,
        lexical_provider=lexical,
        source_resolver=ProvenanceSourceResolver(
            id_mapper=id_mapper, provenance=BackendProvenanceLookup(backend)
        ),
        tombstones=InMemoryTombstoneRegistry(),
        audit=_Audit(),
        clock=_Clock(),
    )

    # Реально гасим vector backend: просрочка heartbeat vector-search, но
    # lexical-search подтверждаем живым — реестр деградирует на lexical.
    health_clock.advance(_TTL + timedelta(seconds=1))
    health.heartbeat(LEXICAL_SEARCH, health="HEALTHY")

    query = SearchQuery(text="orders", k=5, subject="user-1")
    response = service.search(query, context)

    # Ушли на живой lexical, ответ помечен деградацией.
    assert response.provider == "lexical"
    assert response.degraded is True
    ids = [result.entity_id for result in response.results]
    # Тот же pre-filter allowed_ids: "forbidden" (матчится лексически) не в выдаче.
    assert "forbidden" not in ids
    assert ids == ["allowed"]
    # Та же форма и tenant-граница, что у vector-пути.
    result = response.results[0]
    assert result.provider == "lexical"
    assert result.degraded is True
    assert result.access_scope == _TENANT
    assert result.source_record_ref.primary_key == {"id": "allowed"}
    assert result.index_version == "idx-v1"
    assert result.lineage[0] == "index:idx-v1"

    # B-tenant (fix-раунд 1, Minor-3): чужой скоуп не видит документы A и через
    # lexical-путь — RLS-граница физическая, даже широкий allowed_ids (те же ID,
    # что легитимны у A) не возвращает арендатору B ни одного документа A.
    scope_b = TenantScope.for_tenant(f"{_TENANT}_b")
    lexical_b = PgLexicalSearchProvider(APP_DSN, scope_b)
    hits_b = lexical_b.search(
        scope_b, _COLLECTION, "orders", 5, ["allowed", "forbidden"]
    )
    assert hits_b == ()
