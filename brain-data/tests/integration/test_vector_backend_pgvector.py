"""Тесты 5.3 и 5.7 CH-013 живьём (PostgreSQL 17 + pgvector): pre-filter и миграция.

Два сценария спек CH-013, по одному тесту на Scenario (привязка — в докстрингах):

* 5.3 «filtered_search не пропускает запись вне allowed_ids» спеки
  vector-backend-registry — ЖИВОЙ ``PgVectorBackend``: pre-filter разрешённых ID
  на SQL-уровне (``WHERE vector_id = ANY(:ids)``) ДО k-NN. Тест доказывает
  именно pre-, не post-: ближайшая к запросу запись НЕ в ``allowed_ids`` и
  отсутствует в результате даже будучи лучшей по score;
* 5.7 «миграция сохраняет canonical entity ID» спеки vector-backend-registry —
  миграция pgvector → in-memory: canonical UUID неизменны, backend-native ID
  пересоздан под целевой бэкенд (маппинг пересоздан), после миграции ``search``
  в целевом бэкенде реверсом разрешается к тем же исходным записям.

Живой прогон ОБЯЗАН исполняться (правило проекта «скипается = не готово»);
skip-паттерн — только окружение без extension ``vector`` или без PostgreSQL.
Требует DSN суперпользователя в ``BRAIN_DATA_PG_ADMIN_DSN`` и роли приложения в
``BRAIN_DATA_PG_APP_DSN`` (по умолчанию локальная БД ``fabric``). Свои таблицы
снимаются в teardown. Помечен ``integration``.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import FaultError, TenantScope

from brain_data import (
    VECTOR_ID_MAP_SCHEMA_SQL,
    InMemoryVectorBackend,
    InMemoryVectorIdMapper,
    PgVectorBackend,
    SqlVectorIdMapper,
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

_DIMENSION = 4


def make_record(vector_id: str, values: Sequence[float]) -> VectorRecord:
    """Строит валидный provenance-first ``VectorRecord`` (backend_id == vector_id)."""
    return VectorRecord(
        vector_id=vector_id,
        values=tuple(float(value) for value in values),
        source=VectorSource(
            system="pg",
            database="fabric",
            table="orders",
            primary_key={"id": vector_id},
        ),
        source_version=VectorSourceVersion(snapshot_id="epc_1", lsn=None),
        transformation=VectorTransformation(
            strategy="schema_aware_row_embedding", chunker_version="cv1"
        ),
        embedding=VectorEmbedding(
            model_id="stub-embed", model_version="v1", dimension=_DIMENSION
        ),
    )


pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

_TENANT = "tenant_ch013_it"
_COLLECTION = "ch013_backend_it"


@pytest.fixture()
def pgvector_db() -> Iterator[str]:
    """Готовит живой PG: extension vector, таблица маппинга; снимает после."""
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            extension = conn.execute(
                "SELECT 1 FROM pg_extension WHERE extname = 'vector'"
            ).fetchone()
            if extension is None:
                pytest.skip(
                    "extension pgvector не установлен — живой тест CH-013 исполним "
                    "только с pgvector (см. design.md «Открытые вопросы»)"
                )
            conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
            conn.execute(VECTOR_ID_MAP_SCHEMA_SQL)
            conn.execute("GRANT CREATE ON SCHEMA public TO brain_app")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный CH-013-тест пропущен")
    yield ADMIN_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
        conn.execute("DROP TABLE IF EXISTS vector_id_map")


def test_filtered_search_prefilters_before_knn(pgvector_db: str) -> None:
    """Scenario: filtered_search не пропускает запись вне allowed_ids.

    WHEN ``filtered_search`` вызван с ``allowed_ids``, НЕ содержащим сущность,
    чей вектор ближайший к запросу — THEN эта сущность отсутствует в результате
    даже будучи ближайшей по score — AND результат содержит только сущности из
    ``allowed_ids``, упорядоченные по score (pre-filter на SQL-уровне, не post-).
    """
    assert pgvector_db  # фикстура подготовила живой PG
    scope = TenantScope.for_tenant(_TENANT)
    backend = PgVectorBackend(APP_DSN, scope)

    query = (1.0, 0.0, 0.0, 0.0)
    # "best" — ближайший к запросу; "allowed_*" — дальше по cosine.
    backend.upsert(
        _COLLECTION,
        (
            make_record("best", (1.0, 0.0, 0.0, 0.0)),
            make_record("allowed_near", (0.9, 0.1, 0.0, 0.0)),
            make_record("allowed_far", (0.0, 1.0, 0.0, 0.0)),
        ),
    )
    backend.build_index(_COLLECTION)

    # Sanity: без фильтра ближайший — именно "best".
    top = backend.search(_COLLECTION, query, k=1, metric="cosine")
    assert top[0].backend_id == "best"

    # allowed_ids НЕ содержит "best" (лучший по score) — pre-filter обязан его
    # исключить ДО k-NN: в результате его нет даже при лучшем score.
    hits = backend.filtered_search(
        _COLLECTION,
        query,
        k=2,
        allowed_ids=("allowed_near", "allowed_far"),
        metric="cosine",
    )
    ids = [hit.backend_id for hit in hits]
    assert "best" not in ids
    assert ids == ["allowed_near", "allowed_far"]
    assert hits[0].score <= hits[1].score

    # Несовпадение метрики отвергается и на живом адаптере.
    with pytest.raises(FaultError) as excinfo:
        backend.search(_COLLECTION, query, k=1, metric="dot")
    assert excinfo.value.fault.type == "vector_backend.metric_mismatch"


def test_migration_preserves_canonical_entity_id(pgvector_db: str) -> None:
    """Scenario: Миграция сохраняет canonical entity ID.

    WHEN векторы мигрированы из ``PgVectorBackend`` в другой бэкенд через
    перенос — THEN для каждой сущности canonical entity ID (UUID) остаётся
    прежним, backend-native ID пересоздан под целевой бэкенд — AND после миграции
    ``search`` в целевом бэкенде реверсом разрешается к тем же исходным записям,
    что и до миграции.
    """
    assert pgvector_db
    scope = TenantScope.for_tenant(_TENANT)
    source = PgVectorBackend(APP_DSN, scope)
    source_mapper = SqlVectorIdMapper(APP_DSN)

    # Canonical UUID первичны; в pgvector backend-ID тождествен canonical через
    # единый интерфейс (маппинг реален, реверс разрешим).
    canonicals = {
        "uuid-1": (1.0, 0.0, 0.0, 0.0),
        "uuid-2": (0.0, 1.0, 0.0, 0.0),
        "uuid-3": (0.0, 0.0, 1.0, 0.0),
    }
    for canonical, values in canonicals.items():
        backend_id = source_mapper.allocate(scope, _COLLECTION, canonical)
        source.upsert(_COLLECTION, (make_record(backend_id, values),))
    assert source.count(_COLLECTION) == 3

    # Миграция в целевой (in-memory) бэкенд: canonical UUID неизменны, backend-ID
    # пересоздаётся под целевой бэкенд, маппинг пересоздан.
    target = InMemoryVectorBackend(metric="cosine")
    target_mapper = InMemoryVectorIdMapper()
    for canonical, values in canonicals.items():
        src_backend_id = source_mapper.backend_id_of(scope, _COLLECTION, canonical)
        # Реверс исходного backend_id → тот же canonical (INV-DATA-009).
        reversed_canonical = source_mapper.canonical_of(
            scope, _COLLECTION, src_backend_id
        )
        assert reversed_canonical == canonical
        # Пересоздание маппинга под целевой бэкенд для того же canonical UUID.
        tgt_backend_id = target_mapper.allocate(scope, _COLLECTION, canonical)
        target.upsert(_COLLECTION, (make_record(tgt_backend_id, values),))

    assert target.count(_COLLECTION) == 3

    # После миграции search в целевом бэкенде реверсом разрешается к тем же
    # исходным сущностям (canonical UUID), что и до миграции.
    for canonical, values in canonicals.items():
        hits = target.search(_COLLECTION, values, k=1, metric="cosine")
        resolved = target_mapper.canonical_of(scope, _COLLECTION, hits[0].backend_id)
        assert resolved == canonical
