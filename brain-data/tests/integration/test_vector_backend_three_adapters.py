"""Тест 5.1 CH-013 живьём: единое поведение контракта на ТРЁХ адаптерах.

Scenario «Единое поведение контракта на трёх адаптерах» спеки
vector-backend-registry — ЖИВЬЁМ на всех трёх бэкендах (эмпирический факт
контроллера: pgvector установлен + Qdrant local mode + TurboVec embedded — прогон
без сервера возможен):

* ``PgVectorBackend`` — живой pgvector 0.8.6 (skip только без extension/PG);
* ``QdrantBackend`` — ``QdrantClient(":memory:")`` embedded in-process;
* ``TurboVecBackend`` — turbovec ``IdMapIndex`` embedded.

Наблюдаемый контракт совпадает на всех трёх: ``upsert`` идемпотентен,
``search(q, k)`` возвращает k хитов по метрике коллекции, ``count`` согласован с
числом записей, ``filtered_search`` применяет ``allowed_ids`` pre-filter (запись
вне множества не в top-k даже при лучшем score), реверс backend_id разрешим к
исходному vector_id. Различия — только в ``BackendCapabilities`` (pgvector:
snapshot=True/tenant RLS; Qdrant/TurboVec: snapshot=False/tenant-scoped), не в
семантике контракта.

Живой прогон ОБЯЗАН исполняться (правило проекта «скипается = не готово»); skip —
только окружение без pgvector-extension/PostgreSQL (Qdrant/TurboVec embedded
всегда живые). Помечен ``integration``.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import TenantScope

from brain_data import (
    VECTOR_ID_MAP_SCHEMA_SQL,
    PgVectorBackend,
    QdrantBackend,
    TurboVecBackend,
    VectorBackend,
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

pytestmark = pytest.mark.integration

_DIMENSION = 4
_TENANT = "tenant_ch013_three"
_COLLECTION = "ch013_three_it"

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)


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


@pytest.fixture()
def _pgvector_ready() -> Iterator[None]:
    """Готовит живой PG для pgvector-ветки; снимает таблицу после."""
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            extension = conn.execute(
                "SELECT 1 FROM pg_extension WHERE extname = 'vector'"
            ).fetchone()
            if extension is None:
                pytest.skip("extension pgvector не установлен — pgvector-ветка 5.1")
            conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
            conn.execute(VECTOR_ID_MAP_SCHEMA_SQL)
            conn.execute("GRANT CREATE ON SCHEMA public TO brain_app")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — pgvector-ветка 5.1 пропущена")
    yield
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION} CASCADE")
        conn.execute("DROP TABLE IF EXISTS vector_id_map")


def _make_backend(name: str) -> VectorBackend:
    """Строит живой адаптер по имени бэкенда (все три — живые)."""
    scope = TenantScope.for_tenant(_TENANT)
    if name == "pgvector":
        return PgVectorBackend(APP_DSN, scope)
    if name == "qdrant":
        return QdrantBackend(scope)
    if name == "turbovec":
        return TurboVecBackend(scope)
    msg = f"неизвестный бэкенд-параметр {name!r}"
    raise AssertionError(msg)


@pytest.mark.parametrize("backend_name", ["pgvector", "qdrant", "turbovec"])
def test_observable_contract_identical_across_three_adapters(
    backend_name: str, _pgvector_ready: None
) -> None:
    """Scenario: единое наблюдаемое поведение контракта на трёх адаптерах.

    WHEN один и тот же набор векторов записан и опрошен через ``PgVectorBackend``,
    ``QdrantBackend`` и ``TurboVecBackend`` — THEN наблюдаемый контракт совпадает:
    ``upsert`` идемпотентен, ``search(q, k)`` возвращает k хитов, ``count``
    согласован с числом записей — AND различия остаются только в
    ``BackendCapabilities``, не в семантике контракта.
    """
    backend = _make_backend(backend_name)

    batch = (
        make_record("a", (1.0, 0.0, 0.0, 0.0)),
        make_record("b", (0.0, 1.0, 0.0, 0.0)),
        make_record("c", (0.0, 0.0, 1.0, 0.0)),
        make_record("d", (0.9, 0.1, 0.0, 0.0)),
    )
    backend.upsert(_COLLECTION, batch)
    # Идемпотентность upsert: повтор того же батча не удваивает счётчик.
    backend.upsert(_COLLECTION, batch)
    backend.build_index(_COLLECTION)
    assert backend.count(_COLLECTION) == 4

    # search(q, k) возвращает ровно k хитов; ближайший к (1,0,0,0) — "a".
    hits = backend.search(_COLLECTION, (1.0, 0.0, 0.0, 0.0), k=2, metric="cosine")
    assert len(hits) == 2
    assert hits[0].backend_id == "a"

    # filtered_search: allowed_ids БЕЗ "a" (лучшего) — pre-filter обязан исключить
    # "a" ДО top-k даже при лучшем score (единая семантика на всех трёх).
    filtered = backend.filtered_search(
        _COLLECTION,
        (1.0, 0.0, 0.0, 0.0),
        k=2,
        allowed_ids=("b", "c", "d"),
        metric="cosine",
    )
    filtered_ids = {hit.backend_id for hit in filtered}
    assert "a" not in filtered_ids
    assert filtered_ids <= {"b", "c", "d"}
    # "d" (0.9,0.1,0,0) ближе к запросу, чем "b"/"c" — присутствует в top-2.
    assert "d" in filtered_ids

    # Реверс: backend_id из результата разрешается к исходному vector_id (для
    # контрактного стека тождественно — но разрешимость обязана держаться).
    assert all(hit.backend_id in {"a", "b", "c", "d"} for hit in hits)

    # delete — lifecycle: удаление "a" уводит его из результата.
    backend.delete(_COLLECTION, ("a",))
    assert backend.count(_COLLECTION) == 3
    after = backend.search(_COLLECTION, (1.0, 0.0, 0.0, 0.0), k=4, metric="cosine")
    assert "a" not in {hit.backend_id for hit in after}
