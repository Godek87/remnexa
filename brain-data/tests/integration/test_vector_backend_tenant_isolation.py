"""Тест 5.9 CH-013 живьём: tenant-изоляция на НЕ-PG бэкендах (scoped-коллекции).

Scenario «Поиск не пересекает границу арендатора на shared-бэкенде» спеки
vector-backend-registry — на не-PostgreSQL бэкендах (Qdrant / TurboVec), где RLS
нет. Рулинг контроллера (2026-09-05) — вариант (а): tenant-scoped коллекции
(физическая граница), payload-фильтр отклонён как слабейший эквивалент RLS. По
одному тесту на сценарий на КАЖДЫЙ адаптер:

* ``QdrantBackend`` — имя физической коллекции несёт ``tenant_id``
  (``{tenant}__{collection}``): коллекция арендатора B физически отделена;
* ``TurboVecBackend`` — отдельный ``IdMapIndex`` на ``(tenant, collection)``:
  индекс арендатора B физически отделён.

Оба используют ОБЩИЙ shared-бэкенд (один клиент/процесс), но векторы арендатора A
и B живут в разных физических коллекциях/индексах: ни ``search``, ни
``filtered_search`` в скоупе B не возвращают НИ ОДНОГО вектора A (физическая
граница, не post-filter) — даже если allowed_ids ЯВНО содержит id чужого вектора.
``BackendCapabilities.native_tenant_scope`` заявлен ``True`` — проверяется до
продуктивного использования.

Живой прогон (Qdrant local mode + TurboVec embedded — оба без сервера) ОБЯЗАН
исполняться. Помечен ``integration``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from brain_fabric import TenantScope

from brain_data import (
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
    from collections.abc import Sequence

pytestmark = pytest.mark.integration

_DIMENSION = 4
_COLLECTION = "ch013_tenant_it"
_TENANT_A = "tenant_A"
_TENANT_B = "tenant_B"


def make_record(vector_id: str, values: Sequence[float]) -> VectorRecord:
    """Строит валидный provenance-first ``VectorRecord`` для теста изоляции."""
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


def _qdrant_shared() -> tuple[VectorBackend, VectorBackend]:
    """Строит два скоупа поверх ОДНОГО shared Qdrant local-mode клиента.

    Оба адаптера делят ОДИН embedded-клиент (local mode держит эксклюзивный лок на
    каталог — конкурентный доступ нескольких скоупов только через один клиент):
    shared-бэкенд, но коллекции tenant-scoped — граница обеспечивается именем
    коллекции ``{tenant}__{collection}`` (рулинг вариант (а)).
    """
    from qdrant_client import QdrantClient

    shared_client = QdrantClient(location=":memory:")
    backend_a = QdrantBackend(TenantScope.for_tenant(_TENANT_A), client=shared_client)
    backend_b = QdrantBackend(TenantScope.for_tenant(_TENANT_B), client=shared_client)
    return backend_a, backend_b


def _turbovec_shared() -> tuple[VectorBackend, VectorBackend]:
    """Строит два скоупа TurboVec: отдельный индекс на арендатора (граница)."""
    backend_a = TurboVecBackend(TenantScope.for_tenant(_TENANT_A))
    backend_b = TurboVecBackend(TenantScope.for_tenant(_TENANT_B))
    return backend_a, backend_b


@pytest.mark.parametrize(
    ("adapter", "builder"),
    [("qdrant", _qdrant_shared), ("turbovec", _turbovec_shared)],
)
def test_search_does_not_cross_tenant_boundary(
    adapter: str,
    builder: object,
) -> None:
    """Scenario: поиск не пересекает границу арендатора на shared-бэкенде.

    WHEN в не-PG бэкенде хранятся векторы арендаторов A и B, и выполняется
    ``search``/``filtered_search`` в скоупе арендатора A — THEN результат не
    содержит ни одного вектора арендатора B (физическая граница, не post-filter)
    — AND механизм изоляции отражён в
    ``BackendCapabilities.native_tenant_scope`` (проверяется до продуктивного
    использования). ``filtered_search`` проверяется отдельно: даже allowed_ids,
    ЯВНО включающие id секретного вектора чужого арендатора, не пробивают
    границу — allowed_ids сужает выдачу ВНУТРИ скоупа, а не расширяет его.
    """
    assert callable(builder)
    backend_a, backend_b = builder()

    # native_tenant_scope заявлен ДО продуктивного использования (рулинг вариант а).
    assert backend_a.capabilities.native_tenant_scope is True
    assert backend_b.capabilities.native_tenant_scope is True

    query = (1.0, 0.0, 0.0, 0.0)
    # Арендатор A и B пишут ОДИНАКОВО близкие к запросу векторы — если бы граница
    # протекала, B увидел бы вектор A (лучший по score). Разные vector_id.
    backend_a.upsert(_COLLECTION, (make_record("a_secret", (1.0, 0.0, 0.0, 0.0)),))
    backend_b.upsert(_COLLECTION, (make_record("b_own", (0.0, 1.0, 0.0, 0.0)),))

    # search в скоупе B: возвращает только вектор B, вектора A нет (физическая
    # граница — B ищет в СВОЕЙ коллекции/индексе, A недостижим).
    hits_b = backend_b.search(_COLLECTION, query, k=10, metric="cosine")
    ids_b = {hit.backend_id for hit in hits_b}
    assert "a_secret" not in ids_b
    assert ids_b == {"b_own"}
    assert backend_b.count(_COLLECTION) == 1

    # Симметрично: search в скоупе A не видит вектора B.
    hits_a = backend_a.search(_COLLECTION, query, k=10, metric="cosine")
    ids_a = {hit.backend_id for hit in hits_a}
    assert "b_own" not in ids_a
    assert ids_a == {"a_secret"}
    assert backend_a.count(_COLLECTION) == 1

    # filtered_search через границу: B ЯВНО просит allowed_ids с id секретного
    # вектора A — граница всё равно держится (allowed_ids сужает выдачу внутри
    # скоупа, не расширяет: pre-filter применяется к СВОЕЙ коллекции/индексу B).
    filtered_b = backend_b.filtered_search(
        _COLLECTION,
        query,
        k=10,
        allowed_ids=("a_secret", "b_own"),
        metric="cosine",
    )
    filtered_ids_b = {hit.backend_id for hit in filtered_b}
    assert "a_secret" not in filtered_ids_b
    assert filtered_ids_b == {"b_own"}

    # Симметрично: A с allowed_ids, включающими вектор B, не получает его.
    filtered_a = backend_a.filtered_search(
        _COLLECTION,
        query,
        k=10,
        allowed_ids=("b_own", "a_secret"),
        metric="cosine",
    )
    filtered_ids_a = {hit.backend_id for hit in filtered_a}
    assert "b_own" not in filtered_ids_a
    assert filtered_ids_a == {"a_secret"}
