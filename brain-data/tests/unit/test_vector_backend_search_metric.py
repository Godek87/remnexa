"""Тест 5.4 CH-013: search возвращает k ближайших; несовпадение метрики — fault.

Ровно один тест на Scenario «search возвращает k ближайших по метрике коллекции»
спеки vector-backend-registry (привязка — в докстринге). На эталоне контракта
:class:`InMemoryVectorBackend` (точный k-NN — эталон recall): ``search(q, k)``
возвращает ровно k ``SearchHit``, упорядоченных по score метрики коллекции;
запрос с метрикой, не совпадающей с метрикой коллекции, отвергается
``vector_backend.metric_mismatch``. Живой pgvector-паритет — интеграционный тест
5.3.
"""

import pytest
from _vector_backend_fixtures import make_record
from brain_fabric import FaultError

from brain_data import InMemoryVectorBackend

_COLLECTION = "orders_vec"


def test_search_returns_k_nearest_and_metric_mismatch_rejected() -> None:
    """Scenario: search возвращает k ближайших по метрике коллекции.

    WHEN к бэкенду с непустой коллекцией применён ``search(query_vector, k)`` —
    THEN возвращаются ровно k ``SearchHit``, упорядоченные по score метрики
    коллекции — AND запрос с метрикой, не совпадающей с метрикой коллекции,
    отвергается ``vector_backend.metric_mismatch``.
    """
    backend = InMemoryVectorBackend(metric="cosine")
    # Три записи: near — почти сонаправлен запросу, far — ортогонален.
    backend.upsert(
        _COLLECTION,
        (
            make_record("near", (1.0, 0.0, 0.0, 0.0)),
            make_record("mid", (0.8, 0.6, 0.0, 0.0)),
            make_record("far", (0.0, 1.0, 0.0, 0.0)),
        ),
    )

    hits = backend.search(_COLLECTION, (1.0, 0.0, 0.0, 0.0), k=2, metric="cosine")

    # Ровно k хитов, упорядочены по близости (cosine: near ближе mid).
    assert len(hits) == 2
    assert [hit.backend_id for hit in hits] == ["near", "mid"]
    assert hits[0].score <= hits[1].score

    # Метрика запроса, не совпадающая с метрикой коллекции, отвергается.
    with pytest.raises(FaultError) as excinfo:
        backend.search(_COLLECTION, (1.0, 0.0, 0.0, 0.0), k=2, metric="l2")
    assert excinfo.value.fault.type == "vector_backend.metric_mismatch"
