"""Тест 5.5 CH-013: canonical UUID НЕ подменяется backend-ID; реверс разрешим.

Ровно один тест на Scenario «backend_id из результата поиска реверсом
разрешается к canonical UUID» спеки vector-id-mapping (привязка — в докстринге).
Canonical entity ID (UUID) первичен: по ``SearchHit.backend_id`` из ``search``
:class:`InMemoryVectorIdMapper` реверсом даёт исходный canonical UUID
(INV-DATA-009); отсутствие обратного маппинга для существующего backend_id
отвергается ``vector_id.reverse_unresolved``.
"""

import pytest
from _vector_backend_fixtures import make_record
from brain_fabric import FaultError, TenantScope

from brain_data import InMemoryVectorBackend, InMemoryVectorIdMapper

_COLLECTION = "orders_vec"
_TENANT = "tenant_a"


def test_backend_id_reverse_resolves_to_canonical_uuid() -> None:
    """Scenario: backend_id из результата поиска реверсом разрешается к canonical.

    WHEN ``search`` вернул ``SearchHit`` с backend_id — THEN ``VectorIdMapper``
    реверсом даёт исходный canonical entity ID (UUID) — AND отсутствие обратного
    маппинга для существующего backend_id отвергается
    ``vector_id.reverse_unresolved``.
    """
    scope = TenantScope.for_tenant(_TENANT)
    mapper = InMemoryVectorIdMapper()
    backend = InMemoryVectorBackend(metric="cosine")

    # Canonical UUID первичен; аллокация backend-ID через единый интерфейс
    # (для in-memory/pgvector backend-ID тождествен canonical, но реверс реален).
    canonical = "uuid-order-42"
    backend_id = mapper.allocate(scope, _COLLECTION, canonical)
    backend.upsert(_COLLECTION, (make_record(backend_id, (1.0, 0.0, 0.0, 0.0)),))

    hits = backend.search(_COLLECTION, (1.0, 0.0, 0.0, 0.0), k=1, metric="cosine")
    assert len(hits) == 1

    # Реверс backend_id из результата поиска → исходный canonical UUID.
    resolved = mapper.canonical_of(scope, _COLLECTION, hits[0].backend_id)
    assert resolved == canonical

    # Существующий-по-виду backend_id без обратного маппинга — reverse_unresolved.
    with pytest.raises(FaultError) as excinfo:
        mapper.canonical_of(scope, _COLLECTION, "backend-id-never-allocated")
    assert excinfo.value.fault.type == "vector_id.reverse_unresolved"
