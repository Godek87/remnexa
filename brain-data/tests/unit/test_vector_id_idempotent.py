"""Тест 5.6 CH-013: аллокация backend-ID идемпотентна; отсутствие — fault.

Ровно один тест на Scenario «Повторный upsert даёт тот же backend_id,
отсутствие маппинга — fault» спеки vector-id-mapping (привязка — в докстринге).
Аллокация backend-native ID идемпотентна: повторный вызов для той же
canonical-сущности даёт тот же backend_id; запрос backend_id для сущности, для
которой маппинг не создан, отвергается ``vector_id.mapping_missing``.
"""

import pytest
from brain_fabric import FaultError, TenantScope

from brain_data import InMemoryVectorIdMapper

_COLLECTION = "orders_vec"
_TENANT = "tenant_a"


def test_allocation_idempotent_and_missing_mapping_rejected() -> None:
    """Scenario: Повторный upsert даёт тот же backend_id, отсутствие — fault.

    WHEN одна и та же canonical-сущность записывается через upsert дважды — THEN
    обоим соответствует один и тот же backend_id (аллокация идемпотентна) — AND
    запрос backend_id для canonical-сущности без маппинга отвергается
    ``vector_id.mapping_missing``.
    """
    scope = TenantScope.for_tenant(_TENANT)
    mapper = InMemoryVectorIdMapper()

    canonical = "uuid-order-7"
    first = mapper.allocate(scope, _COLLECTION, canonical)
    second = mapper.allocate(scope, _COLLECTION, canonical)

    # Идемпотентность: повторная аллокация даёт тот же backend_id.
    assert first == second
    assert mapper.backend_id_of(scope, _COLLECTION, canonical) == first

    # Запрос backend_id для сущности без маппинга — mapping_missing.
    with pytest.raises(FaultError) as excinfo:
        mapper.backend_id_of(scope, _COLLECTION, "uuid-never-allocated")
    assert excinfo.value.fault.type == "vector_id.mapping_missing"
