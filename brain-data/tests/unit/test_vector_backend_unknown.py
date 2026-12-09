"""Тест 5.2 CH-013: резолв незарегистрированного бэкенда отвергается.

Ровно один тест на Scenario «Незарегистрированный бэкенд отвергается» спеки
vector-backend-registry (привязка — в докстринге). Реестр знает лишь
зарегистрированные адаптеры; резолв имени без фабрики отвергается ``BrainFault``
типа ``vector_backend.unknown_backend`` до вызова фабрики, а перечень
зарегистрированных имён виден для диагностики.
"""

import pytest
from brain_fabric import FaultError

from brain_data import (
    BackendCapabilities,
    InMemoryVectorBackend,
    VectorBackendRegistry,
)


def _pgvector_caps() -> BackendCapabilities:
    return BackendCapabilities(
        filtered_search=True,
        snapshot=True,
        native_tenant_scope=True,
        metric="cosine",
        backend_id_kind="uuid",
    )


def test_resolve_unregistered_backend_rejected_lists_registered() -> None:
    """Scenario: Незарегистрированный бэкенд отвергается.

    WHEN запрошен резолв бэкенда по имени, для которого адаптер не
    зарегистрирован — THEN операция отвергается ``vector_backend.unknown_backend``
    — AND перечень зарегистрированных имён доступен для диагностики.
    """
    registry = VectorBackendRegistry()
    registry.register("pgvector", InMemoryVectorBackend, _pgvector_caps())

    assert registry.registered() == ("pgvector",)

    with pytest.raises(FaultError) as excinfo:
        registry.resolve("qdrant")

    assert excinfo.value.fault.type == "vector_backend.unknown_backend"
    # Перечень зарегистрированных имён виден в сообщении для диагностики.
    assert "qdrant" in excinfo.value.fault.message
    assert "pgvector" in excinfo.value.fault.message

    # describe для незарегистрированного имени — тот же отказ (без построения).
    with pytest.raises(FaultError) as excinfo_describe:
        registry.describe("qdrant")
    assert excinfo_describe.value.fault.type == "vector_backend.unknown_backend"

    # Зарегистрированный резолвится в адаптер, дескриптор доступен без драйвера.
    backend = registry.resolve("pgvector")
    assert isinstance(backend, InMemoryVectorBackend)
    assert registry.describe("pgvector").metric == "cosine"
