"""Тест 5.8 CH-013: BackendCapabilities отражает возможности; неподдержанная — fault.

Ровно один тест на Scenario «Неподдержанная операция отвергается по дескриптору»
спеки vector-backend-registry (привязка — в докстринге). Взят в объём W1 через
:class:`InMemoryVectorBackend` с ограниченными возможностями: дескриптор
``BackendCapabilities`` инспектируется ДО вызова, а вызов операции, не заявленной
дескриптором (``snapshot``/``filtered_search`` при ``False``), отвергается
``vector_backend.capability_unsupported`` — не деградирует молча.
"""

import pytest
from _vector_backend_fixtures import make_record
from brain_fabric import FaultError

from brain_data import InMemoryVectorBackend

_COLLECTION = "orders_vec"


def test_capabilities_inspectable_and_unsupported_operation_rejected() -> None:
    """Scenario: Неподдержанная операция отвергается по дескриптору.

    WHEN для бэкенда, чей ``BackendCapabilities`` не заявляет ``snapshot``, вызван
    ``snapshot`` — THEN операция отвергается ``vector_backend.capability_unsupported``
    — AND ``BackendCapabilities`` адаптера доступен для инспекции до вызова.
    """
    backend = InMemoryVectorBackend(
        metric="cosine",
        supports_filtered_search=False,
        supports_snapshot=False,
    )
    backend.upsert(_COLLECTION, (make_record("a", (1.0, 0.0, 0.0, 0.0)),))

    # Дескриптор инспектируется ДО вызова операции.
    caps = backend.capabilities
    assert caps.snapshot is False
    assert caps.filtered_search is False
    assert caps.metric == "cosine"
    assert caps.backend_id_kind == "uuid"

    # snapshot не заявлен — вызов отвергается по дескриптору, не деградирует молча.
    with pytest.raises(FaultError) as snap:
        backend.snapshot(_COLLECTION)
    assert snap.value.fault.type == "vector_backend.capability_unsupported"

    # filtered_search не заявлен — тот же отказ по дескриптору.
    with pytest.raises(FaultError) as filt:
        backend.filtered_search(
            _COLLECTION, (1.0, 0.0, 0.0, 0.0), k=1, allowed_ids=("a",), metric="cosine"
        )
    assert filt.value.fault.type == "vector_backend.capability_unsupported"
