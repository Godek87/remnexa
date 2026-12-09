"""Тест 4.4 CH-012: вектор без провенанса не создаётся (негативный, INV-DATA-001).

Ровно один тест на Scenario «Вектор без провенанса не создаётся (негативный,
INV-DATA-001)» спеки vectorization-runtime (MUST). ``VectorRecord``
provenance-first: конструирование без полей ``source`` / ``source_version``
отвергается ``BrainFault`` типа ``vector.provenance_missing`` — вектор не
создаётся, запись в бэкенд не выполняется. Юнит: доменная модель, обвязки нет.
"""

from __future__ import annotations

import pytest
from brain_fabric import FaultError

from brain_data import (
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

_TRANSFORMATION = VectorTransformation(
    strategy="schema_aware_row_embedding", chunker_version="cv1"
)
_EMBEDDING = VectorEmbedding(model_id="stub-embed", model_version="v1", dimension=2)
_SOURCE = VectorSource(
    system="postgresql",
    database="crm",
    table="customers",
    primary_key={"customer_id": "1"},
)
_VERSION = VectorSourceVersion(snapshot_id="epc_1")


def test_vector_without_source_rejected() -> None:
    """WHEN конструируется ``VectorRecord`` без ``source`` — THEN отказ.

    ``BrainFault`` типа ``vector.provenance_missing``; вектор не создаётся.
    """
    with pytest.raises(FaultError) as excinfo:
        VectorRecord(
            vector_id="vec_1",
            values=(0.1, 0.2),
            source=None,  # type: ignore[arg-type]
            source_version=_VERSION,
            transformation=_TRANSFORMATION,
            embedding=_EMBEDDING,
        )
    assert excinfo.value.fault.type == "vector.provenance_missing"


def test_vector_without_source_version_rejected() -> None:
    """WHEN конструируется ``VectorRecord`` без ``source_version`` — THEN отказ.

    ``BrainFault`` типа ``vector.provenance_missing``; вектор не создаётся.
    """
    with pytest.raises(FaultError) as excinfo:
        VectorRecord(
            vector_id="vec_1",
            values=(0.1, 0.2),
            source=_SOURCE,
            source_version=None,  # type: ignore[arg-type]
            transformation=_TRANSFORMATION,
            embedding=_EMBEDDING,
        )
    assert excinfo.value.fault.type == "vector.provenance_missing"


def test_vector_with_full_provenance_constructs() -> None:
    """WHEN провенанс полон — THEN запись конструируется (позитивный контроль).

    Подтверждает, что отказ вызван именно отсутствием провенанса, а не иным
    инвариантом: полностью снабжённая провенансом запись создаётся.
    """
    record = VectorRecord(
        vector_id="vec_1",
        values=(0.1, 0.2),
        source=_SOURCE,
        source_version=_VERSION,
        transformation=_TRANSFORMATION,
        embedding=_EMBEDDING,
    )
    assert record.source.primary_key == {"customer_id": "1"}
    assert record.source_version.snapshot_id == "epc_1"
