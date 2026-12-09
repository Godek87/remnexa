"""Фикстуры контрактных тестов VectorBackend / VectorIdMapper (CH-013).

Строят валидные ``VectorRecord`` (provenance-first, CH-012) с заданными
``vector_id`` и значениями — общий вход для контрактных тестов бэкендов и
маппера. ``canonical`` совпадает с ``vector_id`` (canonical UUID первичен;
backend-ID pgvector/in-memory ему тождествен через единый интерфейс).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_data import (
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

DIMENSION = 4
_MODEL_ID = "stub-embed"
_MODEL_VERSION = "v1"


def make_record(vector_id: str, values: Sequence[float]) -> VectorRecord:
    """Строит валидный provenance-first ``VectorRecord`` для контрактных тестов.

    Args:
        vector_id: ключ записи (== canonical UUID для контрактного стека).
        values: координаты вектора (длина == :data:`DIMENSION`).

    Returns:
        Валидный :class:`VectorRecord` с полным провенансом источника.
    """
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
            model_id=_MODEL_ID, model_version=_MODEL_VERSION, dimension=DIMENSION
        ),
    )
