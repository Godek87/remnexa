"""Значение видимой/реплей-версии индекса (CH-014, application).

Конкретная реализация протокола
:class:`~brain_data.application.search_service.IndexVersionView`: единый
согласованный коммит ``(index_version, lineage)`` + модель версии и координаты
бэкенда/коллекции (design.md решение 7). Иммутабельно.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from brain_data.domain.vectorization import EmbeddingModelRef


class IndexVersion(BaseModel):
    """Согласованная версия индекса: идентификатор + бэкенд/коллекция + модель.

    Инварианты (construction-time, принуждаются pydantic):
        * ``index_version`` непуст — единый видимый коммит версии;
        * ``backend`` / ``collection`` непусты — где живёт индекс версии;
        * ``model_ref`` — модель+версия, писавшая индекс (эмбеддинг запроса);
        * ``lineage`` непуст — обратный путь версии до снапшота;
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    index_version: str = Field(min_length=1)
    backend: str = Field(min_length=1)
    collection: str = Field(min_length=1)
    model_ref: EmbeddingModelRef
    lineage: tuple[str, ...] = Field(min_length=1)


__all__ = ["IndexVersion"]
