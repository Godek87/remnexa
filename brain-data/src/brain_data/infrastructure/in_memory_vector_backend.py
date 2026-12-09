"""In-memory эталон контракта ``VectorBackend`` поверх писателя (CH-013).

Референс наблюдаемого контракта :class:`VectorBackend` для контрактных тестов
(design.md решение 1, задача 5.1/5.7): расширяет
:class:`InMemoryVectorWriter` (upsert-часть CH-012) query- и lifecycle-частью
(``search`` / ``filtered_search`` / ``delete`` / ``snapshot``). Живой эталон —
``PgVectorBackend``; наблюдаемый контракт совпадает (различия только в
:class:`BackendCapabilities`). Backend-native ID здесь тождествен ``vector_id``
записи (тип ``uuid``) — маппинг canonical ↔ backend ведёт
:class:`~brain_data.infrastructure.sql_vector_id_mapper.InMemoryVectorIdMapper`.

Поиск — точный (brute-force) по метрике коллекции: k ближайших по score. Это
делает контрактный тест независимым от ANN-приближения и служит эталоном recall
для бенчмарка (задача 4, W2). ``filtered_search`` применяет ``allowed_ids`` как
pre-filter ДО отбора top-k (не post-filter): запись вне множества не попадает в
результат даже при лучшем score.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_data.application.vector_backend import (
    BackendCapabilities,
    SearchHit,
    ensure_capability,
)
from brain_data.infrastructure.in_memory_vector_writer import InMemoryVectorWriter

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_data.application.vector_backend import DistanceMetric


def _score(query: Sequence[float], values: Sequence[float], metric: str) -> float:
    """Считает score записи по метрике; порядок «ближе = раньше» задаёт знак.

    Возвращается величина, по которой сортировка ПО ВОЗРАСТАНИЮ ставит ближайшее
    первым (паритет с ``ORDER BY`` pgvector-операторов):
    ``cosine`` — косинусное расстояние ``1 - cos``; ``l2`` — евклидово
    расстояние; ``dot`` — отрицательное скалярное произведение (больший dot =
    ближе → меньший score).
    """
    dot = sum(q * v for q, v in zip(query, values, strict=True))
    if metric == "dot":
        return -dot
    if metric == "l2":
        return math.sqrt(sum((q - v) ** 2 for q, v in zip(query, values, strict=True)))
    # cosine
    nq = math.sqrt(sum(q * q for q in query))
    nv = math.sqrt(sum(v * v for v in values))
    if nq == 0.0 or nv == 0.0:
        return 1.0
    return 1.0 - dot / (nq * nv)


class InMemoryVectorBackend(InMemoryVectorWriter):
    """In-memory эталон ``VectorBackend``: точный поиск + pre-filter + lifecycle.

    Backend-native ID тождествен ``vector_id`` (тип ``uuid``). Метрика коллекции
    — метрика адаптера (``capabilities.metric``); запрос с иной метрикой
    отвергается ``vector_backend.metric_mismatch``. Возможности объявляются
    :class:`BackendCapabilities` — вызов незаявленной операции отвергается
    ``vector_backend.capability_unsupported``.
    """

    def __init__(
        self,
        *,
        metric: DistanceMetric = "cosine",
        supports_filtered_search: bool = True,
        supports_snapshot: bool = True,
        native_tenant_scope: bool = True,
    ) -> None:
        """Создаёт эталон с настраиваемыми возможностями (для теста дескрипторов).

        Args:
            metric: метрика коллекций адаптера.
            supports_filtered_search: заявлять ли поддержку ``filtered_search``.
            supports_snapshot: заявлять ли поддержку ``snapshot``.
            native_tenant_scope: заявлять ли нативную изоляцию арендатора.
        """
        super().__init__()
        self._capabilities = BackendCapabilities(
            filtered_search=supports_filtered_search,
            snapshot=supports_snapshot,
            native_tenant_scope=native_tenant_scope,
            metric=metric,
            backend_id_kind="uuid",
        )
        self._snapshots: dict[str, int] = {}

    @property
    def capabilities(self) -> BackendCapabilities:
        """Дескриптор возможностей адаптера (инспектируется до вызова)."""
        return self._capabilities

    def _require_metric(self, metric: DistanceMetric) -> None:
        """Отвергает запрос с метрикой, не совпадающей с метрикой коллекции.

        Raises:
            FaultError: ``vector_backend.metric_mismatch`` — метрика запроса не
                равна метрике коллекции адаптера.
        """
        if metric != self._capabilities.metric:
            raise_fault(
                "vector_backend.metric_mismatch",
                f"метрика запроса {metric!r} не совпадает с метрикой коллекции "
                f"{self._capabilities.metric!r}",
            )

    def search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """Точный k-NN: k ближайших по метрике коллекции (эталон recall)."""
        self._require_metric(metric)
        return self._top_k(collection, query_vector, k, None, metric)

    def filtered_search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed_ids: Sequence[str],
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """k-NN среди ``allowed_ids`` как pre-filter ДО отбора top-k."""
        ensure_capability(self._capabilities, "filtered_search")
        self._require_metric(metric)
        return self._top_k(collection, query_vector, k, set(allowed_ids), metric)

    def _top_k(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed: set[str] | None,
        metric: str,
    ) -> tuple[SearchHit, ...]:
        """Отбирает k ближайших; ``allowed`` (если задан) — pre-filter ДО top-k."""
        records = self.records(collection)
        scored = [
            SearchHit(
                backend_id=record.vector_id,
                score=_score(query_vector, record.values, metric),
            )
            for record in records
            if allowed is None or record.vector_id in allowed
        ]
        scored.sort(key=lambda hit: (hit.score, hit.backend_id))
        return tuple(scored[:k])

    def delete(self, collection: str, backend_ids: Sequence[str]) -> None:
        """Удаляет записи коллекции по backend-native ID (== ``vector_id``)."""
        store = self._collections.get(collection)
        if store is None:
            return
        for backend_id in backend_ids:
            store.pop(backend_id, None)

    def snapshot(self, collection: str) -> str:
        """Снимает снапшот коллекции (best-effort MVP): версия-счётчик."""
        ensure_capability(self._capabilities, "snapshot")
        version = self._snapshots.get(collection, 0) + 1
        self._snapshots[collection] = version
        return f"{collection}@snap{version}"


__all__ = ["InMemoryVectorBackend"]
