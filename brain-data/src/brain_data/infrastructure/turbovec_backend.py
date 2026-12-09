"""TurboVecBackend — адаптер VectorBackend поверх turbovec IdMapIndex (CH-013).

Реализует полный контракт
:class:`~brain_data.application.vector_backend.VectorBackend` (design.md решение
3, extra ``turbovec``) поверх embedded-библиотеки ``turbovec`` (MIT, 1.0.0 —
открытый вопрос 3 закрыт положительно, зафиксировано в ADR-0006). Драйвер
``turbovec``/``numpy`` импортируется ЛЕНИВО за guard'ом (INV-ML-001-дух): ядро
реестра адаптер не тянет.

* ``turbovec.IdMapIndex`` держит стабильные ВНЕШНИЕ ``uint64`` ID (``add_with_ids``
  / ``search(..., allowlist=)`` / ``remove``): canonical ``vector_id`` (строка
  контрактного стека) отображается в стабильный производный ``uint64``
  (:func:`_stable_id`, FNV-1a), обратная таблица uint64→строка ведётся адаптером —
  ``SearchHit.backend_id`` возвращает исходную строку (реверс разрешим);
* ``filtered_search`` — allowlist-фильтр ``IdMapIndex.search(allowlist=...)``:
  pre-filter ПО ПОСТРОЕНИЮ (top-k ограничивается разрешёнными ID внутри движка ДО
  отбора), запись вне ``allowed_ids`` не попадает в результат даже при лучшем
  score (design.md требование, INV-DATA-007);
* **tenant-изоляция — рулинг контроллера вариант (а): отдельный индекс на
  арендатора.** Каждый ``(tenant, collection)`` — свой ``IdMapIndex``: арендатор B
  физически не видит векторов арендатора A (жёсткая граница, не фильтр по коду).
  ``native_tenant_scope = True``;
* ``snapshot`` — turbovec ``IdMapIndex`` персистит через ``sync``/``write``, но
  epoch-attach снапшот-семантика контракта на MVP не реализована → честно
  ``capabilities.snapshot = False`` (вызов отвергается
  ``vector_backend.capability_unsupported``, не деградирует молча; design.md
  «Открытые вопросы» п. 4).

Метрика коллекции — cosine (turbovec ``score`` — cosine similarity, больше =
ближе); запрос с иной метрикой отвергается ``vector_backend.metric_mismatch``.
Размерность индекса turbovec — кратна 8: короткие векторы дополняются нулями
(``_pad``), паддинг косинус не искажает. Порядок хитов — backend-native (ближайший
первым по similarity).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

from brain_data.application.vector_backend import (
    BackendCapabilities,
    SearchHit,
    ensure_capability,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.vector_backend import DistanceMetric
    from brain_data.domain.vectorization import VectorRecord

_COLLECTION_METRIC: DistanceMetric = "cosine"

# turbovec IdMapIndex требует размерность, кратную 8; короткие векторы паддятся
# нулями — на косинус паддинг нулями не влияет (скалярное произведение и нормы
# неизменны по добавленным нулевым координатам).
_DIM_MULTIPLE = 8


def _stable_id(vector_id: str) -> int:
    """Детерминированно отображает строковый ``vector_id`` в стабильный uint64.

    Идемпотентно и стабильно во времени (FNV-1a 64-бит, не зависит от
    рандомизации ``hash``): повтор того же ``vector_id`` → тот же внешний ID.
    Обратная таблица uint64→строка ведётся адаптером, реверс точен.

    Args:
        vector_id: canonical ``vector_id`` записи (строка контрактного стека).

    Returns:
        Стабильный неотрицательный ``uint64`` внешний ID.
    """
    h = 0xCBF29CE484222325
    for byte in vector_id.encode("utf-8"):
        h ^= byte
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def _padded_dim(dimension: int) -> int:
    """Округляет размерность вверх до кратного 8 (требование turbovec)."""
    remainder = dimension % _DIM_MULTIPLE
    if remainder == 0:
        return dimension
    return dimension + (_DIM_MULTIPLE - remainder)


class _TenantIndex:
    """Индекс одного арендатора+коллекции: turbovec ``IdMapIndex`` + реверс-таблица.

    Держит стабильные внешние ``uint64`` ID и обратную таблицу uint64→``vector_id``
    (строка). ``prepare`` вызывается лениво перед первым поиском (прогрев кэшей и
    id→slot карты). Пересборка индекса при удалении не требуется — ``remove``
    поддержан нативно.
    """

    def __init__(self, index: object, padded_dim: int) -> None:
        """Хранит движок turbovec, целевую размерность и реверс-таблицу."""
        self._index = index
        self._padded_dim = padded_dim
        self._reverse: dict[int, str] = {}
        self._prepared = False

    def add(self, records: Sequence[VectorRecord]) -> None:
        """Идемпотентно добавляет записи: повтор ``vector_id`` перезаписывает."""
        import numpy as np

        vectors = np.zeros((len(records), self._padded_dim), dtype=np.float32)
        ids = np.empty(len(records), dtype=np.uint64)
        for row, record in enumerate(records):
            vectors[row, : len(record.values)] = record.values
            ext_id = _stable_id(record.vector_id)
            ids[row] = ext_id
            # Идемпотентность: повтор того же vector_id перезаписывает точку —
            # remove старого перед add (add_with_ids отвергает существующий id).
            if self._index.contains(ext_id):  # type: ignore[attr-defined]
                self._index.remove(ext_id)  # type: ignore[attr-defined]
            self._reverse[ext_id] = record.vector_id
        self._index.add_with_ids(vectors, ids)  # type: ignore[attr-defined]
        self._prepared = False

    def _prepare(self) -> None:
        """Лениво прогревает кэши поиска перед первым запросом."""
        if not self._prepared:
            self._index.prepare()  # type: ignore[attr-defined]
            self._prepared = True

    def query(
        self, query_vector: Sequence[float], k: int, allowed_ids: list[str] | None
    ) -> tuple[SearchHit, ...]:
        """k-NN; ``allowed_ids`` (если задан) — allowlist pre-filter движка.

        Неизвестные индексу ID в ``allowed_ids`` (в т.ч. ID чужого арендатора —
        индекс tenant-scoped) отфильтровываются ДО вызова движка: turbovec
        отвергает allowlist с отсутствующими ID (``KeyError``), тогда как
        pgvector (``WHERE = ANY``) и Qdrant (``HasIdCondition``) их молча
        игнорируют — наблюдаемый контракт ``filtered_search`` обязан совпадать
        на трёх адаптерах (сценарий 5.1): такие ID просто не попадают в выдачу.
        """
        import numpy as np

        self._prepare()
        query = np.zeros((1, self._padded_dim), dtype=np.float32)
        query[0, : len(query_vector)] = query_vector
        allowlist = None
        if allowed_ids is not None:
            present = [
                ext_id
                for ext_id in (_stable_id(vid) for vid in allowed_ids)
                if ext_id in self._reverse
            ]
            if not present:
                # Пустой allowlist после фильтрации: разрешённых записей в ЭТОМ
                # индексе нет — честный пустой результат без вызова движка.
                return ()
            allowlist = np.array(present, dtype=np.uint64)
        scores, ids = self._index.search(query, k, allowlist=allowlist)  # type: ignore[attr-defined]
        hits: list[SearchHit] = []
        for score, ext_id in zip(scores[0], ids[0], strict=True):
            vector_id = self._reverse.get(int(ext_id))
            if vector_id is not None:
                hits.append(SearchHit(backend_id=vector_id, score=float(score)))
        return tuple(hits)

    def remove(self, vector_ids: Sequence[str]) -> None:
        """Удаляет записи по ``vector_id`` (lifecycle)."""
        for vid in vector_ids:
            ext_id = _stable_id(vid)
            if self._index.contains(ext_id):  # type: ignore[attr-defined]
                self._index.remove(ext_id)  # type: ignore[attr-defined]
                self._reverse.pop(ext_id, None)
        self._prepared = False

    def count(self) -> int:
        """Возвращает число записей (по реверс-таблице живых внешних ID)."""
        return len(self._reverse)


class TurboVecBackend:
    """Адаптер ``VectorBackend`` поверх turbovec (отдельный индекс на арендатора).

    Каждый ``(tenant, collection)`` — свой ``IdMapIndex`` (tenant-scoped, рулинг
    вариант (а)): поиск не пересекает границу арендатора физически.
    ``BackendCapabilities`` заявляет ``filtered_search=True``, ``snapshot=False``,
    ``uint64`` backend-ID, ``native_tenant_scope=True``.
    """

    def __init__(self, scope: TenantScope | None) -> None:
        """Строит адаптер; движок turbovec конструируется лениво per-коллекция.

        Args:
            scope: скоуп арендатора (индексы tenant-scoped; операции без скоупа
                отвергаются ``scope.missing_tenant``).
        """
        import turbovec  # noqa: F401 — ленивый guard extra (проверка наличия)

        self._scope = scope
        self._indexes: dict[tuple[str, str], _TenantIndex] = {}
        self._capabilities = BackendCapabilities(
            filtered_search=True,
            snapshot=False,
            native_tenant_scope=True,
            metric=_COLLECTION_METRIC,
            backend_id_kind="uint64",
        )

    @property
    def capabilities(self) -> BackendCapabilities:
        """Дескриптор возможностей адаптера (инспектируется до вызова)."""
        return self._capabilities

    def _key(self, collection: str) -> tuple[str, str]:
        """Возвращает tenant-scoped ключ индекса (граница арендатора).

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        return (checked.tenant_id, collection)

    def _require_metric(self, metric: DistanceMetric) -> None:
        """Отвергает запрос с метрикой, не совпадающей с метрикой коллекции.

        Raises:
            FaultError: ``vector_backend.metric_mismatch``.
        """
        if metric != self._capabilities.metric:
            raise_fault(
                "vector_backend.metric_mismatch",
                f"метрика запроса {metric!r} не совпадает с метрикой коллекции "
                f"{self._capabilities.metric!r}",
            )

    def _index_for(self, collection: str, dimension: int) -> _TenantIndex:
        """Возвращает (создавая при первом обращении) tenant-scoped индекс."""
        import turbovec

        key = self._key(collection)
        existing = self._indexes.get(key)
        if existing is not None:
            return existing
        padded = _padded_dim(dimension)
        index: Any = turbovec.IdMapIndex()
        created = _TenantIndex(index, padded)
        self._indexes[key] = created
        return created

    def upsert(self, collection: str, batch: Sequence[VectorRecord]) -> None:
        """Идемпотентный upsert батча в tenant-scoped индекс по ``vector_id``."""
        if not batch:
            return
        index = self._index_for(collection, len(batch[0].values))
        index.add(batch)

    def build_index(self, collection: str) -> None:
        """Turbovec индексирует при add; отдельный build_index — MVP no-op."""
        # Прогрев кэшей выполняется лениво в _TenantIndex.query перед поиском.

    def count(self, collection: str) -> int:
        """Возвращает число векторов в tenant-scoped индексе (0, если нет)."""
        index = self._indexes.get(self._key(collection))
        return 0 if index is None else index.count()

    def search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """K ближайших по cosine в tenant-scoped индексе turbovec."""
        self._require_metric(metric)
        index = self._indexes.get(self._key(collection))
        if index is None:
            return ()
        return index.query(query_vector, k, None)

    def filtered_search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed_ids: Sequence[str],
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """k-NN среди ``allowed_ids`` allowlist-фильтром turbovec (pre-filter).

        allowlist движка ограничивает top-k разрешёнными ID ПО ПОСТРОЕНИЮ (внутри
        поиска, ДО отбора), не post-filter: запись вне ``allowed_ids`` не попадает
        в результат даже при лучшем score (design.md, INV-DATA-007).
        """
        ensure_capability(self._capabilities, "filtered_search")
        self._require_metric(metric)
        index = self._indexes.get(self._key(collection))
        if index is None:
            return ()
        return index.query(query_vector, k, list(allowed_ids))

    def delete(self, collection: str, backend_ids: Sequence[str]) -> None:
        """Удаляет записи tenant-scoped индекса по ``vector_id`` (lifecycle)."""
        if not backend_ids:
            return
        index = self._indexes.get(self._key(collection))
        if index is None:
            return
        index.remove(backend_ids)

    def snapshot(self, collection: str) -> str:
        """Снапшот НЕ поддержан адаптером на MVP — честный отказ.

        Raises:
            FaultError: ``vector_backend.capability_unsupported`` — всегда
                (``capabilities.snapshot = False``): не деградирует молча
                (design.md «Открытые вопросы» п. 4).
        """
        ensure_capability(self._capabilities, "snapshot")
        # Недостижимо: snapshot=False всегда отвергается ensure_capability выше.
        msg = "snapshot turbovec на MVP не поддержан"  # pragma: no cover
        raise AssertionError(msg)  # pragma: no cover


__all__ = ["TurboVecBackend"]
