"""QdrantBackend — адаптер VectorBackend поверх Qdrant local mode (CH-013).

Реализует полный контракт
:class:`~brain_data.application.vector_backend.VectorBackend` (design.md решение
3, extra ``qdrant``) поверх embedded-клиента Qdrant
(``QdrantClient(":memory:")`` / ``path=``) — живой прогон и бенчмарк без внешнего
кластера. Драйвер ``qdrant_client`` импортируется ЛЕНИВО за guard'ом (INV-ML-001-
дух, паттерн коннекторов brain-data): ядро реестра адаптер не тянет.

* backend-native ID — ``uint64`` point-id Qdrant; canonical ``vector_id`` (строка
  контрактного стека) отображается в стабильный производный ``uint64`` внутренним
  идемпотентным аллокатором (``vector_id`` восстанавливается по payload —
  ``SearchHit.backend_id`` возвращает исходную строку, реверс разрешим);
* ``search`` — ``query_points`` (метрика cosine коллекции); ``filtered_search`` —
  pre-filter множества разрешённых ID КАЧЕСТВЕННЫМ points-фильтром Qdrant
  (``HasIdCondition`` по point-id) ДО k-NN, а не post-filter: запись вне
  ``allowed_ids`` не попадает в top-k даже при большем score;
* **tenant-изоляция — рулинг контроллера вариант (а): tenant-scoped коллекции.**
  Имя коллекции несёт tenant (``{tenant}__{collection}``); арендатор B физически
  не видит коллекцию арендатора A (жёсткая граница, не payload-фильтр).
  ``native_tenant_scope = True``;
* ``snapshot`` — Qdrant local mode снапшоты коллекций не поддерживает надёжно на
  MVP → ``capabilities.snapshot = False``: вызов честно отвергается
  ``vector_backend.capability_unsupported`` (не деградирует молча, design.md
  «Открытые вопросы» п. 4).

Метрика коллекции — cosine; запрос с иной метрикой отвергается
``vector_backend.metric_mismatch`` (расхождение recall между бэкендами не
маскируется). Qdrant cosine ``score`` — similarity (больше = ближе); порядок хитов
сохраняет backend-native (ближайший первым).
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
    from uuid import UUID

    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.vector_backend import DistanceMetric
    from brain_data.domain.vectorization import VectorRecord

_COLLECTION_METRIC: DistanceMetric = "cosine"

# payload-ключ, несущий исходный canonical vector_id (строку контрактного стека):
# point-id Qdrant производный uint64, а SearchHit.backend_id обязан вернуть строку.
_PAYLOAD_VECTOR_ID = "vector_id"


def _stable_point_id(vector_id: str) -> int:
    """Детерминированно отображает строковый ``vector_id`` в стабильный uint64.

    Идемпотентно (тот же ``vector_id`` → тот же point-id) и стабильно во времени
    (не зависит от рандомизации ``hash``): FNV-1a 64-бит по UTF-8. Коллизии на
    практике пренебрежимо редки; payload несёт исходную строку — реверс всегда
    точен по payload, а не по обратимости хэша.

    Args:
        vector_id: canonical ``vector_id`` записи (строка контрактного стека).

    Returns:
        Стабильный неотрицательный ``uint64`` point-id.
    """
    h = 0xCBF29CE484222325
    for byte in vector_id.encode("utf-8"):
        h ^= byte
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


class QdrantBackend:
    """Адаптер ``VectorBackend`` поверх Qdrant local mode (tenant-scoped коллекции).

    Один экземпляр скоуплен арендатором (как ``PgVectorBackend``): имя физической
    коллекции Qdrant несёт ``tenant_id`` — поиск не пересекает границу арендатора
    физически (рулинг вариант (а)). ``BackendCapabilities`` заявляет
    ``filtered_search=True``, ``snapshot=False`` (local mode), ``uint64``
    backend-ID, ``native_tenant_scope=True``.
    """

    def __init__(
        self,
        scope: TenantScope | None,
        *,
        location: str = ":memory:",
        client: Any = None,  # noqa: ANN401 — тип клиента известен лишь с extra
    ) -> None:
        """Строит адаптер поверх embedded Qdrant; драйвер импортируется лениво.

        Args:
            scope: скоуп арендатора (коллекции tenant-scoped; операции без скоупа
                отвергаются ``scope.missing_tenant``).
            location: ``:memory:`` (embedded in-process) либо путь каталога
                (embedded persistent). Внешний кластер MVP не использует.
                Игнорируется, если задан ``client``.
            client: готовый ``QdrantClient`` для РАЗДЕЛЯЕМОГО shared-бэкенда
                (несколько tenant-scoped адаптеров на один клиент — граница
                арендатора обеспечивается именем коллекции ``{tenant}__{col}``,
                рулинг вариант (а)). Local-mode Qdrant держит эксклюзивный лок на
                каталог хранилища — конкурентный доступ нескольких скоупов
                возможен только через ОДИН клиент, не через два ``path=``.
        """
        from qdrant_client import QdrantClient

        self._scope = scope
        if client is not None:
            self._client = client
        else:
            # ``:memory:`` — in-process embedded (аргумент ``location``); каталог —
            # persistent embedded (аргумент ``path``): local-mode Qdrant различает
            # их именно параметром, ``location=<путь>`` трактуется как хост URL.
            self._client = (
                QdrantClient(location=location)
                if location == ":memory:"
                else QdrantClient(path=location)
            )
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

    def _physical(self, collection: str) -> str:
        """Возвращает физическое имя tenant-scoped коллекции (граница арендатора).

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        return f"{checked.tenant_id}__{collection}"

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

    def _ensure_collection(self, physical: str, dimension: int) -> None:
        """Создаёт tenant-scoped коллекцию с cosine-метрикой, если её ещё нет."""
        from qdrant_client import models

        if self._client.collection_exists(physical):
            return
        self._client.create_collection(
            physical,
            vectors_config=models.VectorParams(
                size=dimension, distance=models.Distance.COSINE
            ),
        )

    def upsert(self, collection: str, batch: Sequence[VectorRecord]) -> None:
        """Идемпотентный upsert батча в tenant-scoped коллекцию по point-id.

        Point-id производен от ``vector_id`` детерминированно
        (:func:`_stable_point_id`): повтор того же ``vector_id`` перезаписывает ту
        же точку (идемпотентность, паритет с ``VectorWriter`` CH-012). Payload
        несёт исходный ``vector_id`` — ``SearchHit.backend_id`` вернёт строку.
        """
        from qdrant_client import models

        if not batch:
            return
        physical = self._physical(collection)
        dimension = len(batch[0].values)
        self._ensure_collection(physical, dimension)
        points = [
            models.PointStruct(
                id=_stable_point_id(record.vector_id),
                vector=list(record.values),
                payload={_PAYLOAD_VECTOR_ID: record.vector_id},
            )
            for record in batch
        ]
        self._client.upsert(physical, points=points)

    def build_index(self, collection: str) -> None:
        """ANN-индекс Qdrant строится автоматически при upsert — MVP no-op."""
        # Индексирование Qdrant онлайн; отдельный build_index на MVP не требуется.

    def count(self, collection: str) -> int:
        """Возвращает число точек в tenant-scoped коллекции (0, если её нет)."""
        physical = self._physical(collection)
        if not self._client.collection_exists(physical):
            return 0
        return int(self._client.count(physical).count)

    def search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """K ближайших ``query_points`` по cosine в tenant-scoped коллекции."""
        self._require_metric(metric)
        return self._query(collection, query_vector, k, None)

    def filtered_search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed_ids: Sequence[str],
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """k-NN среди ``allowed_ids`` pre-filter Qdrant points-фильтром (HasId).

        Множество разрешённых entity ID применяется КАЧЕСТВЕННЫМ points-фильтром
        Qdrant (``HasIdCondition`` по производным point-id) ДО k-NN, не
        post-filter: запись вне ``allowed_ids`` не попадает в top-k даже при
        лучшем score (design.md требование, INV-DATA-007).
        """
        ensure_capability(self._capabilities, "filtered_search")
        self._require_metric(metric)
        return self._query(collection, query_vector, k, list(allowed_ids))

    def _query(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed_ids: list[str] | None,
    ) -> tuple[SearchHit, ...]:
        """Исполняет k-NN; ``allowed_ids`` (если задан) — points-pre-filter.

        Отсутствующая коллекция — пустой результат. ``SearchHit.backend_id`` —
        исходный ``vector_id`` из payload (реверс к canonical разрешим);
        ``score`` — cosine similarity Qdrant (порядок backend-native).
        """
        from qdrant_client import models

        physical = self._physical(collection)
        if not self._client.collection_exists(physical):
            return ()
        query_filter = None
        if allowed_ids is not None:
            allowed_point_ids: list[int | str | UUID] = [
                _stable_point_id(vid) for vid in allowed_ids
            ]
            query_filter = models.Filter(
                must=[models.HasIdCondition(has_id=allowed_point_ids)]
            )
        response = self._client.query_points(
            physical,
            query=list(query_vector),
            limit=k,
            query_filter=query_filter,
            with_payload=True,
        )
        return tuple(
            SearchHit(
                backend_id=str(point.payload[_PAYLOAD_VECTOR_ID]),
                score=float(point.score),
            )
            for point in response.points
            if point.payload is not None
        )

    def delete(self, collection: str, backend_ids: Sequence[str]) -> None:
        """Удаляет точки tenant-scoped коллекции по ``vector_id`` (lifecycle)."""
        from qdrant_client import models

        if not backend_ids:
            return
        physical = self._physical(collection)
        if not self._client.collection_exists(physical):
            return
        delete_point_ids: list[int | str | UUID] = [
            _stable_point_id(vid) for vid in backend_ids
        ]
        self._client.delete(
            physical, points_selector=models.PointIdsList(points=delete_point_ids)
        )

    def snapshot(self, collection: str) -> str:
        """Снапшот НЕ поддержан local-mode адаптером — честный отказ.

        Raises:
            FaultError: ``vector_backend.capability_unsupported`` — всегда
                (``capabilities.snapshot = False``): не деградирует молча
                (design.md «Открытые вопросы» п. 4).
        """
        ensure_capability(self._capabilities, "snapshot")
        # Недостижимо: snapshot=False всегда отвергается ensure_capability выше.
        msg = "snapshot Qdrant local mode не поддержан"  # pragma: no cover
        raise AssertionError(msg)  # pragma: no cover


__all__ = ["QdrantBackend"]
