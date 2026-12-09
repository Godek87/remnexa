"""PgVectorBackend — живой адаптер полного контракта VectorBackend (CH-013).

Первый ЖИВОЙ адаптер :class:`~brain_data.application.vector_backend.VectorBackend`
(design.md решение 2): расширяет :class:`PgVectorWriter` (CH-012, upsert-часть)
query- и lifecycle-частью поверх установленного pgvector 0.8.6. Один класс
удовлетворяет ОБОИМ портам (``VectorWriter`` и ``VectorBackend``) — пайплайн
CH-012 продолжает писать через ``VectorWriter`` без изменений, CH-014 читает
через ``VectorBackend`` (статическая совместимость с обоими — mypy-аннотация в
тестах, паттерн CH-011/012).

* ``search`` — ``ORDER BY embedding <=> :q LIMIT k`` (cosine по метрике
  коллекции; opclass HNSW-индекса CH-012 — ``vector_cosine_ops``);
* ``filtered_search`` — pre-filter разрешённых ID обычным SQL
  ``WHERE vector_id = ANY(:ids) ORDER BY … LIMIT k`` (НЕ post-filter: запись вне
  ``allowed_ids`` не попадает в top-k даже при большем score — задел под
  INV-DATA-007 скоупинга CH-014);
* ``delete`` — ``DELETE … WHERE vector_id = ANY(:ids)`` под RLS;
* ``snapshot`` — best-effort MVP: pgvector снапшотится вместе с БД (стык
  brain-storage), здесь метод возвращает идентификатор-маркер эпохи снапшота.

Метрика коллекции — ``cosine`` (соответствует opclass индекса CH-012); запрос с
иной метрикой отвергается ``vector_backend.metric_mismatch`` (расхождение recall
между бэкендами не маскируется). tenant-скоуп — PostgreSQL RLS (унаследован от
``PgVectorWriter``); ``native_tenant_scope = True``.

Живой тест — обязан исполняться (правило проекта «скипается = не готово»); skip
только в окружениях без extension.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg import sql

from brain_data.application.vector_backend import (
    BackendCapabilities,
    SearchHit,
    ensure_capability,
)
from brain_data.infrastructure.pgvector_writer import PgVectorWriter, _vector_literal

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.vector_backend import DistanceMetric

# Операторы расстояния pgvector по метрике коллекции (design.md решение 8):
# cosine ``<=>`` — метрика HNSW-индекса CH-012 (opclass vector_cosine_ops).
_METRIC_OPERATORS: dict[str, str] = {"cosine": "<=>", "l2": "<->", "dot": "<#>"}

# Метрика коллекций pgvector-адаптера MVP — cosine (соответствует opclass
# индекса CH-012). Иная метрика запроса отвергается metric_mismatch.
_COLLECTION_METRIC: DistanceMetric = "cosine"


class PgVectorBackend(PgVectorWriter):
    """Живой адаптер ``VectorBackend`` поверх pgvector (расширяет писателя).

    Наследует idempotent upsert / build_index / count / RLS-скоуп у
    :class:`PgVectorWriter`; добавляет ``search`` / ``filtered_search`` /
    ``delete`` / ``snapshot``. Метрика коллекции — cosine (opclass индекса
    CH-012); ``BackendCapabilities`` объявляет поддержку ``filtered_search`` /
    ``snapshot`` / нативного tenant-скоупа (RLS) и тип backend-ID ``uuid``.
    """

    def __init__(self, dsn: str, scope: TenantScope | None) -> None:
        """Принимает DSN роли приложения и скоуп арендатора (как у писателя)."""
        super().__init__(dsn, scope)
        self._capabilities = BackendCapabilities(
            filtered_search=True,
            snapshot=True,
            native_tenant_scope=True,
            metric=_COLLECTION_METRIC,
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
                равна метрике коллекции (cosine для MVP-адаптера).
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
        """K ближайших ``ORDER BY embedding <=> :q LIMIT k`` под RLS."""
        self._require_metric(metric)
        return self._knn(collection, query_vector, k, None, metric)

    def filtered_search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed_ids: Sequence[str],
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """k-NN среди ``allowed_ids`` pre-filter SQL ``WHERE vector_id = ANY``.

        Pre-filter, не post-filter (design.md требование, INV-DATA-007): фильтр
        разрешённых ID применяется в самом запросе ДО ``ORDER BY … LIMIT k`` —
        запись вне множества не попадает в top-k даже при лучшем score.
        """
        ensure_capability(self._capabilities, "filtered_search")
        self._require_metric(metric)
        return self._knn(collection, query_vector, k, list(allowed_ids), metric)

    def _knn(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed_ids: list[str] | None,
        metric: str,
    ) -> tuple[SearchHit, ...]:
        """Исполняет k-NN под RLS; ``allowed_ids`` (если задан) — SQL pre-filter.

        Отсутствующая коллекция — пустой результат. score — само расстояние
        оператора метрики (``<=>``/``<->``/``<#>``); порядок — ``ASC`` (ближе =
        меньше), паритет с ``ORDER BY`` pgvector.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        operator = _METRIC_OPERATORS[metric]
        literal = _vector_literal(tuple(float(value) for value in query_vector))
        where = (
            sql.SQL(" WHERE vector_id = ANY(%(ids)s)")
            if allowed_ids is not None
            else sql.SQL("")
        )
        statement = sql.SQL(
            "SELECT vector_id, embedding {op} %(q)s::vector AS score"
            " FROM {table}{where}"
            " ORDER BY embedding {op} %(q)s::vector ASC LIMIT %(k)s"
        ).format(
            op=sql.SQL(operator),
            table=sql.Identifier(collection),
            where=where,
        )
        params: dict[str, object] = {"q": literal, "k": k}
        if allowed_ids is not None:
            params["ids"] = allowed_ids
        with self._scoped.connection(checked) as conn:
            if not self._collection_exists(conn, collection):
                return ()
            rows = conn.execute(statement, params).fetchall()
        return tuple(
            SearchHit(backend_id=cast("str", row[0]), score=float(row[1]))
            for row in rows
        )

    def delete(self, collection: str, backend_ids: Sequence[str]) -> None:
        """Удаляет записи коллекции по backend-native ID (== ``vector_id``) под RLS.

        Отсутствующая коллекция или пустой список — no-op.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        if not backend_ids:
            return
        checked = require_scope(self._scope)
        with self._scoped.connection(checked) as conn:
            if not self._collection_exists(conn, collection):
                return
            conn.execute(
                sql.SQL("DELETE FROM {table} WHERE vector_id = ANY(%s)").format(
                    table=sql.Identifier(collection)
                ),
                (list(backend_ids),),
            )

    def snapshot(self, collection: str) -> str:
        """Снимок коллекции (best-effort MVP): pgvector снапшотится с БД.

        Полноценная epoch-attach-семантика снапшотов не-PG бэкендов решается
        позже (design.md «Открытые вопросы» п. 4, стык CH-015); здесь —
        идентификатор-маркер снапшота коллекции.

        Raises:
            FaultError: ``vector_backend.capability_unsupported`` — если
                дескриптор не заявляет snapshot; ``scope.missing_tenant``.
        """
        ensure_capability(self._capabilities, "snapshot")
        require_scope(self._scope)
        version = self._snapshots.get(collection, 0) + 1
        self._snapshots[collection] = version
        return f"{collection}@snap{version}"


__all__ = ["PgVectorBackend"]
