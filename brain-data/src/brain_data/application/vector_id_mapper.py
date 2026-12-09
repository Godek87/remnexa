"""Порт двунаправленного маппинга canonical UUID ↔ backend-native ID (CH-013).

Capability ``vector-id-mapping`` (design.md решение 5): canonical entity ID
(UUID) первичен и НЕ заменяется внутренним ID бэкенда. :class:`VectorIdMapper`
хранит явный персистентный двунаправленный маппинг ``canonical_uuid ↔
backend_id`` (``uint64`` для TurboVec ``IdMapIndex`` / Qdrant point-id; для
pgvector backend-ID тождествен UUID — но через единый интерфейс). Правила:

* **аллокация идемпотентна** — повторный upsert той же canonical-сущности даёт
  тот же ``backend_id`` (:meth:`allocate`); маппинг стабилен во времени;
* **прямой резолв** — ``backend_id`` неизвестной canonical-сущности отвергается
  ``vector_id.mapping_missing`` (:meth:`backend_id_of`);
* **реверс обязателен** — результат поиска (``SearchHit.backend_id``) реверсом
  разрешается к canonical UUID (:meth:`canonical_of`, INV-DATA-009); отсутствие
  обратного маппинга для существующего backend_id отвергается
  ``vector_id.reverse_unresolved``.

Маппинг хранится под RLS-скоупом арендатора (реализация — ``SqlVectorIdMapper``,
infrastructure); порт от хранилища не зависит — тяжёлое за адаптером.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope


class VectorIdMapper(Protocol):
    """Порт маппинга canonical UUID ↔ backend-native ID (capability).

    Двунаправленный, персистентный, идемпотентный; хранится под скоупом
    арендатора (RLS). Реверс ``backend_id -> canonical_uuid`` обязателен: без
    него результат ``search`` не разрешается к записи (INV-DATA-009).
    """

    def allocate(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> str:
        """Идемпотентно аллоцирует backend-native ID для canonical-сущности.

        Повторный вызов для той же ``canonical_uuid`` возвращает тот же
        ``backend_id`` (аллокация идемпотентна — повтор upsert стабилен).

        Args:
            scope: скоуп арендатора (маппинг скоуплен, RLS).
            collection: коллекция, в рамках которой действует маппинг.
            canonical_uuid: canonical entity ID (первичен).

        Returns:
            backend-native ID сущности (тот же при повторе).
        """
        ...

    def backend_id_of(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> str:
        """Возвращает backend_id известной canonical-сущности.

        Raises:
            FaultError: ``vector_id.mapping_missing`` — маппинг для
                ``canonical_uuid`` не создан.
        """
        ...

    def canonical_of(
        self, scope: TenantScope | None, collection: str, backend_id: str
    ) -> str:
        """Реверсом разрешает backend_id к canonical UUID (INV-DATA-009).

        Raises:
            FaultError: ``vector_id.reverse_unresolved`` — обратного маппинга
                для существующего backend_id нет (результат поиска не
                разрешается к записи).
        """
        ...


__all__ = ["VectorIdMapper"]
