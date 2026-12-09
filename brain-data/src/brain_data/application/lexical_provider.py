"""Порт lexical fallback-провайдера поиска (CH-014, application).

При недоступности векторного бэкенда поиск деградирует на lexical provider
ЧЕРЕЗ ``CapabilityHealthRegistry`` (CH-006, fallback-цепочка ``vector-search →
lexical-search``), а не через ad-hoc фолбэк (design.md решение 6). Порт
:class:`LexicalSearchProvider` принимает ТОТ ЖЕ вход, что и vector-путь
(``allowed_ids`` как pre-filter, скоуп арендатора, коллекция) и возвращает
backend-уровневые хиты (``SearchHit``: ``backend_id`` + ``score``) — сервис
резолвит их в источник ТЕМ ЖЕ резолвером и обогащает в ту же форму
:class:`~brain_data.application.search_result.SearchResult`. Отличается только
движок ранкинга и метка ``provider=lexical`` / ``degraded=true``.

MVP-реализация — PostgreSQL full-text ``tsvector``/``ts_rank`` (живой), под
теми же RLS/tenant-границей, что pgvector-путь
(:class:`~brain_data.infrastructure.pg_lexical_provider.PgLexicalSearchProvider`).
Гибрид/слияние — вне рамок: lexical строго как замена при отказе, не со-ранкер.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.vector_backend import SearchHit


class LexicalSearchProvider(Protocol):
    """Порт лексического поиска-фолбэка: тот же вход/выход, что vector-путь.

    Применяет ТЕ ЖЕ ограничения: ``allowed_ids`` как pre-filter (запись вне
    множества не попадает в top-k), ту же RLS/tenant-границу (скоуп арендатора),
    ту же коллекцию. Возвращает backend-уровневые ``SearchHit`` (``backend_id`` +
    ``score``) — сервис резолвит их в источник и помечает ``provider=lexical``.
    """

    def search(
        self,
        scope: TenantScope | None,
        collection: str,
        text: str,
        k: int,
        allowed_ids: Sequence[str],
    ) -> tuple[SearchHit, ...]:
        """Лексический k среди ``allowed_ids`` под скоупом арендатора.

        Args:
            scope: скоуп арендатора (та же tenant-граница, что у vector-пути).
            collection: коллекция лексического индекса (== коллекция векторов).
            text: текст запроса (лексический ранкинг, не эмбеддинг).
            k: число возвращаемых попаданий.
            allowed_ids: разрешённые subject'у backend_id как pre-filter ДО
                ранкинга (не post-filter).

        Returns:
            До ``k`` ``SearchHit`` в порядке лексического ранга; пустой
            ``allowed_ids`` → пустой результат (валидное «ничего», не ошибка).
        """
        ...


__all__ = ["LexicalSearchProvider"]
