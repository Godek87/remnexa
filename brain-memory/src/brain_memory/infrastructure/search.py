"""Адаптер к существующему Brain Data SearchService; без второго индекса."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from brain_data.application.search_result import SearchQuery
from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_data.application.search_result import SearchResponse
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.service import MemoryService
    from brain_memory.domain.models import MemoryContext, MemoryNamespace, MemoryQuery


class BrainSearch(Protocol):
    """Структурный существующий API, проверяемый аннотацией SearchService."""

    def search(self, query: SearchQuery, context: BrainContext) -> SearchResponse:
        """Возвращает уже авторизованные Data hits с провенансом."""
        ...


class SearchMemoryAdapter:
    """Индекс предлагает IDs; каноническая память повторно проверяет видимость."""

    def __init__(self, search: BrainSearch, memory: MemoryService) -> None:
        """Принимает готовые сервисы; не меняет их порты."""
        self._search = search
        self._memory = memory

    def recall(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        query: MemoryQuery,
        *,
        text: str,
    ) -> MemoryContext:
        """Ограничивает поиск 100 candidates; сохраняет метки деградации/индекса."""
        self._memory.authorize(context, namespace, "read")
        response = self._search.search(
            SearchQuery(
                text=text,
                subject=context.actor,
                k=100,
                as_of_epoch=context.enterprise_epoch,
            ),
            context,
        )
        ids: set[str] = set()
        for hit in response.results:
            if hit.access_scope != namespace.scope.tenant_id:
                raise_fault("memory.denied", "поиск вернул чужой scope")
            ref = hit.source_record_ref
            if ref.system != "brain-memory" or ref.table != "brain_memory_state_v1":
                continue
            if ref.primary_key.get("namespace_key") != namespace.key:
                continue
            if hit.entity_id != ref.primary_key.get("record_id"):
                raise_fault("memory.invalid", "неоднозначный memory hit")
            ids.add(hit.entity_id)
        result = self._memory.recall(
            context, namespace, query, candidate_ids=frozenset(ids)
        )
        return result.model_copy(
            update={
                "search_provider": response.provider,
                "search_index_version": response.index_version,
                "degraded": response.degraded,
            }
        )
