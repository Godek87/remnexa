"""Ранжированный канал существующего Data SearchService для связного чтения."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_data.application.search_result import SearchQuery
from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.retrieval import CandidateBatch

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.service import MemoryService
    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.infrastructure.search import BrainSearch


class DataMemoryCandidates:
    """Не строит второй индекс; недоверенные hits проходят точный identity guard."""

    def __init__(self, search: BrainSearch, memory: MemoryService) -> None:
        """Принимает канонический поиск и текущую проверку прав памяти."""
        self._search = search
        self._memory = memory

    def candidates(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        text: str,
    ) -> CandidateBatch:
        """Возвращает ранги максимум 100 memory hits из разрешённого namespace."""
        self._memory.authorize(context, namespace, "read")
        response = self._search.search(
            SearchQuery(
                text=text,
                k=100,
                subject=context.actor,
                as_of_epoch=context.enterprise_epoch,
            ),
            context,
        )
        ids: list[str] = []
        for hit in response.results[:100]:
            if hit.access_scope != namespace.scope.tenant_id:
                raise_fault("memory.denied", "search returned foreign tenant")
            ref = hit.source_record_ref
            if ref.system != "brain-memory" or ref.table != "brain_memory_state_v1":
                continue
            if ref.primary_key.get("namespace_key") != namespace.key:
                continue
            if ref.primary_key.get("record_id") != hit.entity_id:
                raise_fault("memory.invalid", "ambiguous memory candidate")
            ids.append(hit.entity_id)
        return CandidateBatch(
            ids=tuple(dict.fromkeys(ids)),
            provider=response.provider,
            index_version=response.index_version,
            degraded=response.degraded,
        )
