"""Связанное извлечение опыта за существующими Memory/Fabric/Data seams."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from brain_fabric.domain.fault import FaultError, raise_fault

from brain_memory.application.visibility import Visibility
from brain_memory.domain.retrieval import (
    EvidenceEdge,
    MemoryReadout,
    fuse_ranks,
    lexical_scores,
)
from brain_memory.domain.selection import expand_candidate_ids, temporal_candidates

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.ports import Clock, EvidenceVerifier, MemoryStore
    from brain_memory.application.service import MemoryService
    from brain_memory.domain.models import MemoryNamespace, MemoryRecord, MemoryState
    from brain_memory.domain.retrieval import CandidateBatch, MemoryQuestion


class MemoryCandidateSearch(Protocol):
    """Дополнительный поиск через Data adapter, без собственного индекса."""

    def candidates(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        text: str,
    ) -> CandidateBatch:
        """Возвращает ограниченный список IDs и провенанс поиска."""
        ...


class UnderstandingMemory:
    """Находит и связывает проверенный опыт; не имитирует семантический анализ LLM."""

    def __init__(
        self,
        store: MemoryStore,
        memory: MemoryService,
        evidence: EvidenceVerifier,
        clock: Clock,
        search: MemoryCandidateSearch | None = None,
    ) -> None:
        """Принимает существующие зависимости явно, не создаёт вторую память."""
        self._store = store
        self._memory = memory
        self._evidence = evidence
        self._clock = clock
        self._search = search

    def remember(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        question: MemoryQuestion,
    ) -> MemoryReadout:
        """Возвращает опыт с основаниями, конфликтами и ограниченным графом."""
        self._memory.authorize(context, namespace, "read")
        query = question.query
        if query.known_at > self._clock.now():
            raise_fault("memory.invalid", "knowledge time is in the future")
        state = self._store.load(namespace)
        visibility = Visibility(state, query, context, self._evidence)
        permitted: dict[str, MemoryRecord] = {}
        unverified = withheld = 0
        support_query = query.model_copy(
            update={
                "kinds": tuple({r.draft.kind for r in state.records}),
                "topic": None,
            }
        )
        for record in temporal_candidates(state, support_query):
            status = visibility.check(record)
            if status == "current":
                permitted[record.draft.id] = record
            else:
                withheld += 1
                unverified += int(status == "unknown")
        scores = lexical_scores(
            question.text,
            {
                identifier: " ".join(
                    (
                        record.draft.topic,
                        record.draft.content,
                        record.draft.details,
                        *record.draft.applicability,
                    )
                )
                for identifier, record in permitted.items()
                if record.draft.kind in query.kinds
                and (query.topic is None or record.draft.topic == query.topic)
            },
        )
        keyword = tuple(sorted(scores, key=lambda key: (-scores[key], key)))
        batch = self._candidates(context, namespace, question.text)
        external = self._expand_external(batch, state, question, permitted)
        ranked = fuse_ranks((keyword, external))
        result = _assemble(state, question, permitted, tuple(key for key, _ in ranked))
        self._memory.authorize(context, namespace, "read")
        return result.model_copy(
            update={
                "unverified": unverified,
                "withheld": withheld,
                "channels": ("keyword", batch.provider) if batch else ("keyword",),
                "index_version": batch.index_version if batch else None,
                "degraded": bool(self._search and (batch is None or batch.degraded)),
            }
        )

    def _candidates(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        text: str,
    ) -> CandidateBatch | None:
        if self._search is None:
            return None
        try:
            return self._search.candidates(context, namespace, text)
        except FaultError as exc:
            if exc.fault.type not in {
                "search.provider_unavailable",
                "transport.unavailable",
            }:
                raise
            return None

    @staticmethod
    def _expand_external(
        batch: CandidateBatch | None,
        state: MemoryState,
        question: MemoryQuestion,
        permitted: dict[str, MemoryRecord],
    ) -> tuple[str, ...]:
        if batch is None:
            return ()
        result: list[str] = []
        for identifier in batch.ids:
            expanded = expand_candidate_ids(
                state, frozenset({identifier}), question.query
            )
            result.extend(
                key
                for key in sorted(expanded)
                if key in permitted and key not in result
            )
        return tuple(result)


def _assemble(
    state: MemoryState,
    question: MemoryQuestion,
    permitted: dict[str, MemoryRecord],
    ranked: tuple[str, ...],
) -> MemoryReadout:
    """Укладывает записи и явные supporting-связи в один общий char/node budget."""
    selected: dict[str, MemoryRecord] = {}
    used = 0
    truncated = False
    for identifier in ranked:
        record = permitted[identifier]
        size = len(record.model_dump_json())
        if (
            len(selected) >= min(question.query.max_items, question.max_nodes)
            or used + size > question.query.max_chars
        ):
            truncated = True
            continue
        selected[identifier] = record
        used += size
    direct = tuple(selected.values())
    frontier = list(selected)
    for _ in range(question.graph_hops):
        added: list[str] = []
        for identifier in frontier:
            for support in permitted[identifier].draft.supporting_ids:
                if support in permitted and support not in selected:
                    record = permitted[support]
                    size = len(record.model_dump_json())
                    if (
                        len(selected) >= question.max_nodes
                        or used + size > question.query.max_chars
                    ):
                        truncated = True
                        continue
                    selected[support] = record
                    used += size
                    added.append(support)
        frontier = added
    edges = tuple(
        EvidenceEdge(source_id=key, target_id=support)
        for key, record in selected.items()
        for support in record.draft.supporting_ids
        if support in selected
    )
    grouped: dict[tuple[str, str], int] = {}
    for record in permitted.values():
        key = record.draft.kind, record.draft.topic
        grouped[key] = grouped.get(key, 0) + 1
    sources = {
        source.model_dump_json(): source
        for record in selected.values()
        for source in record.draft.sources
    }
    return MemoryReadout(
        generation=state.generation,
        entries=direct,
        supporting_entries=tuple(
            record for record in selected.values() if record not in direct
        ),
        edges=edges,
        opened_sources=tuple(sources.values()),
        conflict_topics=tuple(
            sorted(
                {
                    topic
                    for (kind, topic), count in grouped.items()
                    if count > 1 and kind in {"fact", "profile"}
                }
            )
        ),
        truncated=truncated,
        insufficient_evidence=not direct,
    )
