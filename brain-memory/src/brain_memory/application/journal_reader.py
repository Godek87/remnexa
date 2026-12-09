"""Ограниченная сборка контекста с временными срезами и явными связями."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import FaultError

from brain_memory.domain.learning import JournalReadout, Resolution, normalized
from brain_memory.domain.retrieval import fuse_ranks, lexical_scores

if TYPE_CHECKING:
    from brain_memory.application.learning_ports import ProjectionStore, SemanticMemory
    from brain_memory.domain.learning import Fact, JournalQuery


class JournalReader:
    """LLM-last reader: lexical/graph доступны при отключённом semantic adapter."""

    def __init__(
        self, store: ProjectionStore, model: SemanticMemory | None = None
    ) -> None:
        """Принимает scoped repository; авторизация выполняется сервисом до вызова."""
        self._store = store
        self._model = model

    def search(self, query: JournalQuery) -> JournalReadout:
        """Возвращает цитаты; semantic expansion не создаёт подтверждённых фактов."""
        direct = self._store.candidates(query, (query.text,))
        usage = None
        expanded: tuple[Fact, ...] = ()
        degraded = query.semantic and self._model is None
        if query.semantic and self._model is not None:
            try:
                terms, usage = self._model.expand(query.text)
                expanded = self._store.candidates(query, terms.terms)
            except FaultError:
                degraded = True
        facts = {fact.identifier: fact for fact in (*direct, *expanded)}
        ranks = fuse_ranks(
            (tuple(f.identifier for f in direct), tuple(f.identifier for f in expanded))
        )
        frontier = tuple(facts.values())[:20]
        for _ in range(query.graph_hops):
            related = self._store.candidates(
                query,
                tuple(
                    text
                    for fact in frontier
                    for text in (fact.claim.subject, fact.claim.value)
                ),
            )
            entities = {
                normalized(text)
                for fact in frontier
                for text in (fact.claim.subject, fact.claim.value)
            }
            related = tuple(
                f
                for f in related
                if normalized(f.claim.subject) in entities
                or normalized(f.claim.value) in entities
            )
            frontier = tuple(f for f in related if f.identifier not in facts)[:20]
            facts.update((fact.identifier, fact) for fact in related)
        resolutions = self._store.page("resolution", limit=500)
        excluded = {
            identifier
            for item in resolutions
            if isinstance(item, Resolution)
            and item.recorded_at <= query.known_at
            and item.effective_at <= query.valid_at
            for identifier in item.rejected
        }
        permitted = {k: v for k, v in facts.items() if k not in excluded}
        rerank = lexical_scores(
            query.text, {k: v.claim.quote for k, v in permitted.items()}
        )
        order = [key for key, _ in ranks if key in permitted]
        order.extend(
            key
            for key in sorted(permitted, key=lambda key: (-rerank.get(key, 0), key))
            if key not in order
        )
        selected: list[Fact] = []
        used = 0
        for identifier in order:
            fact = permitted[identifier]
            size = len(fact.model_dump_json())
            if len(selected) < query.max_items and used + size <= query.max_chars:
                selected.append(fact)
                used += size
        conflicts = _conflicts(tuple(permitted.values()))
        return JournalReadout(
            facts=tuple(selected),
            conflicts=conflicts,
            channels=("keyword", "entity-links", "model-query-expansion")
            if usage
            else ("keyword", "entity-links"),
            usage=usage,
            degraded=degraded,
            insufficient_evidence=not selected,
            truncated=len(selected) < len(permitted)
            or len(direct) == 500
            or len(expanded) == 500
            or len(resolutions) == 500,
        )


def _conflicts(facts: tuple[Fact, ...]) -> tuple[str, ...]:
    groups: dict[str, set[str]] = {}
    for fact in facts:
        key = normalized(fact.claim.subject) + ":" + normalized(fact.claim.predicate)
        groups.setdefault(key, set()).add(normalized(fact.claim.value))
    return tuple(sorted(key for key, values in groups.items() if len(values) > 1))
