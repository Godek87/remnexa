"""Ограниченная проверка источников и всех оснований в текущем scope."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_memory.domain.selection import source_allowed

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.ports import EvidenceVerifier
    from brain_memory.domain.models import (
        Freshness,
        MemoryQuery,
        MemoryRecord,
        MemoryState,
    )


class Visibility:
    """Проверяет DAG оснований; кэш живёт ровно один вызов запроса."""

    def __init__(
        self,
        state: MemoryState,
        query: MemoryQuery,
        context: BrainContext,
        verifier: EvidenceVerifier,
    ) -> None:
        """Принимает текущий снимок, фильтры и fail-closed проверку источника."""
        self._records = {record.draft.id: record for record in state.records}
        self._forgotten = set(state.forgotten)
        self._query = query
        self._context = context
        self._verifier = verifier
        self._cache: dict[str, Freshness] = {}
        self._visited = 0
        self._evidence_checks = 0
        self._replaced = {
            link
            for record in state.records
            if record.recorded_at <= query.known_at
            and record.draft.valid_from <= query.valid_at
            and (
                record.draft.valid_until is None
                or query.valid_at < record.draft.valid_until
            )
            for link in record.draft.supersedes
        }

    def check(
        self, record: MemoryRecord, path: frozenset[str] = frozenset()
    ) -> Freshness:
        """Возвращает только проверенный статус, обход ограничен общим бюджетом."""
        identifier = record.draft.id
        if identifier in self._cache:
            return self._cache[identifier]
        if identifier in path or self._visited >= self._query.support_budget:
            return "unknown"
        self._visited += 1
        result = self._check_record(record, path | {identifier})
        self._cache[identifier] = result
        return result

    def _check_record(self, record: MemoryRecord, path: frozenset[str]) -> Freshness:
        if record.draft.id in self._forgotten:
            return "denied"
        if record.recorded_at > self._query.known_at:
            return "unknown"
        for source in record.draft.sources:
            if not source_allowed(
                source.source, self._query.include_sources, self._query.exclude_sources
            ):
                return "denied"
            if self._evidence_checks >= self._query.evidence_budget:
                return "unknown"
            self._evidence_checks += 1
            status = self._verifier.verify(self._context, source)
            if status != "current":
                return status
        return self._check_support(record, path)

    def _check_support(self, record: MemoryRecord, path: frozenset[str]) -> Freshness:
        for identifier in record.draft.supporting_ids:
            prior = self._records.get(identifier)
            if prior is None:
                return "unknown"
            if identifier in self._replaced:
                return "stale"
            if prior.draft.valid_from > self._query.valid_at or (
                prior.draft.valid_until is not None
                and prior.draft.valid_until <= self._query.valid_at
            ):
                return "stale"
            status = self.check(prior, path)
            if status != "current":
                return status
        return "current"
