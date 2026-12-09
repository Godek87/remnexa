"""Чистые правила версий, источников и активности, по мотивам Hy-Memory."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from datetime import datetime

    from brain_memory.domain.models import (
        MemoryDraft,
        MemoryQuery,
        MemoryRecord,
        MemoryState,
    )


def source_allowed(
    source: str, includes: tuple[str, ...], excludes: tuple[str, ...]
) -> bool:
    """Применяет include AND NOT exclude; mixed не обходит фильтрацию.

    Адаптация hy_memory/utils/source_filter.py: исключение сильнее включения.
    """
    source = source.strip().lower() or "default"
    include = {value.strip().lower() for value in includes if value.strip()}
    exclude = {value.strip().lower() for value in excludes if value.strip()}
    if (include or exclude) and "mixed" not in include:
        exclude.add("mixed")
    return source not in exclude and (not include or source in include)


def activity_strength(
    *, accesses: int, last_used: datetime, now: datetime, tau_days: float = 180
) -> float:
    """Вычисляет Hy idle-strength, не вероятность истины и не право доступа."""
    if accesses < 0 or not math.isfinite(tau_days) or tau_days <= 0:
        raise ValueError("invalid activity inputs")
    if last_used.tzinfo is None or now.tzinfo is None:
        raise ValueError("aware timestamps required")
    idle_days = max(0.0, (now - last_used).total_seconds() / 86400)
    frequency = 1 + math.log(accesses) if accesses else 1.0
    return frequency * math.exp(-idle_days / tau_days)


def validate_append(state: MemoryState, draft: MemoryDraft) -> None:
    """Запрещает изменение чужого subject, неподтверждённые ссылки и stale head."""
    by_id = {record.draft.id: record for record in state.records}
    if len(by_id) >= 1000:
        raise_fault("memory.limit", "достигнут бюджет namespace")
    linked = set(draft.supporting_ids + draft.supersedes)
    if not linked <= by_id.keys() or linked.intersection(state.forgotten):
        raise_fault("memory.invalid", "основание недоступно")
    superseded = {link for record in state.records for link in record.draft.supersedes}
    if superseded.intersection(draft.supersedes):
        raise_fault("memory.conflict", "версия уже исправлена")
    for identifier in draft.supersedes:
        prior = by_id[identifier].draft
        if prior.evidence_kind != draft.evidence_kind:
            raise_fault("memory.invalid", "исправление не меняет класс доказательства")
        if (prior.topic, prior.kind) != (draft.topic, draft.kind):
            raise_fault("memory.invalid", "исправление другого предмета запрещено")


def temporal_candidates(
    state: MemoryState, query: MemoryQuery
) -> tuple[MemoryRecord, ...]:
    """Выбирает срез до freshness; устаревший successor не воскрешает предка."""
    visible = tuple(
        record
        for record in state.records
        if record.recorded_at <= query.known_at
        and record.draft.valid_from <= query.valid_at
        and (
            record.draft.valid_until is None
            or query.valid_at < record.draft.valid_until
        )
    )
    replaced = {link for record in visible for link in record.draft.supersedes}
    return tuple(
        record
        for record in visible
        if record.draft.id not in replaced
        and record.draft.id not in state.forgotten
        and record.draft.kind in query.kinds
        and (query.topic is None or record.draft.topic == query.topic)
    )


def expand_candidate_ids(
    state: MemoryState, candidates: frozenset[str], query: MemoryQuery
) -> frozenset[str]:
    """Разворачивает разрешённые кандидаты в successor-цепь без vendor retrieval.

    Индекс может содержать старую версию; канонический потомок проверяется
    заново при выдаче. Чужой namespace физически отсутствует в state.
    """
    selected = set(candidates)
    while True:
        added = {
            record.draft.id
            for record in state.records
            if record.recorded_at <= query.known_at
            and set(record.draft.supersedes).intersection(selected)
        } - selected
        if not added:
            return frozenset(selected)
        selected.update(added)
        if len(selected) > query.support_budget:
            raise_fault("memory.limit", "цепь версий превышает бюджет проверки")
