"""Детерминированные BM25/RRF по мотивам Hy; оценки не являются уверенностью."""

from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter
from typing import TYPE_CHECKING

from pydantic import Field

from brain_memory.domain.models import (
    EvidenceRef,
    MemoryModel,
    MemoryQuery,
    MemoryRecord,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


def tokens(text: str) -> tuple[str, ...]:
    """Нормализует Unicode; поддерживает кириллицу без внешней модели."""
    return tuple(re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", text).casefold()))


def lexical_scores(query: str, documents: Mapping[str, str]) -> dict[str, float]:
    """Считает BM25 по текущему разрешённому корпусу, k1=1.5, b=0.75."""
    corpus = {key: Counter(tokens(value)) for key, value in documents.items()}
    terms = set(tokens(query))
    if not corpus or not terms:
        return {}
    average = sum(sum(value.values()) for value in corpus.values()) / len(corpus) or 1
    frequencies = {term: sum(term in doc for doc in corpus.values()) for term in terms}
    scores: dict[str, float] = {}
    for key, doc in corpus.items():
        length = sum(doc.values())
        score = 0.0
        for term in sorted(terms):
            count = doc[term]
            if count:
                idf = math.log(
                    1
                    + (len(corpus) - frequencies[term] + 0.5)
                    / (frequencies[term] + 0.5)
                )
                score += (
                    idf * count * 2.5 / (count + 1.5 * (0.25 + 0.75 * length / average))
                )
        if score > 0:
            scores[key] = score
    return scores


def fuse_ranks(channels: Sequence[Sequence[str]]) -> tuple[tuple[str, float], ...]:
    """Объединяет ранги с k=60; дубликат канала не усиливает одну запись."""
    scores: dict[str, float] = {}
    for channel in channels:
        for rank, identifier in enumerate(dict.fromkeys(channel), 1):
            scores[identifier] = scores.get(identifier, 0.0) + 1 / (60 + rank)
    return tuple(sorted(scores.items(), key=lambda item: (-item[1], item[0])))


class MemoryQuestion(MemoryModel):
    """Поиск по задаче и явному временному срезу; не команда на действие."""

    text: str = Field(min_length=1, max_length=2000)
    query: MemoryQuery
    graph_hops: int = Field(default=2, ge=0, le=4)
    max_nodes: int = Field(default=30, ge=1, le=100)


class EvidenceEdge(MemoryModel):
    """Явная связь из записи, не предполагаемая причинность."""

    source_id: str
    target_id: str
    relation: str = "supported_by"


class MemoryReadout(MemoryModel):
    """Контекст с происхождением и честным состоянием неполноты."""

    reader_version: str = "hy-bm25-rrf-evidence-v1"
    generation: int
    entries: tuple[MemoryRecord, ...] = ()
    supporting_entries: tuple[MemoryRecord, ...] = ()
    edges: tuple[EvidenceEdge, ...] = ()
    opened_sources: tuple[EvidenceRef, ...] = ()
    conflict_topics: tuple[str, ...] = ()
    channels: tuple[str, ...] = ("keyword",)
    index_version: str | None = None
    degraded: bool = False
    truncated: bool = False
    unverified: int = 0
    withheld: int = 0
    insufficient_evidence: bool = False


class CandidateBatch(MemoryModel):
    """Разрешённые кандидаты Brain Data; окончательная видимость проверяется снова."""

    ids: tuple[str, ...] = Field(max_length=100)
    provider: str
    index_version: str
    degraded: bool = False
