"""Claim retrieval contract: channel nominations, RRF fusion, cited envelope.

Nominations are untrusted hints; only claims confirmed against the current
original in the reader's snapshot are returned, each with a structural
citation (document, exact version, character spans).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

from pydantic import Field

from brain_memory.domain.claims import IsoDate, Span
from brain_memory.domain.models import MemoryModel
from brain_memory.domain.retrieval import tokens

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

RRF_K = 60
MAX_TERMS = 32
type ClaimKey = tuple[str, int]
type ClaimOutcome = Literal[
    "found", "known_empty", "unknown_entity", "boundary", "below_threshold"
]


class ClaimQuery(MemoryModel):
    """Free text, optionally limited to named documents, with output budgets."""

    text: str = Field(min_length=1, max_length=2000)
    documents: tuple[str, ...] = Field(default=(), max_length=100)
    limit: int = Field(default=10, ge=1, le=50)
    max_chars: int = Field(default=8000, ge=200, le=100_000)
    min_score: float | None = Field(default=None, ge=0, le=1)


class Citation(MemoryModel):
    """Where the claim's evidence sits in one exact original version."""

    document_id: str
    document_version: str = Field(pattern=r"^[0-9a-f]{64}$")
    spans: tuple[Span, ...] = Field(min_length=1)


class ConfirmedClaim(MemoryModel):
    """A claim the reader verified as current and visible."""

    document_id: str
    ordinal: int = Field(ge=0)
    text: str
    citation: Citation
    attributed: bool
    valid_from: IsoDate | None = None
    valid_until: IsoDate | None = None


class ClaimHit(ConfirmedClaim):
    """Confirmed claim with its fused score and the rank it got per channel."""

    score: float
    signals: dict[str, int]


class ClaimAnswer(MemoryModel):
    """Ranked hits plus an honest account of what was not returned.

    ``outcome`` for an empty result: ``unknown_entity`` when none of the named
    documents exist, ``boundary`` when nothing extracted is in scope yet or
    nominations went stale, ``known_empty`` when claims exist but none match,
    ``below_threshold`` when confirmed candidates existed but all scored under
    ``ClaimQuery.min_score`` (counted in ``dropped_by_threshold``).
    """

    outcome: ClaimOutcome
    hits: tuple[ClaimHit, ...] = ()
    channels: tuple[str, ...]
    nominated: int = Field(ge=0)
    dropped_by_hydration: int = Field(ge=0)
    dropped_by_threshold: int = Field(default=0, ge=0)
    truncated: bool = False


def tsquery_terms(text: str) -> str:
    """OR-of-lexemes ``to_tsquery`` input; tokens are letters/digits only."""
    terms = tuple(dict.fromkeys(tokens(text)))[:MAX_TERMS]
    return " | ".join(f"'{term}'" for term in terms)


def fuse(
    channels: Mapping[str, Sequence[ClaimKey]],
) -> tuple[tuple[ClaimKey, float, dict[str, int]], ...]:
    """Reciprocal rank fusion, k=60; ties break by (document, ordinal)."""
    scores: dict[ClaimKey, float] = {}
    signals: dict[ClaimKey, dict[str, int]] = {}
    for name in sorted(channels):
        for rank, key in enumerate(dict.fromkeys(channels[name]), 1):
            scores[key] = scores.get(key, 0.0) + 1 / (RRF_K + rank)
            signals.setdefault(key, {})[name] = rank
    order = sorted(scores, key=lambda key: (-scores[key], key))
    return tuple((key, scores[key], signals[key]) for key in order)


def assemble(
    query: ClaimQuery,
    fused: Sequence[tuple[ClaimKey, float, dict[str, int]]],
    confirmed: Mapping[ClaimKey, ConfirmedClaim],
    *,
    channels: tuple[str, ...],
    claims_in_scope: int,
    documents_known: int,
) -> ClaimAnswer:
    """Apply the relevance floor, then count and character budgets.

    The floor compares the fused RRF score; only confirmed (visible, current)
    candidates are counted as cut by it.
    """
    hits: list[ClaimHit] = []
    used, truncated, below = 0, False, 0
    for key, score, signal in fused:
        claim = confirmed.get(key)
        if claim is None:
            continue
        if query.min_score is not None and score < query.min_score:
            below += 1
            continue
        if truncated:
            continue
        if len(hits) == query.limit or (
            hits and used + len(claim.text) > query.max_chars
        ):
            truncated = True
            continue
        used += len(claim.text)
        hits.append(ClaimHit(**claim.model_dump(), score=score, signals=signal))
    dropped = len(fused) - len(confirmed)
    outcome: ClaimOutcome = "found"
    if not hits:
        if query.documents and documents_known == 0:
            outcome = "unknown_entity"
        elif below:
            outcome = "below_threshold"
        elif claims_in_scope == 0 or dropped:
            outcome = "boundary"
        else:
            outcome = "known_empty"
    return ClaimAnswer(
        outcome=outcome,
        hits=tuple(hits),
        channels=channels,
        nominated=len(fused),
        dropped_by_hydration=dropped,
        dropped_by_threshold=below,
        truncated=truncated,
    )
