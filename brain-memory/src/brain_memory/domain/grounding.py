"""Deterministic grounding gate for model-extracted claims; no model is trusted.

Adapted from RememberStack (Apache-2.0) ``workers/e2.py`` grounding layers 1-2;
see ``third_party/NOTICE.md``. Brain-specific changes: every claim token is
checked (not only model-declared additions), Russian functional words are
allowlisted, quotes may be several exact spans, and rejections are typed.

Gate 1 (anchor): every quote must be an exact substring of the target passage.
Gate 2 (membership): every claim token must occur, case-insensitively at a word
boundary, in the source union (target, same-section neighbours, header facts),
or be a closed functional word. Numbers are never allowlisted; the only
exception is the claim's own ISO valid-time rendering, which is grounded by
the structured time fields rather than by the text.
"""

from __future__ import annotations

import re
from typing import Final, Literal

from pydantic import Field

from brain_memory.domain.models import MemoryModel

GROUNDING_VERSION: Final = "bm-grounding-1:all-tokens:en-ru-functional"
MAX_QUOTES: Final = 4

_TOKEN: Final = re.compile(r"\w+|['’][sS](?!\w)|[^\w\s]")
_WORD: Final = re.compile(r"\w+")

FUNCTIONAL_WORDS: Final = frozenset(
    {
        # English scaffolding a decontextualized claim may add.
        "said",
        "says",
        "saying",
        "asked",
        "asks",
        "told",
        "tells",
        "mentioned",
        "mentions",
        "wrote",
        "writes",
        "according",
        "that",
        "the",
        "a",
        "an",
        "of",
        "to",
        "in",
        "on",
        "at",
        "and",
        "or",
        "is",
        "are",
        "was",
        "were",
        "be",
        "been",
        "she",
        "he",
        "they",
        "her",
        "his",
        "their",
        "it",
        "its",
        "this",
        "these",
        "those",
        "with",
        "for",
        "as",
        "by",
        "from",
        "since",
        "until",
        "between",
        "during",
        "'s",
        # Russian scaffolding.
        "сказал",
        "сказала",
        "сказали",
        "говорит",
        "говорят",
        "написал",
        "написала",
        "написали",
        "пишет",
        "упомянул",
        "упомянула",
        "сообщил",
        "сообщила",
        "согласно",
        "по",
        "словам",
        "что",
        "это",
        "этот",
        "эта",
        "эти",
        "и",
        "или",
        "в",
        "во",
        "на",
        "с",
        "со",
        "к",
        "ко",
        "о",
        "об",
        "от",
        "для",
        "из",
        "у",
        "до",
        "после",
        "между",
        "время",
        "он",
        "она",
        "они",
        "его",
        "её",
        "ее",
        "их",
        "был",
        "была",
        "было",
        "были",
        "является",
        "являются",
        # Punctuation.
        ",",
        ".",
        ":",
        ";",
        '"',
        "'",
        "“",
        "”",
        "‘",
        "’",
        "«",
        "»",
        "-",
        "—",
        "(",
        ")",
    }
)


class GroundedClaim(MemoryModel):
    """A claim whose quotes and tokens were proven against the source text."""

    text: str = Field(min_length=1)
    spans: tuple[tuple[int, int], ...] = Field(min_length=1, max_length=MAX_QUOTES)
    grounding_version: str = GROUNDING_VERSION


class GroundingRejection(MemoryModel):
    """Why a claim was refused; recorded in the extraction ledger, not retried."""

    gate: Literal["no_quotes", "too_many_quotes", "quote_not_in_target", "ungrounded"]
    detail: tuple[str, ...] = ()


def ground_claim(
    *,
    claim: str,
    quotes: tuple[str, ...],
    target: str,
    target_offset: int,
    context: tuple[str, ...] = (),
    own_time_strings: tuple[str, ...] = (),
) -> GroundedClaim | GroundingRejection:
    """Prove a claim against its target passage or say exactly which gate failed.

    Args:
        claim: Standalone statement written by the model.
        quotes: Exact source fragments the model cites; the first is the origin.
        target: The passage the claim was extracted from.
        target_offset: Absolute offset of ``target`` inside the document.
        context: Other source-derived text in the bundle (neighbours, header).
        own_time_strings: ISO renderings of the claim's own parsed valid time.
    """
    if not quotes:
        return GroundingRejection(gate="no_quotes")
    if len(quotes) > MAX_QUOTES:
        return GroundingRejection(gate="too_many_quotes")
    spans: list[tuple[int, int]] = []
    for quote in quotes:
        position = target.find(quote) if quote.strip() else -1
        if position < 0:
            return GroundingRejection(gate="quote_not_in_target", detail=(quote[:200],))
        start = target_offset + position
        spans.append((start, start + len(quote)))
    failed = ungrounded_tokens(
        text=claim, union=(target, *context), own_time_strings=own_time_strings
    )
    if failed:
        return GroundingRejection(gate="ungrounded", detail=failed)
    return GroundedClaim(text=claim, spans=tuple(spans))


def ungrounded_tokens(
    *, text: str, union: tuple[str, ...], own_time_strings: tuple[str, ...] = ()
) -> tuple[str, ...]:
    """Tokens of ``text`` absent from the union, once each, in first-seen order."""
    remaining = text
    for own in own_time_strings:
        remaining = remaining.replace(own, " ")
    failed: list[str] = []
    for token in _tokens(remaining):
        if _in_union(token, union):
            continue
        if any(char.isnumeric() for char in token) or token not in FUNCTIONAL_WORDS:
            failed.append(token)
    return tuple(dict.fromkeys(failed))


def _tokens(text: str) -> tuple[str, ...]:
    return tuple(
        "'s" if token.casefold() == "’s" else token.casefold()
        for token in _TOKEN.findall(text)
    )


def _in_union(token: str, union: tuple[str, ...]) -> bool:
    if _WORD.fullmatch(token):
        pattern = re.compile(rf"(?<!\w){re.escape(token)}(?!\w)", re.IGNORECASE)
        return any(pattern.search(text) for text in union)
    return any(token in text.casefold() for text in union)
