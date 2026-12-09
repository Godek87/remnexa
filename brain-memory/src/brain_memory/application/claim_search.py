"""Nominate claims from every channel, then confirm them in one read snapshot."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from brain_memory.domain.claim_search import assemble, fuse

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from contextlib import AbstractContextManager

    from brain_memory.domain.claim_search import (
        ClaimAnswer,
        ClaimKey,
        ClaimQuery,
        ConfirmedClaim,
    )

NOMINATIONS = 100
LEXICAL = "lexical"


class ClaimNominator(Protocol):
    """An outside index (e.g. vectors); its answers are hints, never evidence."""

    def nominate(self, query: ClaimQuery, limit: int) -> Sequence[ClaimKey]:
        """Ranked claim keys, best first."""


class ClaimView(Protocol):
    """Reads of the namespace taken from one consistent snapshot."""

    def lexical(self, query: ClaimQuery, limit: int) -> Sequence[ClaimKey]:
        """Full-text ranked keys, best first."""

    def confirm(self, keys: Sequence[ClaimKey]) -> Mapping[ClaimKey, ConfirmedClaim]:
        """Keys that are still visible and cite the current original."""

    def visible(self, documents: set[str]) -> set[str]:
        """The subset of documents the caller may see."""

    def scope_counts(self, documents: tuple[str, ...]) -> tuple[int, int]:
        """(claims in scope, named documents that exist)."""


class ClaimReader(Protocol):
    """Opens a read-only snapshot over the trusted namespace."""

    def snapshot(self) -> AbstractContextManager[ClaimView]:
        """One repeatable-read, read-only view."""


def search_claims(
    query: ClaimQuery,
    reader: ClaimReader,
    nominators: Mapping[str, ClaimNominator] | None = None,
) -> ClaimAnswer:
    """Fuse lexical and outside nominations, return only confirmed citations."""
    outside = {
        name: tuple(nominator.nominate(query, NOMINATIONS))
        for name, nominator in (nominators or {}).items()
    }
    wanted = set(query.documents)
    with reader.snapshot() as view:
        hinted = {key[0] for keys in outside.values() for key in keys}
        seen = view.visible(hinted & wanted if wanted else hinted)
        outside = {  # hints about unseen documents vanish before counting
            name: tuple(key for key in keys if key[0] in seen)
            for name, keys in outside.items()
        }
        channels = {LEXICAL: tuple(view.lexical(query, NOMINATIONS)), **outside}
        fused = fuse(channels)
        confirmed = view.confirm([key for key, _, _ in fused])
        in_scope, known = view.scope_counts(query.documents)
    return assemble(
        query,
        fused,
        confirmed,
        channels=tuple(sorted(channels)),
        claims_in_scope=in_scope,
        documents_known=known,
    )
