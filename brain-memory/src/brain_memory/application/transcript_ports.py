"""Persistence seam for speech jobs; no provider or SQL types in the port."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.models import EvidenceRef, Freshness
    from brain_memory.domain.speech import SpeechResult
    from brain_memory.domain.transcripts import (
        SpeechJob,
        SpeechLease,
        SpeechRequest,
        Transcript,
        TranscriptEdit,
        TranscriptHit,
    )


class TranscriptStore(Protocol):
    """Namespace-bound storage with current source ACL and fenced completion."""

    def request(self, identifier: str, payload: SpeechRequest) -> SpeechJob:
        """Persist or recover the exact processing request."""
        ...

    def job(self, identifier: str) -> SpeechJob:
        """Read current state under source visibility."""
        ...

    def retry(self, identifier: str) -> SpeechJob:
        """Explicitly requeue failed work within the attempt budget."""
        ...

    def claim(self) -> SpeechLease | None:
        """Claim one queued or expired-lease job with a new fencing token."""
        ...

    def finish(
        self, context: BrainContext, lease: SpeechLease, result: SpeechResult
    ) -> Transcript:
        """Commit one source-valid revision and publication intent atomically."""
        ...

    def fail(self, lease: SpeechLease, code: str) -> None:
        """Persist sanitized failure only if the lease remains current."""
        ...

    def read(self, asset_id: str, revision: int) -> Transcript:
        """Resolve exact historical text through current original permissions."""
        ...

    def correct(
        self, context: BrainContext, asset_id: str, edit: TranscriptEdit
    ) -> Transcript:
        """Append an idempotent reviewer revision without changing original bytes."""
        ...

    def search(self, query: str, after: str) -> tuple[TranscriptHit, ...]:
        """Return bounded lexical matches over current authorized transcripts."""
        ...

    def verify(self, source: EvidenceRef) -> Freshness:
        """Resolve original access and current transcript revision."""
        ...
