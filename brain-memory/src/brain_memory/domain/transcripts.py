"""Versioned speech projections, explicit jobs and source-linked lexical results."""

from __future__ import annotations

from typing import Literal

from pydantic import AwareDatetime, Field

from brain_memory.domain.content import ContentId, digest
from brain_memory.domain.models import EvidenceRef, MemoryModel
from brain_memory.domain.speech import SpeechInput, SpeechResult, SpeechSegment


class SpeechRequest(MemoryModel):
    """Stable request body; identity and source metadata are supplied by the server."""

    asset_id: ContentId
    language: Literal["en", "ru"]


class SpeechJob(MemoryModel):
    """Durable processing state, separate from original asset completeness."""

    identifier: ContentId
    request: SpeechInput
    status: Literal["queued", "processing", "completed", "failed", "unavailable"]
    attempts: int = Field(ge=0, le=3)
    revision: int | None = Field(default=None, ge=1)
    error: (
        Literal["unavailable", "invalid_audio", "limit", "timeout", "failed"] | None
    ) = None


class SpeechLease(MemoryModel):
    """Worker fencing token; never accepted from an untrusted caller."""

    job: SpeechJob
    token: str


class Transcript(MemoryModel):
    """Immutable inferred speech or explicit source correction with knowledge time."""

    asset_id: ContentId
    revision: int = Field(ge=1, le=2147483647)
    result: SpeechResult
    recorded_at: AwareDatetime
    actor: str
    origin: Literal["asr", "source_correction"]
    request_id: ContentId

    @property
    def evidence(self) -> EvidenceRef:
        """Pin the exact derived revision, distinct from the original audio digest."""
        return EvidenceRef(
            source="remnexa-transcript",
            ref=self.asset_id,
            revision=str(self.revision),
            sha256=digest(self.model_dump_json().encode()),
        )


class TranscriptEdit(MemoryModel):
    """Explicit correction requires the expected current revision and stable ID."""

    expected_revision: int = Field(ge=1, le=2147483647)
    request_id: ContentId
    segments: tuple[SpeechSegment, ...] = Field(max_length=2000)


class TranscriptHit(MemoryModel):
    """Lexical hit with an exact transcript and original audio interval."""

    transcript: EvidenceRef
    audio: EvidenceRef
    segment_index: int = Field(ge=0)
    segment: SpeechSegment
    match: Literal["lexical_substring"] = "lexical_substring"
