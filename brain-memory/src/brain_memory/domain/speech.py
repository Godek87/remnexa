"""Source-bound speech results; model text and speaker identity stay distinct."""

from __future__ import annotations

from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from brain_memory.domain.content import Digest
from brain_memory.domain.models import EvidenceRef, MemoryModel

type AudioType = Literal["audio/wav", "audio/mpeg", "audio/webm"]
type SpeechLanguage = Literal["en", "ru"]
type Milliseconds = Annotated[int, Field(ge=0, le=600000, strict=True)]
AUDIO_BYTES = 33554432
AUDIO_MS = 600000


class SpeechInput(MemoryModel):
    """Authorized original metadata; local paths are never supplied by source text."""

    source: EvidenceRef
    media_type: AudioType
    size: int = Field(ge=1, le=AUDIO_BYTES, strict=True)
    language: SpeechLanguage

    @model_validator(mode="after")
    def original_only(self) -> Self:
        """Require an immutable content asset, not a URL or inferred transcript."""
        if self.source.source != "remnexa-asset" or self.source.revision != "1":
            raise ValueError("speech requires a versioned original asset")
        return self


class SpeechSegment(MemoryModel):
    """Model-estimated audio interval; no authenticated speaker inference."""

    start_ms: Milliseconds
    end_ms: Milliseconds
    text: str = Field(min_length=1, max_length=4096)
    speaker_label: None = None
    identity_basis: Literal["unknown"] = "unknown"
    confidence: None = None

    @model_validator(mode="after")
    def valid_interval(self) -> Self:
        """Reject empty, inverted or NUL-bearing output before persistence."""
        if self.end_ms <= self.start_ms or not self.text.strip() or "\x00" in self.text:
            raise ValueError("invalid speech segment")
        return self


class SpeechProcessor(MemoryModel):
    """Operator-pinned runtime identity, distinct from ASR self-reported metadata."""

    adapter: Literal["whisper-cpp-cpu-v1"] = "whisper-cpp-cpu-v1"
    runtime_version: str = Field(min_length=1, max_length=128)
    executable_sha256: Digest
    model_name: str = Field(min_length=1, max_length=128)
    model_revision: str = Field(min_length=1, max_length=128)
    model_sha256: Digest
    ffmpeg_sha256: Digest
    ffprobe_sha256: Digest
    normalization: Literal["ffmpeg-pcm-s16le-16khz-mono-v1"] = (
        "ffmpeg-pcm-s16le-16khz-mono-v1"
    )


class AudioMetadata(MemoryModel):
    """Probe metadata and duration measured from decoded PCM frames."""

    duration_ms: int = Field(ge=1, le=AUDIO_MS, strict=True)
    source_codec: str = Field(pattern=r"^[a-zA-Z0-9_]{1,64}$")
    source_sample_rate: int = Field(ge=8000, le=384000)
    source_channels: int = Field(ge=1, le=8)
    inference_sample_rate: Literal[16000] = 16000
    inference_channels: Literal[1] = 1


class SpeechResult(MemoryModel):
    """Validated model output with replayable original evidence and time units."""

    source: EvidenceRef
    language: SpeechLanguage
    metadata: AudioMetadata
    processor: SpeechProcessor
    segments: tuple[SpeechSegment, ...] = Field(max_length=2000)
    elapsed_ms: int = Field(ge=0, le=3600000)
    interpretation: Literal["model_transcript_not_verified_fact"] = (
        "model_transcript_not_verified_fact"
    )
    timestamp_basis: Literal["model_estimate_in_original_audio_ms"] = (
        "model_estimate_in_original_audio_ms"
    )

    @model_validator(mode="after")
    def valid_sequence(self) -> Self:
        """Bound the entire output and reject overlapping/out-of-source intervals."""
        end = 0
        for segment in self.segments:
            if segment.start_ms < end or segment.end_ms > self.metadata.duration_ms:
                raise ValueError("transcript intervals exceed or overlap the original")
            end = segment.end_ms
        if sum(len(s.text.encode()) for s in self.segments) > 262144:
            raise ValueError("transcript text exceeds bounded result budget")
        if self.source.source != "remnexa-asset" or self.source.revision != "1":
            raise ValueError("transcript requires the original asset")
        return self


class SpeechError(Exception):
    """Sanitized typed failure; callers must not substitute a fake transcript."""

    def __init__(
        self,
        code: Literal["unavailable", "invalid_audio", "limit", "timeout", "failed"],
    ) -> None:
        """Expose only a closed failure code, never stderr or source content."""
        self.code = code
        super().__init__("speech." + code)
