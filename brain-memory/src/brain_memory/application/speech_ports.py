"""Optional transcription boundary; core memory does not import an ASR runtime."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.domain.speech import SpeechInput, SpeechProcessor, SpeechResult


class TranscriptionProvider(Protocol):
    """Explicit local-file inference after source authorization and hash validation."""

    def identity(self) -> SpeechProcessor:
        """Verify local configuration and return the pinned processor identity."""
        ...

    def transcribe(self, original: Path, request: SpeechInput) -> SpeechResult:
        """Transcribe bounded audio or raise a sanitized SpeechError."""
        ...
