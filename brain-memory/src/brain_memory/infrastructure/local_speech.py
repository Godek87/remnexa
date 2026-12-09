"""Optional CPU whisper.cpp adapter; originals and identities are not inferred."""

from __future__ import annotations

import time
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore
from typing import TYPE_CHECKING

from pydantic import BaseModel, Field, ValidationError

from brain_memory.domain.speech import (
    SpeechError,
    SpeechInput,
    SpeechProcessor,
    SpeechResult,
    SpeechSegment,
)
from brain_memory.infrastructure.speech_media import normalize
from brain_memory.infrastructure.speech_process import read_bounded, run_local

if TYPE_CHECKING:
    from brain_memory.domain.speech import AudioMetadata
    from brain_memory.infrastructure.speech_process import LocalSpeechConfig


class _Offsets(BaseModel):
    start: int = Field(alias="from", ge=0, strict=True)
    end: int = Field(alias="to", ge=1, strict=True)


class _Segment(BaseModel):
    offsets: _Offsets
    text: str = Field(max_length=4096)


class _Language(BaseModel):
    language: str = Field(pattern=r"^[a-z]{2,3}$")


class _Output(BaseModel):
    result: _Language
    transcription: tuple[_Segment, ...] = Field(max_length=2000)


def parse_output(
    body: bytes,
    request: SpeechInput,
    metadata: AudioMetadata,
    processor: SpeechProcessor,
    elapsed_ms: int,
) -> SpeechResult:
    """Validate model JSON before constructing an immutable derived result."""
    try:
        parsed = _Output.model_validate_json(body)
        if parsed.result.language != request.language:
            raise SpeechError("failed")
        return SpeechResult(
            source=request.source,
            language=request.language,
            metadata=metadata,
            processor=processor,
            elapsed_ms=elapsed_ms,
            segments=tuple(
                SpeechSegment(
                    start_ms=s.offsets.start, end_ms=s.offsets.end, text=s.text.strip()
                )
                for s in parsed.transcription
                if s.text.strip()
            ),
        )
    except ValidationError:
        raise SpeechError("failed") from None


class WhisperCpp:
    """One concurrent inference per instance; operator controls local installations."""

    def __init__(self, config: LocalSpeechConfig) -> None:
        """Retain typed config without downloading models or starting processes."""
        self.config = config
        self._slot = BoundedSemaphore(1)

    def identity(self) -> SpeechProcessor:
        """Verify model and all executables; labels alone never prove identity."""
        self.config.executable.verify(executable=True)
        self.config.ffmpeg.verify(executable=True)
        self.config.ffprobe.verify(executable=True)
        self.config.model.verify()
        return SpeechProcessor(
            runtime_version=self.config.runtime_version,
            executable_sha256=self.config.executable.sha256,
            model_name=self.config.model_name,
            model_revision=self.config.model_revision,
            model_sha256=self.config.model.sha256,
            ffmpeg_sha256=self.config.ffmpeg.sha256,
            ffprobe_sha256=self.config.ffprobe.sha256,
        )

    def transcribe(self, original: Path, request: SpeechInput) -> SpeechResult:
        """Run local decoding and ASR, cleaning private copies on every exit path."""
        if not self._slot.acquire(blocking=False):
            raise SpeechError("unavailable")
        try:
            return self._transcribe(original, request)
        finally:
            self._slot.release()

    def _transcribe(self, original: Path, request: SpeechInput) -> SpeechResult:
        started = time.monotonic()
        processor = self.identity()
        with TemporaryDirectory(prefix="remnexa-speech-") as private:
            directory = Path(private)
            normalized, metadata = normalize(self.config, original, request, directory)
            output = directory / "transcript"
            run_local(
                [
                    str(self.config.executable.path),
                    "-m",
                    str(self.config.model.path),
                    "-f",
                    str(normalized),
                    "-l",
                    request.language,
                    "-t",
                    str(self.config.threads),
                    "-p",
                    "1",
                    "-ng",
                    "-oj",
                    "-of",
                    str(output),
                    "-np",
                    "-nf",
                    "-tp",
                    "0",
                    "-bs",
                    "5",
                ],
                directory,
                self.config.timeout_seconds,
            )
            body = read_bounded(output.with_suffix(".json"), 1048576)
            # Detect operator file changes during a call before accepting its output.
            if self.identity() != processor:
                raise SpeechError("unavailable")
            return parse_output(
                body,
                request,
                metadata,
                processor,
                round((time.monotonic() - started) * 1000),
            )
