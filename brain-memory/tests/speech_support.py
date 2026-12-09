from __future__ import annotations

import io
import wave
from typing import TYPE_CHECKING

from brain_memory.domain.content import CHUNK_BYTES, AssetInput, digest
from brain_memory.domain.speech import (
    AudioMetadata,
    SpeechInput,
    SpeechProcessor,
    SpeechResult,
    SpeechSegment,
)
from brain_memory.domain.transcripts import SpeechRequest
from tests.content_support import CONVERSATION, NOW, ContentCustomer, chunk

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.application.speech_ports import TranscriptionProvider

PROCESSOR = SpeechProcessor(
    runtime_version="unit-test-no-asr",
    executable_sha256="1" * 64,
    model_name="deterministic-flow-test-not-recognition",
    model_revision="1",
    model_sha256="2" * 64,
    ffmpeg_sha256="3" * 64,
    ffprobe_sha256="4" * 64,
)


def pcm() -> bytes:
    output = io.BytesIO()
    with wave.open(output, "wb") as audio:
        audio.setnchannels(1)
        audio.setsampwidth(2)
        audio.setframerate(16000)
        audio.writeframes(bytes(64000))
    return output.getvalue()


def upload_audio(c: ContentCustomer, identifier: str = "voice") -> SpeechInput:
    data = pcm()
    manifest = AssetInput(
        media_type="audio/wav",
        size=len(data),
        sha256=digest(data),
        objects=(CONVERSATION,),
        captured_at=NOW,
    )
    c.memory.begin(identifier, manifest)
    for index, start in enumerate(range(0, len(data), CHUNK_BYTES)):
        c.memory.upload(identifier, index, chunk(data[start : start + CHUNK_BYTES]))
    original = c.memory.finalize(identifier)
    assert original.evidence is not None
    return SpeechInput(
        source=original.evidence, media_type="audio/wav", size=len(data), language="en"
    )


def result(
    request: SpeechInput, text: str = "The delivery is on Friday."
) -> SpeechResult:
    return SpeechResult(
        source=request.source,
        language=request.language,
        metadata=AudioMetadata(
            duration_ms=2000,
            source_codec="pcm_s16le",
            source_sample_rate=16000,
            source_channels=1,
        ),
        processor=PROCESSOR,
        segments=(SpeechSegment(start_ms=100, end_ms=1600, text=text),),
        elapsed_ms=1,
    )


class ExactSpeech:
    def identity(self) -> SpeechProcessor:
        return PROCESSOR

    def transcribe(self, original: Path, request: SpeechInput) -> SpeechResult:
        assert digest(original.read_bytes()) == request.source.sha256
        return result(request)


def queued(c: ContentCustomer, identifier: str = "request") -> SpeechInput:
    request = upload_audio(c)
    provider: TranscriptionProvider = ExactSpeech()
    c.runtime.speech_provider = provider
    c.runtime.speech(c.access).request(
        identifier, SpeechRequest(asset_id="voice", language="en")
    )
    return request
