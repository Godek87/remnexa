"""Decode bounded local audio while preserving the immutable original bytes."""

from __future__ import annotations

import hashlib
import wave
from typing import TYPE_CHECKING

from pydantic import BaseModel, Field, ValidationError

from brain_memory.domain.speech import AUDIO_MS, AudioMetadata, SpeechError
from brain_memory.infrastructure.speech_process import read_bounded, run_local

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.domain.speech import SpeechInput
    from brain_memory.infrastructure.speech_process import LocalSpeechConfig

DEMUXERS = {"audio/wav": "wav", "audio/mpeg": "mp3", "audio/webm": "matroska"}


class _Stream(BaseModel):
    codec_name: str = Field(pattern=r"^[a-zA-Z0-9_]{1,64}$")
    sample_rate: int = Field(ge=8000, le=384000)
    channels: int = Field(ge=1, le=8)


class _Probe(BaseModel):
    streams: tuple[_Stream, ...] = Field(min_length=1, max_length=1)


def copy_original(original: Path, target: Path, request: SpeechInput) -> None:
    """Copy with a hard byte cap and checksum before allowing a decoder to run."""
    sha = hashlib.sha256()
    size = 0
    try:
        with original.open("rb") as source, target.open("xb") as dest:
            target.chmod(0o600)
            while part := source.read(65536):
                size += len(part)
                if size > request.size:
                    raise SpeechError("invalid_audio")
                sha.update(part)
                dest.write(part)
    except OSError:
        raise SpeechError("invalid_audio") from None
    if size != request.size or sha.hexdigest() != request.source.sha256:
        raise SpeechError("invalid_audio")


def normalize(
    config: LocalSpeechConfig, original: Path, request: SpeechInput, directory: Path
) -> tuple[Path, AudioMetadata]:
    """Probe one audio stream and decode at most 601 seconds; never infer duration."""
    copied = directory / "original.audio"
    copy_original(original, copied, request)
    probe = directory / "probe.json"
    demuxer = DEMUXERS[request.media_type]
    run_local(
        [
            str(config.ffprobe.path),
            "-v",
            "error",
            "-protocol_whitelist",
            "file,pipe",
            "-f",
            demuxer,
            "-select_streams",
            "a",
            "-show_entries",
            "stream=codec_name,sample_rate,channels",
            "-of",
            "json",
            str(copied),
        ],
        directory,
        config.decode_timeout_seconds,
        output=probe,
    )
    try:
        stream = _Probe.model_validate_json(read_bounded(probe, 65536)).streams[0]
    except ValidationError:
        raise SpeechError("invalid_audio") from None
    normalized = directory / "normalized.wav"
    run_local(
        [
            str(config.ffmpeg.path),
            "-nostdin",
            "-v",
            "error",
            "-xerror",
            "-protocol_whitelist",
            "file,pipe",
            "-f",
            demuxer,
            "-i",
            str(copied),
            "-map",
            "0:a:0",
            "-vn",
            "-sn",
            "-dn",
            "-t",
            "601",
            "-ac",
            "1",
            "-ar",
            "16000",
            "-c:a",
            "pcm_s16le",
            "-f",
            "wav",
            str(normalized),
        ],
        directory,
        config.decode_timeout_seconds,
    )
    normalized.chmod(0o600)
    duration = decoded_duration(normalized)
    return normalized, AudioMetadata(
        duration_ms=duration,
        source_codec=stream.codec_name,
        source_sample_rate=stream.sample_rate,
        source_channels=stream.channels,
    )


def decoded_duration(path: Path) -> int:
    """Measure the decoder's actual PCM frame count and reject incomplete output."""
    try:
        if path.stat().st_size > 16000 * 2 * 601 + 65536:
            raise SpeechError("limit")
        with wave.open(str(path), "rb") as audio:
            if (audio.getframerate(), audio.getnchannels(), audio.getsampwidth()) != (
                16000,
                1,
                2,
            ):
                raise SpeechError("invalid_audio")
            frames = audio.getnframes()
            duration = (frames * 1000 + 15999) // 16000
            if not 1 <= duration <= AUDIO_MS:
                raise SpeechError("limit")
            actual = 0
            while part := audio.readframes(32768):
                actual += len(part)
            if actual != frames * 2:
                raise SpeechError("invalid_audio")
            return duration
    except OSError, wave.Error, EOFError:
        raise SpeechError("invalid_audio") from None
