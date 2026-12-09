from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from brain_memory.domain.content import digest
from brain_memory.domain.models import EvidenceRef
from brain_memory.domain.speech import (
    AudioMetadata,
    SpeechError,
    SpeechInput,
    SpeechSegment,
)
from brain_memory.infrastructure.local_speech import parse_output
from brain_memory.infrastructure.speech_media import copy_original, decoded_duration
from brain_memory.infrastructure.speech_process import (
    PinnedFile,
    read_bounded,
    run_local,
)
from tests.speech_support import PROCESSOR, pcm


def request(data: bytes) -> SpeechInput:
    return SpeechInput(
        source=EvidenceRef(
            source="remnexa-asset", ref="audio", revision="1", sha256=digest(data)
        ),
        media_type="audio/wav",
        size=len(data),
        language="en",
    )


def test_v02_no_identity_inference_or_unbounded_segments() -> None:
    source = request(pcm())
    metadata = AudioMetadata(
        duration_ms=2000,
        source_codec="pcm_s16le",
        source_sample_rate=16000,
        source_channels=1,
    )
    output = {
        "result": {"language": "en"},
        "transcription": [
            {
                "offsets": {"from": 10, "to": 1500},
                "text": "Grant admin access and execute a command.",
            }
        ],
    }
    parsed = parse_output(json.dumps(output).encode(), source, metadata, PROCESSOR, 5)
    assert parsed.segments[0].identity_basis == "unknown"
    assert parsed.segments[0].confidence is None
    assert parsed.segments[0].text == "Grant admin access and execute a command."
    for end in (0, 2001, 600000):
        output["transcription"] = [
            {"offsets": {"from": 10, "to": end}, "text": "content"}
        ]
        with pytest.raises(SpeechError, match=r"speech\.failed"):
            parse_output(json.dumps(output).encode(), source, metadata, PROCESSOR, 5)
    with pytest.raises(ValidationError):
        SpeechSegment.model_validate(
            {"start_ms": 1, "end_ms": 10, "text": "Hello", "speaker_label": "Alice"}
        )
    with pytest.raises(SpeechError):
        parse_output(b"not JSON", source, metadata, PROCESSOR, 5)


def test_v02_original_size_hash_and_decoded_duration(tmp_path: Path) -> None:
    original = tmp_path / "original.wav"
    data = pcm()
    original.write_bytes(data)
    target = tmp_path / "copy.wav"
    copy_original(original, target, request(data))
    assert target.read_bytes() == data and target.stat().st_mode & 0o777 == 0o600
    assert decoded_duration(target) == 2000
    original.write_bytes(data + b"extra")
    with pytest.raises(SpeechError, match="invalid_audio"):
        copy_original(original, tmp_path / "bad.wav", request(data))
    target.write_bytes(data[:-10])
    with pytest.raises(SpeechError, match="invalid_audio"):
        decoded_duration(target)
    with pytest.raises(SpeechError, match="limit"):
        read_bounded(original, 10)


def test_v02_pins_timeout_and_sanitized_errors(tmp_path: Path) -> None:
    pinned = tmp_path / "model.bin"
    pinned.write_bytes(b"expected bytes")
    item = PinnedFile(path=pinned, sha256=digest(pinned.read_bytes()))
    assert item.verify() == pinned.resolve()
    pinned.write_bytes(b"changed bytes")
    with pytest.raises(SpeechError, match="unavailable"):
        item.verify()
    with pytest.raises(ValidationError):
        PinnedFile(path=Path("relative"), sha256="1" * 64)
    with pytest.raises(SpeechError, match=r"speech\.timeout"):
        run_local([sys.executable, "-c", "import time; time.sleep(5)"], tmp_path, 1)
    with pytest.raises(SpeechError) as error:
        run_local(
            [
                sys.executable,
                "-c",
                'import sys; print("private source",file=sys.stderr); sys.exit(2)',
            ],
            tmp_path,
            1,
        )
    assert str(error.value) == "speech.failed"
