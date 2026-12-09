"""Run real local ASR through HTTP/PostgreSQL, with explicit synthetic references."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory

from fastapi.testclient import TestClient
from pydantic import Field

from brain_memory.domain.content import CHUNK_BYTES, AssetInput, digest
from brain_memory.domain.models import MemoryModel
from brain_memory.domain.transcripts import SpeechJob, Transcript, TranscriptEdit
from brain_memory.infrastructure.speech_process import LocalSpeechConfig
from brain_memory.interfaces.http import create_app
from tests.content_support import CONVERSATION, NOW, ContentCustomer, chunk


class AudioCase(MemoryModel):
    """Pinned synthetic fixture; reference words never go to the ASR model."""

    name: str = Field(pattern=r"^[a-z-]{1,32}$")
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    language: str = Field(pattern=r"^(en|ru)$")
    reference: str
    expected_status: str
    speech_windows_ms: tuple[tuple[int, int], ...]


def words(text: str) -> list[str]:
    """Normalize only punctuation/case and Russian yo for the stated WER metric."""
    return re.findall(r"[^\W_]+", text.casefold().replace("ё", "е"))


def errors(reference: list[str], hypothesis: list[str]) -> int:
    """Count standard word edit distance without using model confidence."""
    row = list(range(len(hypothesis) + 1))
    for index, word in enumerate(reference, 1):
        next_row = [index]
        for position, observed in enumerate(hypothesis, 1):
            next_row.append(
                min(
                    row[position] + 1,
                    next_row[-1] + 1,
                    row[position - 1] + (word != observed),
                )
            )
        row = next_row
    return row[-1]


def check(condition: bool, message: str) -> None:
    """Fail the qualification command instead of silently reporting a false pass."""
    if not condition:
        raise RuntimeError(message)


def run_case(c: ContentCustomer, directory: Path, case: AudioCase) -> dict[str, object]:
    """Upload/resume/ASR/read/restart with the production HTTP and storage paths."""
    data = (directory / (case.name + ".wav")).read_bytes()
    check(digest(data) == case.sha256, "fixture checksum mismatch")
    manifest = AssetInput(
        media_type="audio/wav",
        size=len(data),
        sha256=case.sha256,
        objects=(CONVERSATION,),
        captured_at=NOW,
    )
    asset = "/content/assets/" + case.name
    check(
        c.call("PUT", asset, manifest.model_dump(mode="json")).status_code == 200,
        "begin failed",
    )
    for index, start in enumerate(range(0, len(data), CHUNK_BYTES)):
        body = chunk(data[start : start + CHUNK_BYTES]).model_dump()
        check(
            c.call("PUT", asset + "/chunks/" + str(index), body).status_code == 200,
            "chunk failed",
        )
    check(c.call("POST", asset + "/finalize").status_code == 200, "finalization failed")
    job_path = "/speech/requests/asr-" + case.name
    request = {"asset_id": case.name, "language": case.language}
    check(c.call("PUT", job_path, request).status_code == 200, "request failed")
    response = c.call("POST", "/speech/process-one")
    check(response.status_code == 200, "worker HTTP failed")
    job = SpeechJob.model_validate(response.json())
    check(job.status == case.expected_status, "unexpected ASR state")
    check(
        c.call("PUT", job_path, request).json() == job.model_dump(mode="json"),
        "retry changed job",
    )
    check(c.memory.status(case.name).state == "ready", "original lost")
    if job.status != "completed":
        return {
            "name": case.name,
            "status": job.status,
            "error": job.error,
            "original_retained": True,
            "reference": case.reference,
        }
    voice = c.runtime.speech(c.access)
    transcript = voice.read(case.name, 1)
    restored = c.restart().speech(c.access).read(case.name, 1)
    check(restored == transcript, "restart changed transcript")
    recognized = " ".join(s.text for s in transcript.result.segments)
    expected_words = words(case.reference)
    error_count = errors(expected_words, words(recognized))
    check(
        error_count / max(1, len(expected_words)) <= 0.25,
        "tiny fixture WER gate failed",
    )
    check(
        all(s.speaker_label is None for s in transcript.result.segments),
        "invented identity",
    )
    check(bool(voice.search(words(recognized)[-1], "")), "lexical retrieval failed")
    original = b"".join(
        c.memory.chunk(case.name, i) for i in range(manifest.chunk_count)
    )
    check(digest(original) == case.sha256, "playback-original digest changed")
    segments = transcript.result.segments
    windows = case.speech_windows_ms
    return {
        "name": case.name,
        "status": job.status,
        "reference": case.reference,
        "recognized": recognized,
        "word_errors": error_count,
        "reference_words": len(expected_words),
        "wer": error_count / len(expected_words),
        "elapsed_ms": transcript.result.elapsed_ms,
        "duration_ms": transcript.result.metadata.duration_ms,
        "first_boundary_error_ms": abs(segments[0].start_ms - windows[0][0]),
        "last_boundary_error_ms": abs(segments[-1].end_ms - windows[-1][1]),
        "intervals_ms": [(s.start_ms, s.end_ms) for s in segments],
        "restart_exact": True,
        "original_sha256": case.sha256,
    }


def correction_and_erasure(c: ContentCustomer) -> None:
    """Check real ASR lineage is preserved and revoked through the ordinary API."""
    voice = c.runtime.speech(c.access)
    old = voice.read("english", 1)
    edit = TranscriptEdit(
        expected_revision=1,
        request_id="explicit-review",
        segments=tuple(
            s.model_copy(update={"text": s.text.replace("Friday", "Monday")})
            for s in old.result.segments
        ),
    )
    response = c.call(
        "POST", "/speech/transcripts/english/corrections", edit.model_dump(mode="json")
    )
    check(response.status_code == 200, "correction failed")
    new = Transcript.model_validate(response.json())
    check(
        new.revision == 2 and voice.verify(old.evidence) == "stale",
        "old citation relabelled",
    )
    check(voice.verify(new.evidence) == "current", "correction not current")
    check(voice.read("english", 1) == old, "historical transcript mutated")
    c.memory.erase("asset", "english")
    check(voice.verify(old.evidence) == "denied", "erased original visible")
    check(voice.verify(new.evidence) == "denied", "erased correction visible")


def main() -> None:
    """Require an operator-installed model; never auto-download or skip ASR."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--fixtures", type=Path, default=Path("tests/fixtures/speech"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    config = LocalSpeechConfig.model_validate_json(args.config.read_bytes())
    raw = json.loads((args.fixtures / "cases.json").read_text())
    cases = [AudioCase.model_validate(item) for item in raw]
    with TemporaryDirectory(prefix="remnexa-asr-qualification-") as folder:
        c = ContentCustomer(Path(folder) / "customer")
        try:
            c.client.close()
            c.config = c.config.model_copy(update={"local_speech": config})
            c.runtime = c.restart()
            c.access = c.runtime.access("owner", "work")
            c.memory = c.runtime.content(c.access)
            c.client = TestClient(create_app(c.runtime))
            records = []
            for case in cases:
                record = run_case(c, args.fixtures, case)
                records.append(record)
                print(json.dumps(record, ensure_ascii=False), flush=True)
            correction_and_erasure(c)
            provider = c.runtime.speech_provider
            check(provider is not None, "provider unavailable")
            identity = provider.identity() if provider else None
            args.output.write_text(
                json.dumps(
                    {
                        "synthetic_fixture_only": True,
                        "qualification": "real HTTP + PostgreSQL + CPU ASR",
                        "processor": identity.model_dump() if identity else None,
                        "cases": records,
                        "correction_restart_erasure": "passed",
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
        finally:
            c.client.close()
            c.cleanup()


if __name__ == "__main__":
    main()
