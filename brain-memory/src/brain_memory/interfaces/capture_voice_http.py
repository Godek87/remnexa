"""Explicit voice capture through existing host sessions and content services."""

# ruff: noqa: TC001, TC003 -- FastAPI resolves dependency annotations.

import hashlib
from collections.abc import Callable
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from pydantic import AwareDatetime, Field

from brain_memory.domain.activity import ObjectRef
from brain_memory.domain.capture_host import HostSession
from brain_memory.domain.content import AssetInput, AssetStatus, ChunkInput, Digest
from brain_memory.domain.models import EvidenceRef, MemoryModel
from brain_memory.domain.speech import AudioType, SpeechLanguage
from brain_memory.domain.transcripts import (
    SpeechJob,
    SpeechRequest,
    Transcript,
    TranscriptEdit,
    TranscriptHit,
)
from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime
from brain_memory.interfaces.capture_voice_audio import register_voice_audio

type VoiceId = Annotated[str, Path(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]


class VoiceManifest(MemoryModel):
    """The host supplies object scope and producer, never the browser."""

    media_type: AudioType
    language: SpeechLanguage
    size: int = Field(ge=1, le=33554432, strict=True)
    sha256: Digest
    captured_at: AwareDatetime


class VoiceHit(MemoryModel):
    """Local navigation pointer alongside unmodified exact evidence."""

    local_id: str
    hit: TranscriptHit


def voice_identifier(current: HostSession, local_id: str) -> str:
    """Keep equal caller IDs isolated between host members."""
    return hashlib.sha256(current.member.encode()).hexdigest()[:16] + "-" + local_id


def register_host_voice(
    app: FastAPI, runtime: CaptureHostRuntime, session: Callable[[Request], HostSession]
) -> None:
    """Reuse content originals and durable speech queue without browser API keys."""

    def scoped(request: Request) -> HostSession:
        current = session(request)
        epoch = request.headers.get("x-host-epoch")
        if request.url.path.endswith("/audio"):
            epoch = request.query_params.get("epoch")
        if epoch != current.epoch:
            raise HTTPException(403, "Voice request belongs to a previous session")
        return current

    register_voice_audio(app, runtime, scoped, voice_identifier)
    _requests(app, runtime, scoped)
    prefix = "/api/voice/{local_id}"

    @app.get("/api/voice-search")
    def search(
        current: Annotated[HostSession, Depends(scoped)],
        query: Annotated[str, Query(min_length=2, max_length=128)],
        after: Annotated[str, Query(pattern=r"^[a-zA-Z0-9_-]{0,96}$")] = "",
    ) -> tuple[VoiceHit, ...]:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            hits = runtime.memory_runtime.speech(runtime.access(key)).search(
                query, after
            )
        owner_prefix = voice_identifier(current, "")
        return tuple(
            VoiceHit(local_id=hit.audio.ref.removeprefix(owner_prefix), hit=hit)
            for hit in hits
            if hit.audio.ref.startswith(owner_prefix)
        )

    @app.put(prefix)
    def begin(
        local_id: VoiceId,
        manifest: VoiceManifest,
        current: Annotated[HostSession, Depends(scoped)],
    ) -> AssetStatus:
        key = runtime.config.members[current.member].reader_key
        original = AssetInput(
            **manifest.model_dump(),
            objects=(
                ObjectRef(kind="conversation", identifier="notes-" + current.member),
            ),
        )
        with runtime.store.session_guard(current):
            return runtime.memory_runtime.content(runtime.access(key)).begin(
                voice_identifier(current, local_id), original
            )

    @app.get(prefix)
    def status(
        local_id: VoiceId, current: Annotated[HostSession, Depends(scoped)]
    ) -> AssetStatus:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            return runtime.memory_runtime.content(runtime.access(key)).status(
                voice_identifier(current, local_id)
            )

    @app.put(prefix + "/chunks/{index}")
    def chunk(
        local_id: VoiceId,
        index: Annotated[int, Path(ge=0, le=511)],
        payload: ChunkInput,
        current: Annotated[HostSession, Depends(scoped)],
    ) -> dict[str, str]:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            runtime.memory_runtime.content(runtime.access(key)).upload(
                voice_identifier(current, local_id), index, payload
            )
        return {"status": "stored"}

    @app.post(prefix + "/finalize")
    def finalize(
        local_id: VoiceId, current: Annotated[HostSession, Depends(scoped)]
    ) -> AssetStatus:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            return runtime.memory_runtime.content(runtime.access(key)).finalize(
                voice_identifier(current, local_id)
            )


def _requests(
    app: FastAPI, runtime: CaptureHostRuntime, scoped: Callable[[Request], HostSession]
) -> None:
    """Register owner-bound jobs and immutable transcript operations."""
    prefix = "/api/voice/{local_id}"

    @app.put(prefix + "/request")
    def request(
        local_id: VoiceId, current: Annotated[HostSession, Depends(scoped)]
    ) -> SpeechJob:
        key = runtime.config.members[current.member].reader_key
        identifier = voice_identifier(current, local_id)
        with runtime.store.session_guard(current):
            access = runtime.access(key)
            original = runtime.memory_runtime.content(access).status(identifier)
            payload = SpeechRequest.model_validate(
                {"asset_id": identifier, "language": original.manifest.language}
            )
            return runtime.memory_runtime.speech(access).request(identifier, payload)

    @app.get(prefix + "/request")
    def job(
        local_id: VoiceId, current: Annotated[HostSession, Depends(scoped)]
    ) -> SpeechJob:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            return runtime.memory_runtime.speech(runtime.access(key)).job(
                voice_identifier(current, local_id)
            )

    @app.post(prefix + "/retry")
    def retry(
        local_id: VoiceId, current: Annotated[HostSession, Depends(scoped)]
    ) -> SpeechJob:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            return runtime.memory_runtime.speech(runtime.access(key)).retry(
                voice_identifier(current, local_id)
            )

    @app.post(prefix + "/process")
    def process(
        local_id: VoiceId, current: Annotated[HostSession, Depends(scoped)]
    ) -> SpeechJob:
        # The explicit reference-host operator processes one namespace job.
        # Never expose that job's result to the triggering member.
        job(local_id, current)
        runtime.memory_runtime.speech(
            runtime.access(runtime.config.operator_key)
        ).process_one()
        return job(local_id, current)

    @app.get(prefix + "/transcripts/{revision}")
    def transcript(
        local_id: VoiceId,
        revision: Annotated[int, Path(ge=1, le=2147483647)],
        current: Annotated[HostSession, Depends(scoped)],
    ) -> dict[str, Transcript | EvidenceRef]:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            result = runtime.memory_runtime.speech(runtime.access(key)).read(
                voice_identifier(current, local_id), revision
            )
        return {"transcript": result, "evidence": result.evidence}

    @app.post(prefix + "/corrections")
    def correct(
        local_id: VoiceId,
        edit: TranscriptEdit,
        current: Annotated[HostSession, Depends(scoped)],
    ) -> dict[str, Transcript | EvidenceRef]:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            result = runtime.memory_runtime.speech(runtime.access(key)).correct(
                voice_identifier(current, local_id), edit
            )
        return {"transcript": result, "evidence": result.evidence}
