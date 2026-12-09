"""Optional derived voice routes use the established content access boundary."""

# ruff: noqa: TC001, TC003 -- FastAPI resolves annotations at runtime.

from collections.abc import Callable
from typing import Annotated

from fastapi import Depends, FastAPI, Path, Query

from brain_memory.domain.models import EvidenceRef
from brain_memory.domain.transcripts import (
    SpeechJob,
    SpeechRequest,
    Transcript,
    TranscriptEdit,
    TranscriptHit,
)
from brain_memory.interfaces.content_http import Identifier
from brain_memory.interfaces.runtime import Access, CustomerRuntime


def register_speech(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Register explicit original-backed processing without exposing model paths."""
    prefix = "/v1/namespaces/{namespace}/speech"

    @app.put(prefix + "/requests/{identifier}")
    def request(
        identifier: Identifier,
        payload: SpeechRequest,
        current: Annotated[Access, Depends(access)],
    ) -> SpeechJob:
        return runtime.speech(current).request(identifier, payload)

    @app.get(prefix + "/requests/{identifier}")
    def job(
        identifier: Identifier, current: Annotated[Access, Depends(access)]
    ) -> SpeechJob:
        return runtime.speech(current).job(identifier)

    @app.post(prefix + "/requests/{identifier}/retry")
    def retry(
        identifier: Identifier, current: Annotated[Access, Depends(access)]
    ) -> SpeechJob:
        return runtime.speech(current).retry(identifier)

    @app.post(prefix + "/process-one")
    def process(current: Annotated[Access, Depends(access)]) -> SpeechJob | None:
        return runtime.speech(current).process_one()

    @app.get(prefix + "/transcripts/{identifier}/revisions/{revision}")
    def read(
        identifier: Identifier,
        revision: Annotated[int, Path(ge=1, le=2147483647)],
        current: Annotated[Access, Depends(access)],
    ) -> Transcript:
        return runtime.speech(current).read(identifier, revision)

    @app.post(prefix + "/transcripts/{identifier}/corrections")
    def correct(
        identifier: Identifier,
        payload: TranscriptEdit,
        current: Annotated[Access, Depends(access)],
    ) -> Transcript:
        return runtime.speech(current).correct(identifier, payload)

    @app.get(prefix + "/search")
    def search(
        current: Annotated[Access, Depends(access)],
        query: Annotated[str, Query(min_length=2, max_length=128)],
        after: Annotated[str, Query(pattern=r"^[a-zA-Z0-9_-]{0,96}$")] = "",
    ) -> tuple[TranscriptHit, ...]:
        return runtime.speech(current).search(query, after)

    @app.post(prefix + "/evidence/verify")
    def verify(
        source: EvidenceRef, current: Annotated[Access, Depends(access)]
    ) -> dict[str, str]:
        return {"freshness": runtime.speech(current).verify(source)}
