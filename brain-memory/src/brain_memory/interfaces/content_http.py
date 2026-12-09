"""Opt-in content REST; bounded chunks preserve the existing transport limit."""

# ruff: noqa: TC001, TC003 -- FastAPI resolves these annotations at runtime.

import base64
from collections.abc import Callable
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Path, Query

from brain_memory.domain.claim_search import ClaimAnswer, ClaimQuery
from brain_memory.domain.content import (
    AssetInput,
    AssetStatus,
    ChunkInput,
    ContentQuote,
    MessageInput,
    MessageOriginal,
    TextPart,
    digest,
)
from brain_memory.domain.models import EvidenceRef
from brain_memory.interfaces.runtime import Access, CustomerRuntime

type Identifier = Annotated[str, Path(pattern=r"^[a-zA-Z0-9_-]{1,96}$")]
type PartIndex = Annotated[int, Path(ge=0, le=4095)]


def register_content(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Register new paths without widening legacy journal or capture contracts."""
    prefix = "/v1/namespaces/{namespace}/content"

    @app.put(prefix + "/assets/{identifier}")
    def begin(
        identifier: Identifier,
        manifest: AssetInput,
        current: Annotated[Access, Depends(access)],
    ) -> AssetStatus:
        return runtime.content(current).begin(identifier, manifest)

    @app.get(prefix + "/assets/{identifier}")
    def status(
        identifier: Identifier, current: Annotated[Access, Depends(access)]
    ) -> AssetStatus:
        return runtime.content(current).status(identifier)

    @app.put(prefix + "/assets/{identifier}/chunks/{index}")
    def upload(
        identifier: Identifier,
        index: PartIndex,
        chunk: ChunkInput,
        current: Annotated[Access, Depends(access)],
    ) -> dict[str, str]:
        runtime.content(current).upload(identifier, index, chunk)
        return {"status": "stored", "sha256": chunk.sha256}

    @app.post(prefix + "/assets/{identifier}/finalize")
    def finalize(
        identifier: Identifier, current: Annotated[Access, Depends(access)]
    ) -> AssetStatus:
        return runtime.content(current).finalize(identifier)

    @app.get(prefix + "/assets/{identifier}/chunks/{index}")
    def download(
        identifier: Identifier,
        index: PartIndex,
        current: Annotated[Access, Depends(access)],
    ) -> ChunkInput:
        data = runtime.content(current).chunk(identifier, index)
        return ChunkInput(
            data_base64=base64.b64encode(data).decode(), sha256=digest(data)
        )

    @app.get(prefix + "/assets/{identifier}/parts")
    def parts(
        identifier: Identifier,
        current: Annotated[Access, Depends(access)],
        after: Annotated[int, Query(ge=-1)] = -1,
    ) -> tuple[TextPart, ...]:
        return runtime.content(current).parts(identifier, after)

    @app.post(prefix + "/claims/search")
    def search_claims(
        query: ClaimQuery, current: Annotated[Access, Depends(access)]
    ) -> ClaimAnswer:
        return runtime.search_claims(current, query)

    _message_routes(app, runtime, access)


def _message_routes(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Register version and evidence endpoints separately from upload routes."""
    prefix = "/v1/namespaces/{namespace}/content"

    @app.put(prefix + "/messages/{identifier}")
    def message(
        identifier: Identifier,
        payload: MessageInput,
        current: Annotated[Access, Depends(access)],
    ) -> dict[str, MessageOriginal | EvidenceRef]:
        result = runtime.content(current).message(identifier, payload)
        return {"original": result, "evidence": result.evidence}

    @app.get(prefix + "/messages/{identifier}/revisions/{revision}")
    def read_message(
        identifier: Identifier,
        revision: Annotated[int, Path(ge=1, le=2147483647)],
        current: Annotated[Access, Depends(access)],
    ) -> dict[str, MessageOriginal | EvidenceRef]:
        result = runtime.content(current).read_message(identifier, revision)
        return {"original": result, "evidence": result.evidence}

    @app.delete(prefix + "/{kind}/{identifier}")
    def erase(
        kind: Literal["asset", "message"],
        identifier: Identifier,
        current: Annotated[Access, Depends(access)],
    ) -> dict[str, str]:
        runtime.content(current).erase(kind, identifier)
        return {
            "status": "online_erasure_applied",
            "offline_backups": "require_separate_erasure_reconciliation",
        }

    @app.post(prefix + "/evidence/verify")
    def verify(
        source: EvidenceRef, current: Annotated[Access, Depends(access)]
    ) -> dict[str, str]:
        return {"freshness": runtime.content(current).verify(source)}

    @app.post(prefix + "/quotes/verify")
    def quote(
        request: ContentQuote, current: Annotated[Access, Depends(access)]
    ) -> dict[str, bool]:
        return {"matches": runtime.content(current).quote(request)}

    @app.post(prefix + "/publish")
    def publish(current: Annotated[Access, Depends(access)]) -> dict[str, int]:
        return {"published": runtime.content(current).publish(runtime.events)}
