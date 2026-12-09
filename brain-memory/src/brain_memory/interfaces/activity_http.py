"""HTTP activity v1: замкнутые схемы и явные независимые полномочия."""

# ruff: noqa: TC001, TC003 -- FastAPI использует аннотации во время работы.

from collections.abc import Callable
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Path

from brain_memory.domain.activity import (
    ActivityBatch,
    ActivityCoverage,
    ActivityOriginal,
    ActivityPage,
    ActivityQuery,
    ActivityReceipt,
    IdentityLink,
)
from brain_memory.domain.models import EvidenceRef
from brain_memory.interfaces.runtime import Access, CustomerRuntime

type Identifier = Annotated[str, Path(pattern=r"^[a-zA-Z0-9_.:@-]{1,128}$")]


def register_activity(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Добавляет opt-in REST, не меняя legacy /events и /sources."""
    prefix = "/v1/namespaces/{namespace}/activity"

    @app.post(prefix + "/batch")
    def ingest(
        batch: ActivityBatch, current: Annotated[Access, Depends(access)]
    ) -> tuple[ActivityReceipt, ...]:
        return runtime.activity(current).ingest(batch)

    @app.put(prefix + "/identities")
    def identity(
        mapping: IdentityLink, current: Annotated[Access, Depends(access)]
    ) -> IdentityLink:
        return runtime.activity(current).link(mapping)

    @app.post(prefix + "/timeline")
    def timeline(
        query: ActivityQuery, current: Annotated[Access, Depends(access)]
    ) -> ActivityPage:
        return runtime.activity(current).page(query)

    @app.get(prefix + "/coverage/{producer}/{stream}")
    def coverage(
        producer: Identifier,
        stream: Identifier,
        current: Annotated[Access, Depends(access)],
    ) -> ActivityCoverage:
        return runtime.activity(current).coverage(producer, stream)

    @app.get(prefix + "/originals/{identifier}")
    def original(
        identifier: Identifier, current: Annotated[Access, Depends(access)]
    ) -> ActivityOriginal:
        entry = runtime.activity(current).read(identifier)
        if entry is None:
            raise HTTPException(404, "Original unavailable")
        return ActivityOriginal(entry=entry, evidence=entry.evidence)

    @app.post(prefix + "/evidence/verify")
    def verify(
        source: EvidenceRef, current: Annotated[Access, Depends(access)]
    ) -> dict[str, str]:
        memory = runtime.activity(current)
        memory.authorize("activity_read")
        return {"freshness": memory.verify(current.context, source)}

    @app.delete(prefix + "/originals/{identifier}")
    def erase(
        identifier: Identifier, current: Annotated[Access, Depends(access)]
    ) -> dict[str, str]:
        runtime.activity(current).erase(identifier)
        return {
            "status": "online_erasure_applied",
            "offline_backups": "require_separate_erasure_reconciliation",
        }
