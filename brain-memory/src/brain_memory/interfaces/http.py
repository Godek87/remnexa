"""HTTP v1 адаптер; полномочия и бизнес-операции остаются в существующем ядре."""

# ruff: noqa: TC001, TC002, TC003 -- FastAPI читает эти аннотации в runtime.

import hashlib
from collections.abc import Callable
from typing import Annotated

import psycopg
from brain_fabric.domain.fault import FaultError
from fastapi import Depends, FastAPI, HTTPException, Path, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import AwareDatetime
from starlette.exceptions import HTTPException as StarletteHTTPException

from brain_memory.application.intake import EpisodeIntake
from brain_memory.application.understanding import UnderstandingMemory
from brain_memory.domain.models import (
    MemoryContext,
    MemoryDraft,
    MemoryQuery,
    MemoryRecord,
)
from brain_memory.domain.retrieval import MemoryQuestion, MemoryReadout
from brain_memory.domain.source_ledger import NamespaceExport, SourceEntry, SourceInput
from brain_memory.infrastructure.postgres import PostgresMemoryStore
from brain_memory.interfaces.errors import code_for_status, envelope
from brain_memory.interfaces.runtime import Access, CustomerRuntime
from brain_memory.interfaces.transport import BoundedTransport

type SourceId = Annotated[str, Path(pattern=r"^[a-zA-Z0-9_-]{1,128}$")]


def create_app(runtime: CustomerRuntime) -> FastAPI:
    """Создаёт изолированную композицию без глобального клиента или DDL."""
    app = FastAPI(
        title="Remnexa Memory API", version="0.2.0", docs_url=None, redoc_url=None
    )
    app.add_middleware(BoundedTransport, concurrency=runtime.config.concurrency)
    _errors(app)

    bearer_scheme = HTTPBearer(
        auto_error=False,
        scheme_name="MemoryAPIKey",
        description="Operator-issued API key; send the complete key as Bearer.",
    )

    def key(
        request: Request,
        credentials: Annotated[
            HTTPAuthorizationCredentials | None, Depends(bearer_scheme)
        ],
    ) -> str:
        if credentials is None:
            raise HTTPException(
                401, "Bearer API key required", headers={"WWW-Authenticate": "Bearer"}
            )
        try:
            identifier = runtime.credentials.authenticate(credentials.credentials)
        except FaultError as exc:
            raise HTTPException(
                401, "Invalid API key", headers={"WWW-Authenticate": "Bearer"}
            ) from exc
        request.state.credential_hash = hashlib.sha256(
            credentials.credentials.encode()
        ).hexdigest()
        runtime.credentials.consume(identifier)
        return identifier

    def access(request: Request, key_id: Annotated[str, Depends(key)]) -> Access:
        return runtime.access(
            key_id,
            request.path_params["namespace"],
            request.state.request_id,
            request.state.credential_hash,
        )

    _health_routes(app, runtime, key, access)
    _sources_routes(app, runtime, key, access)
    _records_routes(app, runtime, key, access)
    _archive_routes(app, runtime, key, access)
    from brain_memory.interfaces.learning_http import register_learning

    register_learning(app, runtime, access)
    from brain_memory.interfaces.activity_http import register_activity

    register_activity(app, runtime, access)
    from brain_memory.interfaces.content_http import register_content

    register_content(app, runtime, access)
    from brain_memory.interfaces.consolidation_http import register_consolidation

    register_consolidation(app, runtime, access)
    from brain_memory.interfaces.speech_http import register_speech

    register_speech(app, runtime, access)
    return app


def _health_routes(
    app: FastAPI,
    runtime: CustomerRuntime,
    key: Callable[..., str],
    access: Callable[..., Access],
) -> None:
    """Регистрирует группу health с общей политикой доступа."""

    @app.get("/health/live")
    def live() -> dict[str, str]:
        return {"status": "alive", "product": "Remnexa"}

    @app.get("/health/ready")
    def ready(key_id: Annotated[str, Depends(key)]) -> dict[str, object]:
        return runtime.ready(key_id)

    @app.get("/v1/namespaces")
    def namespaces(key_id: Annotated[str, Depends(key)]) -> dict[str, object]:
        return {
            "namespaces": tuple(runtime.config.keys[key_id].grants),
            "mode": "bounded-pilot",
            "limits": {
                "memory_records": 1000,
                "memory_bytes": 8000000,
                "source_text_chars_per_event": 20000,
                "journal_history": "paginated; limited by available disk",
            },
        }


def _sources_routes(
    app: FastAPI,
    runtime: CustomerRuntime,
    key: Callable[..., str],
    access: Callable[..., Access],
) -> None:
    """Регистрирует группу sources с общей политикой доступа."""
    prefix = "/v1/namespaces/{namespace}"

    @app.put(prefix + "/sources/{source_id}")
    def source_put(
        source_id: SourceId,
        payload: SourceInput,
        current: Annotated[Access, Depends(access)],
    ) -> SourceEntry:
        return current.ledger.append(current.context, source_id, payload)

    @app.get(prefix + "/sources/{source_id}")
    def source_get(
        source_id: SourceId,
        current: Annotated[Access, Depends(access)],
        revision: int | None = None,
    ) -> SourceEntry:
        entry = current.ledger.read(current.context, source_id, revision)
        if entry is None:
            raise HTTPException(404, "Source unavailable")
        return entry

    @app.put(prefix + "/events/{source_id}")
    def event_put(
        source_id: SourceId,
        payload: SourceInput,
        current: Annotated[Access, Depends(access)],
    ) -> MemoryRecord:
        return EpisodeIntake(current.ledger, current.memory).ingest(
            current.context,
            current.namespace,
            source_id,
            payload,
        )


def _records_routes(
    app: FastAPI,
    runtime: CustomerRuntime,
    key: Callable[..., str],
    access: Callable[..., Access],
) -> None:
    """Регистрирует группу records с общей политикой доступа."""
    prefix = "/v1/namespaces/{namespace}"

    @app.post(prefix + "/records")
    def capture(
        draft: MemoryDraft, current: Annotated[Access, Depends(access)]
    ) -> MemoryRecord:
        if draft.evidence_kind == "observed":
            raise HTTPException(
                422, "Uploaded statements cannot claim observed evidence"
            )
        return current.memory.capture(current.context, current.namespace, draft)

    @app.post(prefix + "/recall")
    def recall(
        query: MemoryQuery, current: Annotated[Access, Depends(access)]
    ) -> MemoryContext:
        return current.memory.recall(current.context, current.namespace, query)

    @app.post(prefix + "/remember")
    def remember(
        question: MemoryQuestion, current: Annotated[Access, Depends(access)]
    ) -> MemoryReadout:
        reader = UnderstandingMemory(
            PostgresMemoryStore(runtime.scoped),
            current.memory,
            current.ledger,
            runtime.clock,
        )
        return reader.remember(current.context, current.namespace, question)

    @app.post(prefix + "/records/{record_id}/forget")
    def forget(
        record_id: str, current: Annotated[Access, Depends(access)]
    ) -> dict[str, str]:
        current.memory.forget(current.context, current.namespace, record_id)
        return {"status": "excluded_from_recall", "physical_erasure": "not_performed"}


def _archive_routes(
    app: FastAPI,
    runtime: CustomerRuntime,
    key: Callable[..., str],
    access: Callable[..., Access],
) -> None:
    """Регистрирует группу archive с общей политикой доступа."""
    prefix = "/v1/namespaces/{namespace}"

    @app.get(prefix + "/export")
    def export(current: Annotated[Access, Depends(access)]) -> NamespaceExport:
        if not current.can_export:
            raise HTTPException(403, "Archive export grant required")
        runtime.require_legacy_archive(current)
        return current.ledger.export(current.context)

    @app.get(prefix + "/timeline")
    def timeline(
        current: Annotated[Access, Depends(access)],
        start: AwareDatetime,
        end: AwareDatetime,
        known_at: AwareDatetime,
    ) -> dict[str, object]:
        if end <= start:
            raise HTTPException(422, "end must be after start")
        snapshot = current.ledger.export(current.context)
        entries = [
            source
            for source in snapshot.sources
            if start <= source.payload.event_time < end
            and source.observed_at <= known_at
        ]
        return {
            "period_start": start.isoformat(),
            "period_end_exclusive": end.isoformat(),
            "known_at": known_at.isoformat(),
            "source_versions": len(entries),
            "distinct_sources": len({s.identifier for s in entries}),
            "utf8_bytes": sum(len(s.payload.text.encode()) for s in entries),
            "complete_within_accepted_ledger": True,
            "external_ingestion_coverage": "unknown",
            "generation": snapshot.memory.generation,
            "calculation_version": "ledger-count-v1",
        }


def _errors(app: FastAPI) -> None:
    """One envelope for every boundary error, without source text or secrets."""

    def reply(
        code: str, detail: str | None = None, status: int | None = None
    ) -> JSONResponse:
        known, body = envelope(code, detail)
        return JSONResponse(body, status_code=status or known)

    @app.exception_handler(FaultError)
    async def fault(_request: Request, exc: FaultError) -> JSONResponse:
        return reply(exc.fault.type)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(
        _request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        response = reply(
            code_for_status(exc.status_code), str(exc.detail), exc.status_code
        )
        response.headers.update(exc.headers or {})
        return response

    @app.exception_handler(RequestValidationError)
    async def validation(
        _request: Request, _exc: RequestValidationError
    ) -> JSONResponse:
        return reply("invalid_request", "See /openapi.json")

    async def unavailable(_request: Request, _exc: Exception) -> JSONResponse:
        return reply("dependency_unavailable")

    app.add_exception_handler(psycopg.Error, unavailable)
    app.add_exception_handler(KeyError, unavailable)
