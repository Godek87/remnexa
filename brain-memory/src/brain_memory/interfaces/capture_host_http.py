"""HTTP reference host: synthetic login, server-session capture и реальные задачи."""

# ruff: noqa: TC001, TC003 -- FastAPI читает аннотации в runtime.

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.staticfiles import StaticFiles
from pydantic import Field

from brain_memory.domain.activity import (
    ActivityBatch,
    ActivityPage,
    ActivityQuery,
    ActivityReceipt,
)
from brain_memory.domain.capture_host import (
    HostId,
    HostMutation,
    HostSession,
    HostTask,
    TaskChange,
)
from brain_memory.domain.models import MemoryModel
from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime
from brain_memory.interfaces.http import _errors
from brain_memory.interfaces.transport import BoundedTransport


class DemoLogin(MemoryModel):
    """Выбор заранее настроенной synthetic identity, без произвольных person IDs."""

    member: HostId


class SessionCapture(MemoryModel):
    """Epoch не даёт прав; он должен совпасть с HttpOnly серверной сессией."""

    epoch: str = Field(pattern=r"^[0-9a-f]{32}$")
    batch: ActivityBatch


def create_capture_host(
    runtime: CaptureHostRuntime, frontend: Path | None = None
) -> FastAPI:
    """Создаёт отдельный loopback host; обычный Memory API не открывает demo login."""
    app = FastAPI(title="Remnexa reference workspace", docs_url=None, redoc_url=None)
    app.add_middleware(
        BoundedTransport, concurrency=runtime.memory_runtime.config.concurrency
    )
    _errors(app)

    _safety(app, runtime)
    session = _sessions(app, runtime)
    _tasks(app, runtime, session)
    _memory(app, runtime, session)
    from brain_memory.interfaces.capture_content_http import register_host_content

    register_host_content(app, runtime, session)
    from brain_memory.interfaces.capture_voice_http import register_host_voice

    register_host_voice(app, runtime, session)
    if frontend is not None:
        app.mount("/", StaticFiles(directory=frontend, html=True), name="workspace")
    return app


def _safety(app: FastAPI, runtime: CaptureHostRuntime) -> None:
    """Проверяет origin и ограничивает browser execution surface."""

    @app.middleware("http")
    async def safety(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        if request.headers.get("host") != runtime.config.origin.removeprefix("http://"):
            return Response(status_code=400)
        if (
            request.method not in {"GET", "HEAD", "OPTIONS"}
            and request.headers.get("origin") != runtime.config.origin
        ):
            return Response(status_code=403)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self'; style-src 'self' "
            "'unsafe-inline'; img-src 'self' data:; connect-src 'self'; "
            "media-src 'self' blob:; frame-ancestors 'none'; "
            "base-uri 'none'; form-action 'self'"
        )
        response.headers["Permissions-Policy"] = "microphone=(self), camera=()"
        return response


def _sessions(
    app: FastAPI, runtime: CaptureHostRuntime
) -> Callable[[Request], HostSession]:
    """Регистрирует отдельный synthetic login и серверную session dependency."""

    def session(request: Request) -> HostSession:
        current = runtime.store.session(request.cookies.get("remnexa_host", ""))
        if current is None:
            raise HTTPException(401, "Host session expired; sign in again")
        if (
            request.method not in {"GET", "HEAD"}
            and request.headers.get("x-csrf-token") != current.csrf
        ):
            raise HTTPException(403, "Host CSRF check failed")
        return current

    @app.get("/api/bootstrap")
    def bootstrap(request: Request) -> dict[str, object]:
        current = runtime.store.session(request.cookies.get("remnexa_host", ""))
        return {
            "demo_identity_switch": True,
            "members": {
                key: member.display for key, member in runtime.config.members.items()
            },
            "session": current.model_dump(mode="json") if current else None,
        }

    @app.post("/api/session")
    def login(payload: DemoLogin, request: Request, response: Response) -> HostSession:
        if payload.member not in runtime.config.members:
            raise HTTPException(403, "Unknown demo member")
        runtime.store.revoke(request.cookies.get("remnexa_host", ""))
        token, current = runtime.store.open_session(payload.member)
        response.set_cookie(
            "remnexa_host",
            token,
            httponly=True,
            samesite="strict",
            max_age=1800,
            path="/",
        )
        return current

    @app.delete("/api/session")
    def logout(
        request: Request,
        response: Response,
        current: Annotated[HostSession, Depends(session)],
    ) -> dict[str, str]:
        runtime.store.revoke(request.cookies.get("remnexa_host", ""))
        response.delete_cookie("remnexa_host", path="/")
        return {"status": "revoked", "epoch": current.epoch}

    return session


def _tasks(
    app: FastAPI, runtime: CaptureHostRuntime, session: Callable[[Request], HostSession]
) -> None:
    """Регистрирует host task commands и scoped capture."""

    @app.get("/api/tasks")
    def tasks(
        current: Annotated[HostSession, Depends(session)],
    ) -> tuple[HostTask, ...]:
        with runtime.store.session_guard(current):
            return runtime.store.tasks()

    @app.post("/api/tasks/{identifier}")
    def change(
        identifier: HostId,
        command: TaskChange,
        current: Annotated[HostSession, Depends(session)],
    ) -> HostMutation:
        account = runtime.config.members[current.member].account_id
        return runtime.store.change(current, account, identifier, command)

    @app.post("/api/extension/capture")
    def extension_capture(
        payload: SessionCapture, current: Annotated[HostSession, Depends(session)]
    ) -> tuple[ActivityReceipt, ...]:
        """Admit the optional producer using the same session and CSRF boundary."""
        return runtime.service.capture_extension(current, payload.epoch, payload.batch)

    @app.post("/api/capture")
    def capture(
        payload: SessionCapture, current: Annotated[HostSession, Depends(session)]
    ) -> tuple[ActivityReceipt, ...]:
        return runtime.service.capture(current, payload.epoch, payload.batch)


def _memory(
    app: FastAPI, runtime: CaptureHostRuntime, session: Callable[[Request], HostSession]
) -> None:
    """Регистрирует текущие read/processing операции через server credentials."""

    @app.post("/api/memory/timeline")
    def timeline(
        query: ActivityQuery, current: Annotated[HostSession, Depends(session)]
    ) -> ActivityPage:
        key = runtime.config.members[current.member].reader_key
        with runtime.store.session_guard(current):
            return runtime.memory(key).page(query)

    @app.get("/api/memory/originals/{identifier}")
    def original(
        identifier: str, current: Annotated[HostSession, Depends(session)]
    ) -> dict[str, object]:
        with runtime.store.session_guard(current):
            entry = runtime.memory(
                runtime.config.members[current.member].reader_key
            ).read(identifier)
        if entry is None:
            raise HTTPException(404, "Evidence unavailable")
        return {
            "entry": entry.model_dump(mode="json"),
            "evidence": entry.evidence.model_dump(),
        }

    @app.post("/api/sync")
    def sync(current: Annotated[HostSession, Depends(session)]) -> dict[str, int]:
        with runtime.store.session_guard(current):
            return runtime.process()
