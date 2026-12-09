"""Ограниченный ASGI ввод и диагностика без содержимого запросов."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import TYPE_CHECKING
from uuid import uuid4

from starlette.responses import JSONResponse

from brain_memory.interfaces.errors import envelope

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Message, Receive, Scope, Send

LOG = logging.getLogger("remnexa.requests")
MAX_BODY = 131072


class BoundedTransport:
    """Ограничивает bytes до JSON parser, параллелизм и время получения тела."""

    def __init__(self, app: ASGIApp, concurrency: int = 8) -> None:
        """Фиксирует бюджет одного процесса; многопроцессный SaaS не заявлен."""
        self.app = app
        self._slots = asyncio.Semaphore(concurrency)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Передаёт только ограниченный ввод; журналирует статус и latency."""
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_id = uuid4().hex
        scope.setdefault("state", {})["request_id"] = request_id
        started = time.monotonic()
        status = 500

        async def safe_send(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message.setdefault("headers", []).extend(
                    [
                        (b"x-request-id", request_id.encode()),
                        (b"cache-control", b"no-store"),
                        (b"x-content-type-options", b"nosniff"),
                    ]
                )
            await send(message)

        try:
            if self._slots.locked():
                await JSONResponse(envelope("busy")[1], status_code=503)(
                    scope, receive, safe_send
                )
                return
            async with self._slots:
                await self._bounded(scope, receive, safe_send)
        finally:
            LOG.info(
                json.dumps(
                    {
                        "request_id": request_id,
                        "status": status,
                        "duration_ms": round((time.monotonic() - started) * 1000, 2),
                    }
                )
            )

    async def _bounded(self, scope: Scope, receive: Receive, send: Send) -> None:
        chunks: list[bytes] = []
        size = 0
        try:
            async with asyncio.timeout(10):
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    chunk = message.get("body", b"")
                    size += len(chunk)
                    if size > MAX_BODY:
                        await JSONResponse(
                            envelope("body_too_large")[1], status_code=413
                        )(scope, receive, send)
                        return
                    chunks.append(chunk)
                    if not message.get("more_body", False):
                        break
        except TimeoutError:
            await JSONResponse(envelope("request_timeout")[1], status_code=408)(
                scope, receive, send
            )
            return
        delivered = False

        async def bounded_receive() -> Message:
            nonlocal delivered
            if delivered:
                return await receive()
            delivered = True
            return {
                "type": "http.request",
                "body": b"".join(chunks),
                "more_body": False,
            }

        await self.app(scope, bounded_receive, send)
