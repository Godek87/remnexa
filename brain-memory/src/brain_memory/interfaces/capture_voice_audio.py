"""Current-session original playback with bounded byte ranges and no public URLs."""

# ruff: noqa: TC001, TC003 -- FastAPI resolves dependency annotations.

import re
from collections.abc import Callable, Iterator
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Path, Request, Response
from starlette.responses import StreamingResponse

from brain_memory.domain.capture_host import HostSession
from brain_memory.domain.content import CHUNK_BYTES
from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime


def register_voice_audio(
    app: FastAPI,
    runtime: CaptureHostRuntime,
    session: Callable[[Request], HostSession],
    identifier: Callable[[HostSession, str], str],
) -> None:
    """Authorize metadata and each source chunk against current permissions."""

    @app.get("/api/voice/{local_id}/audio")
    def audio(
        local_id: Annotated[str, Path(pattern=r"^[a-zA-Z0-9_-]{1,64}$")],
        request: Request,
        current: Annotated[HostSession, Depends(session)],
    ) -> Response:
        key = runtime.config.members[current.member].reader_key
        source_id = identifier(current, local_id)
        memory = runtime.memory_runtime.content(runtime.access(key))
        with runtime.store.session_guard(current):
            original = memory.status(source_id)
        if original.state != "ready" or original.manifest.media_type not in {
            "audio/wav",
            "audio/mpeg",
            "audio/webm",
        }:
            raise HTTPException(409, "Complete supported audio original required")
        size = original.manifest.size
        header = request.headers.get("range")
        start, end = 0, size - 1
        headers = {"Accept-Ranges": "bytes", "Cache-Control": "no-store"}
        status = 200
        if header:
            match = re.fullmatch(r"bytes=([0-9]{0,12})-([0-9]{0,12})", header)
            if match is None or not any(match.groups()):
                return Response(
                    status_code=416, headers={"Content-Range": f"bytes */{size}"}
                )
            left, right = match.groups()
            if left:
                start = int(left)
                end = min(int(right), size - 1) if right else size - 1
            else:
                start = max(0, size - int(right))
            if start > end or start >= size:
                return Response(
                    status_code=416, headers={"Content-Range": f"bytes */{size}"}
                )
            end = min(end, start + 1048576 - 1)
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
            status = 206
        headers["Content-Length"] = str(end - start + 1)

        def chunks() -> Iterator[bytes]:
            for index in range(start // CHUNK_BYTES, end // CHUNK_BYTES + 1):
                with runtime.store.session_guard(current):
                    raw = memory.chunk(source_id, index)
                offset = index * CHUNK_BYTES
                yield raw[max(0, start - offset) : min(len(raw), end - offset + 1)]

        return StreamingResponse(
            chunks(),
            status_code=status,
            headers=headers,
            media_type=original.manifest.media_type,
        )
