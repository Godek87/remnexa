"""Explicit personal message capture through trusted reference-host sessions."""

# ruff: noqa: TC001, TC003 -- FastAPI evaluates these dependency annotations.

import hashlib
from collections.abc import Callable
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Path, Request
from pydantic import AwareDatetime, Field

from brain_memory.domain.activity import ObjectRef
from brain_memory.domain.capture_host import HostSession
from brain_memory.domain.content import MessageInput, MessageOriginal
from brain_memory.domain.models import EvidenceRef, MemoryModel
from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime


class SubmittedMessage(MemoryModel):
    """Explicit submitted content, without a caller-supplied author or scope."""

    epoch: str = Field(pattern=r"^[0-9a-f]{32}$")
    revision: int = Field(ge=1, le=2147483647, strict=True)
    sent_at: AwareDatetime
    edited_at: AwareDatetime | None = None
    text: str = Field(min_length=1, max_length=12000)


type MessageId = Annotated[str, Path(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]


def register_host_content(
    app: FastAPI, runtime: CaptureHostRuntime, session: Callable[[Request], HostSession]
) -> None:
    """Use existing host session, CSRF and Memory ports, never browser credentials."""

    def identifier(current: HostSession, local_id: str) -> str:
        prefix = hashlib.sha256(current.member.encode()).hexdigest()[:16]
        return prefix + "-" + local_id

    @app.put("/api/messages/{local_id}")
    def submit(
        local_id: MessageId,
        payload: SubmittedMessage,
        current: Annotated[HostSession, Depends(session)],
    ) -> dict[str, MessageOriginal | EvidenceRef]:
        if payload.epoch != current.epoch:
            raise HTTPException(403, "Message belongs to a previous host session")
        member = runtime.config.members[current.member]
        conversation = "notes-" + current.member
        original = MessageInput(
            conversation_id=conversation,
            thread_id="personal-notes",
            revision=payload.revision,
            actor_kind="human",
            author=member.account_id,
            participants=(member.account_id,),
            sent_at=payload.sent_at,
            edited_at=payload.edited_at,
            text=payload.text,
            objects=(ObjectRef(kind="conversation", identifier=conversation),),
        )
        with runtime.store.session_guard(current):
            memory = runtime.memory_runtime.content(runtime.access(member.reader_key))
            result = memory.message(identifier(current, local_id), original)
        return {"original": result, "evidence": result.evidence}

    @app.get("/api/messages/{local_id}/revisions/{revision}")
    def read(
        local_id: MessageId,
        revision: Annotated[int, Path(ge=1, le=2147483647)],
        current: Annotated[HostSession, Depends(session)],
    ) -> dict[str, MessageOriginal | EvidenceRef]:
        member = runtime.config.members[current.member]
        with runtime.store.session_guard(current):
            memory = runtime.memory_runtime.content(runtime.access(member.reader_key))
            result = memory.read_message(identifier(current, local_id), revision)
        return {"original": result, "evidence": result.evidence}
