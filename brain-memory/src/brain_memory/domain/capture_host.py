"""Контракты reference host; бизнес-операция отделена от Memory ingestion."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import AwareDatetime, Field

from brain_memory.domain.activity import ActivityInput
from brain_memory.domain.models import MemoryModel

type HostId = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]


class HostMember(MemoryModel):
    """Доверенный участник synthetic demo; production подключает свой login."""

    display: str = Field(min_length=1, max_length=100)
    account_id: HostId
    person_id: HostId
    reader_key: HostId


class HostConfig(MemoryModel):
    """Локальный reference host явно включается, не активируется обычным API."""

    schema_version: Literal[1] = 1
    namespace: HostId
    backend_key: HostId
    browser_key: HostId
    operator_key: HostId
    extension_key: HostId | None = None
    origin: str = Field(pattern=r"^http://127\.0\.0\.1:[0-9]{4,5}$")
    demo_identity_switch: Literal[True]
    members: dict[HostId, HostMember] = Field(min_length=1, max_length=10)


class HostSession(MemoryModel):
    """Серверная сессия; browser получает epoch/CSRF, но не Memory credentials."""

    epoch: str = Field(pattern=r"^[0-9a-f]{32}$")
    member: HostId
    csrf: str = Field(pattern=r"^[0-9a-f]{64}$")
    expires_at: AwareDatetime


class HostTask(MemoryModel):
    """Нормализованный бизнес-объект reference host."""

    identifier: HostId
    title: str = Field(min_length=1, max_length=200)
    state: Literal["open", "in_progress", "completed"] = "open"
    revision: int = Field(default=1, ge=1)
    assignee: HostId


class TaskChange(MemoryModel):
    """Идемпотентная host команда с optimistic revision, без tenant/person."""

    operation_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    revision: int = Field(ge=1, strict=True)
    state: Literal["open", "in_progress", "completed"]


class HostMutation(MemoryModel):
    """Подтверждённый результат host transaction и его стабильный outbox event."""

    task: HostTask
    event: ActivityInput
    memory_delivery: Literal["pending"] = "pending"
    repeated: bool = False
