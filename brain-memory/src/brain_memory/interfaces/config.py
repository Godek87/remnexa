"""Проверяемая конфигурация оператора; вход HTTP не задаёт полномочия."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Literal, Self

from pydantic import Field, model_validator

from brain_memory.domain.activity import ActivityAction, ActivityBinding
from brain_memory.domain.content import ContentAction, ContentBinding
from brain_memory.domain.models import MemoryModel, MemoryNamespace
from brain_memory.infrastructure.local_model import LocalModelConfig
from brain_memory.infrastructure.speech_process import LocalSpeechConfig

if TYPE_CHECKING:
    from pathlib import Path

type Alias = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
type Action = Literal["read", "write", "forget"] | ActivityAction | ContentAction


class KeyGrant(MemoryModel):
    """Привязка публичного ID ключа к точным namespace и действиям."""

    credential_ref: Alias
    grants: dict[Alias, tuple[Action, ...]]
    can_export: bool = False
    content: dict[Alias, ContentBinding] = Field(default_factory=dict)
    activity: dict[Alias, ActivityBinding] = Field(default_factory=dict)


class ServerConfig(MemoryModel):
    """Серверная схема v1, содержащая ссылки на секреты вместо значений."""

    schema_version: Literal[1] = 1
    database_ref: Alias = "database"
    namespaces: dict[Alias, MemoryNamespace] = Field(min_length=1, max_length=100)
    keys: dict[Alias, KeyGrant] = Field(min_length=1, max_length=100)
    requests_per_minute: int = Field(default=120, ge=1, le=10000)
    local_model: LocalModelConfig | None = None
    local_speech: LocalSpeechConfig | None = None
    transport_schema: str = Field(
        default="remnexa_event_transport", pattern=r"^[a-z][a-z0-9_]{0,62}$"
    )
    concurrency: int = Field(default=8, ge=1, le=32)

    @model_validator(mode="after")
    def check_grants(self) -> Self:
        """Исключает несуществующие alias и неоднозначные области/секреты."""
        if len({ns.key for ns in self.namespaces.values()}) != len(self.namespaces):
            raise ValueError("namespace aliases must be unique")
        refs = [key.credential_ref for key in self.keys.values()]
        if len(set(refs)) != len(refs) or self.database_ref in refs:
            raise ValueError("credential references must be distinct")
        producers: dict[tuple[str, str], str] = {}
        for key in self.keys.values():
            if not key.grants or not set(key.grants) <= self.namespaces.keys():
                raise ValueError("grant references an unknown namespace")
            if not (key.content.keys() | key.activity.keys()) <= key.grants.keys():
                raise ValueError("activity binding requires namespace grant")
            for alias, binding in key.activity.items():
                policy = binding.producer
                if policy is not None:
                    identifier = (alias, policy.identifier)
                    serialized = policy.model_dump_json()
                    if identifier in producers and producers[identifier] != serialized:
                        raise ValueError("producer policies must agree across keys")
                    producers[identifier] = serialized
            if any(not actions for actions in key.grants.values()):
                raise ValueError("grant must contain actions")
        return self


def load_config(path: Path) -> ServerConfig:
    """Читает ограниченный доверенный JSON; ошибка останавливает запуск."""
    with path.open("rb") as stream:
        data = stream.read(262145)
    if len(data) > 262144:
        raise ValueError("configuration exceeds 256 KiB")
    return ServerConfig.model_validate_json(data)
