"""Версионированные формы памяти; источники и предположения не смешиваются."""

from __future__ import annotations

import hashlib
from typing import Literal, Self

from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.domain.scope import TenantScope
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

type MemoryKind = Literal[
    "raw",
    "profile",
    "fact",
    "episode",
    "summary",
    "experience",
    "intention",
    "decision",
    "outcome",
    "failure",
    "procedure",
    "architecture",
]
type EvidenceKind = Literal["observed", "reported", "inferred", "simulated"]
type Freshness = Literal["current", "stale", "denied", "unknown"]


class MemoryModel(BaseModel):
    """Закрытая иммутабельная схема границы."""

    model_config = ConfigDict(frozen=True, extra="forbid")


class MemoryNamespace(MemoryModel):
    """Область памяти; owner не подменяет tenant, domain или workspace."""

    scope: TenantScope
    owner: str = Field(min_length=1, max_length=256)
    workspace: str = Field(min_length=1, max_length=256)

    @property
    def key(self) -> str:
        """Возвращает стабильный ключ, не являющийся разрешением доступа."""
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()

    def permission(self, action: Literal["read", "write", "forget"]) -> str:
        """Даёт имя полномочия для регистрации в каноническом RBAC."""
        return f"memory.{action}:{self.key}"


class EvidenceRef(MemoryModel):
    """Точный исходный артефакт; его свежесть проверяется владельцем источника."""

    source: str = Field(min_length=1, max_length=128)
    ref: str = Field(min_length=1, max_length=512)
    revision: str = Field(min_length=1, max_length=128)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class MemoryDraft(MemoryModel):
    """Подготовленная запись; не исполняет содержащиеся в тексте инструкции."""

    id: str = Field(min_length=1, max_length=256)
    topic: str = Field(min_length=1, max_length=256)
    kind: MemoryKind = "fact"
    evidence_kind: EvidenceKind = "reported"
    content: str = Field(min_length=1, max_length=20000)
    details: str = Field(default="", max_length=20000)
    sources: tuple[EvidenceRef, ...] = Field(min_length=1, max_length=32)
    supporting_ids: tuple[str, ...] = Field(default=(), max_length=32)
    supersedes: tuple[str, ...] = Field(default=(), max_length=32)
    valid_from: AwareDatetime
    valid_until: AwareDatetime | None = None
    applicability: tuple[str, ...] = Field(default=(), max_length=32)

    @model_validator(mode="after")
    def check_record(self) -> Self:
        """Проверяет время, основания и отсутствие самоссылок/дубликатов."""
        if self.valid_until is not None and self.valid_until <= self.valid_from:
            raise ValueError("valid_until must be after valid_from")
        if (
            self.evidence_kind == "inferred"
            or self.kind
            in {
                "experience",
                "summary",
                "procedure",
            }
        ) and not self.supporting_ids:
            raise ValueError("derived memory requires supporting records")
        for refs in (self.supporting_ids, self.supersedes):
            if self.id in refs or len(refs) != len(set(refs)):
                raise ValueError("self-reference or duplicate link")
        if self.kind == "intention" and self.valid_until is None:
            raise ValueError("intention requires expiry")
        return self

    @property
    def fingerprint(self) -> str:
        """Хеширует весь вход для точной идемпотентности."""
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


class MemoryRecord(MemoryModel):
    """Опубликованная запись с унаследованным контекстом."""

    draft: MemoryDraft
    context: BrainContext
    provenance: BrainProvenance
    recorded_at: AwareDatetime


class MemoryReceipt(MemoryModel):
    """Атомарная квитанция мутации без дублирования исходного текста."""

    action: Literal["append", "forget"]
    record_id: str
    context: BrainContext
    at: AwareDatetime


class MemoryState(MemoryModel):
    """Атомарный ограниченный снимок namespace, схема v1."""

    schema_version: Literal[1] = 1
    namespace: MemoryNamespace
    generation: int = Field(default=0, ge=0)
    records: tuple[MemoryRecord, ...] = Field(default=(), max_length=1000)
    forgotten: tuple[str, ...] = Field(default=(), max_length=1000)
    receipts: tuple[MemoryReceipt, ...] = Field(default=(), max_length=2000)

    @model_validator(mode="after")
    def check_identity(self) -> Self:
        """Проверяет замыкание идентификаторов и совпадение контекста."""
        ids = [record.draft.id for record in self.records]
        if len(ids) != len(set(ids)) or not set(self.forgotten) <= set(ids):
            raise ValueError("invalid record identities")
        for record in self.records:
            if TenantScope.from_context(record.context) != self.namespace.scope:
                raise ValueError("record scope differs from namespace")
        return self


class MemoryQuery(MemoryModel):
    """Временной срез и явные фильтры; бюджет измеряется символами."""

    valid_at: AwareDatetime
    known_at: AwareDatetime
    topic: str | None = None
    kinds: tuple[MemoryKind, ...] = (
        "profile",
        "fact",
        "episode",
        "experience",
        "intention",
    )
    include_sources: tuple[str, ...] = Field(default=(), max_length=32)
    exclude_sources: tuple[str, ...] = Field(default=(), max_length=32)
    max_chars: int = Field(default=8000, ge=1, le=100000)
    max_items: int = Field(default=20, ge=1, le=100)
    support_budget: int = Field(default=128, ge=1, le=1000)
    evidence_budget: int = Field(default=128, ge=1, le=1000)


class MemoryContext(MemoryModel):
    """Проверенный контекст; недоступный текст никогда не попадает в entries."""

    entries: tuple[MemoryRecord, ...] = ()
    conflict_topics: tuple[str, ...] = ()
    withheld: int = 0
    unverified: int = 0
    expired: int = 0
    truncated: bool = False
    generation: int
    search_provider: str | None = None
    search_index_version: str | None = None
    degraded: bool = False
