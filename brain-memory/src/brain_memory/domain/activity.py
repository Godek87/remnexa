"""Закрытые контракты оригинальных действий; полномочия задаёт оператор."""

from __future__ import annotations

import hashlib
import json
from typing import Annotated, Literal, Self

from brain_fabric.domain.context import BrainContext
from pydantic import AwareDatetime, Field, model_validator

from brain_memory.domain.models import EvidenceRef, MemoryModel

type ActivityId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_.:@/-]{1,128}$")]
type StreamId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_.:@-]{1,128}$")]


type ActivityType = Literal[
    "ui.page_viewed",
    "ui.element_activated",
    "ui.form_submitted",
    "ui.field_changed",
    "business.record_updated",
    "business.operation_failed",
    "task.completed",
    "task.reopened",
    "quality.check_recorded",
    "cli.command_finished",
    "desktop.application_observed",
]
type ActivityAction = Literal[
    "activity_ingest",
    "activity_read",
    "activity_identity",
    "activity_process",
    "activity_audit",
    "activity_erase",
]


class ObjectRef(MemoryModel):
    """Ссылка на предметный объект; ID не даёт права доступа."""

    kind: ActivityId
    identifier: ActivityId
    revision: ActivityId | None = None

    @property
    def key(self) -> str:
        """Возвращает однозначный ключ объекта для серверного ACL."""
        return json.dumps([self.kind, self.identifier], separators=(",", ":"))


class ActivityData(MemoryModel):
    """Ограниченные поля действий; файлы и большие оригиналы имеют иной канал."""

    label: str | None = Field(default=None, max_length=512)
    detail: str | None = Field(default=None, max_length=4096)
    route: str | None = Field(default=None, max_length=512, pattern=r"^/[^?#]*$")
    field: str | None = Field(default=None, max_length=64)
    before: str | None = Field(default=None, max_length=1024)
    after: str | None = Field(default=None, max_length=1024)
    exit_code: int | None = Field(default=None, ge=-255, le=255)


class ActivityInput(MemoryModel):
    """Отправленная producer запись; ни person, ни tenant клиент не назначает."""

    event_id: ActivityId
    event_type: ActivityType
    occurred_at: AwareDatetime
    account_id: ActivityId | None = None
    stream_id: StreamId
    sequence: int = Field(ge=1, le=9223372036854775806, strict=True)
    session_id: ActivityId | None = None
    operation_id: ActivityId | None = None
    correlation_id: ActivityId | None = None
    objects: tuple[ObjectRef, ...] = Field(min_length=1, max_length=8)
    data: ActivityData = Field(default_factory=ActivityData)

    @model_validator(mode="after")
    def distinct_objects(self) -> Self:
        """Не допускает неоднозначные повторные ссылки внутри события."""
        if len({item.key for item in self.objects}) != len(self.objects):
            raise ValueError("duplicate object")
        if len(self.model_dump_json().encode()) > 24000:
            raise ValueError("activity input exceeds 24000 UTF-8 bytes")
        return self

    @property
    def fingerprint(self) -> str:
        """Хеширует нормализованный вход независимо от запроса и retry."""
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


class ActivityBatch(MemoryModel):
    """Весь batch валидируется до записи первого события."""

    events: tuple[ActivityInput, ...] = Field(min_length=1, max_length=100)


class ProducerPolicy(MemoryModel):
    """Доверенные полномочия одного источника в namespace."""

    identifier: StreamId
    origin: Literal["browser", "backend", "cli", "desktop"]
    version: ActivityId
    trusted_host_session: bool = False
    event_types: tuple[ActivityType, ...] = Field(min_length=1, max_length=10)
    fields: tuple[
        Literal["label", "detail", "route", "field", "before", "after", "exit_code"],
        ...,
    ] = ()
    first_sequence: int = Field(default=1, ge=1, le=9223372036854775806)

    @model_validator(mode="after")
    def authority(self) -> Self:
        """Браузер не подтверждает commit; CLI подтверждает лишь завершение команды."""
        allowed: set[str] = set(self.event_types)
        if self.origin == "browser" and not allowed <= {
            "ui.page_viewed",
            "ui.element_activated",
            "ui.form_submitted",
            "ui.field_changed",
        }:
            raise ValueError("browser cannot certify business results")
        if self.origin == "cli" and not allowed <= {"cli.command_finished"}:
            raise ValueError("CLI command result is not a business commit")
        if self.origin == "desktop" and allowed != {"desktop.application_observed"}:
            raise ValueError("desktop observation is not a business result")
        return self


class ActivityVisibility(MemoryModel):
    """Явный серверный фильтр по людям и всем объектам события."""

    all_persons: bool = False
    person_ids: tuple[ActivityId, ...] = Field(default=(), max_length=100)
    all_objects: bool = False
    objects: tuple[ObjectRef, ...] = Field(default=(), max_length=100)


class ActivityBinding(MemoryModel):
    """Независимые read scope и producer policy для ключа/namespace."""

    producer: ProducerPolicy | None = None
    visibility: ActivityVisibility = Field(default_factory=ActivityVisibility)


class IdentityLink(MemoryModel):
    """Версия операторского соответствия учётной записи человеку."""

    producer: StreamId
    account_id: ActivityId
    version: int = Field(ge=1, le=2147483647, strict=True)
    person_id: ActivityId | None
    valid_from: AwareDatetime
    valid_until: AwareDatetime | None = None
    basis: Literal["operator_directory"] = "operator_directory"

    @model_validator(mode="after")
    def period(self) -> Self:
        """Проверяет полуоткрытый период, не выводя личность из адреса почты."""
        if self.valid_until is not None and self.valid_until <= self.valid_from:
            raise ValueError("invalid identity period")
        return self


class ActivityEntry(MemoryModel):
    """Сохранённый оригинал, его атрибуция и знание на момент приёма."""

    identifier: ActivityId
    ordinal: int = Field(ge=1)
    producer: StreamId
    policy_version: ActivityId
    authority: Literal[
        "browser_observation", "backend_report", "cli_report", "desktop_observation"
    ]
    person_id: ActivityId | None = None
    identity_version: int | None = None
    payload: ActivityInput
    context: BrainContext
    observed_at: AwareDatetime

    @property
    def evidence(self) -> EvidenceRef:
        """Связывает ссылку с полными неизменяемыми bytes оригинала."""
        return EvidenceRef(
            source="remnexa-activity",
            ref=self.identifier,
            revision="1",
            sha256=hashlib.sha256(self.model_dump_json().encode()).hexdigest(),
        )


class ActivityOriginal(MemoryModel):
    """Оригинал и готовая ссылка для независимой проверки через HTTP."""

    entry: ActivityEntry
    evidence: EvidenceRef


class ActivityReceipt(MemoryModel):
    """Квитанция приёма; accepted не означает обработанную проекцию."""

    event_id: ActivityId
    status: Literal["accepted", "duplicate", "rejected", "retryable"]
    identifier: ActivityId | None = None
    ordinal: int | None = None
    error: str | None = None


class ActivityQuery(MemoryModel):
    """Временной запрос с закреплёнными параметрами и непрозрачным cursor."""

    start: AwareDatetime
    end: AwareDatetime
    known_at: AwareDatetime
    person_id: ActivityId | None = None
    object: ObjectRef | None = None
    limit: int = Field(default=50, ge=1, le=100, strict=True)
    cursor: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def period(self) -> Self:
        """Проверяет период без ограничения длительности всей истории."""
        if self.end <= self.start:
            raise ValueError("end must follow start")
        return self

    @property
    def fingerprint(self) -> str:
        """Привязывает cursor к фильтрам; размер страницы тоже неизменяем."""
        text = self.model_dump_json(exclude={"cursor"})
        return hashlib.sha256(text.encode()).hexdigest()


class ActivityPage(MemoryModel):
    """Ограниченная страница стабильного прохода по принятым оригиналам."""

    entries: tuple[ActivityEntry, ...]
    watermark: int
    next_cursor: str | None = None
    external_coverage: Literal["unknown"] = "unknown"


class SequenceGap(MemoryModel):
    """Непринятый диапазон sequence, включая обе границы."""

    first: int
    last: int


class ActivityCoverage(MemoryModel):
    """Покрытие принятого stream; не подтверждает полноту внешних действий."""

    producer: StreamId
    stream_id: StreamId
    first_expected: int | None
    highest_received: int | None
    receipts: int
    erased: int
    projected: int
    unpublished: int
    gaps: tuple[SequenceGap, ...]
    gaps_truncated: bool
    external_coverage: Literal["unknown"] = "unknown"


class ActivityCheckpoint(MemoryModel):
    """Серверное состояние cursor, связанное с запросом, caller и ACL."""

    watermark: int
    after_time: AwareDatetime
    after_id: str
    query_hash: str
    visibility_hash: str
    actor: str
    expires_at: AwareDatetime
