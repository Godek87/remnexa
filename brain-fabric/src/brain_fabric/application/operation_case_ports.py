"""Порты и транзакционный envelope OperationCase; драйверы вне слоя."""

import hashlib
import json
from typing import TYPE_CHECKING, Protocol

from pydantic import BaseModel, ConfigDict, Field, model_validator

from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.operation_case import (
    CaseCursor,
    CaseDetails,
    CaseEntry,
    CaseHistoryPage,
    CaseName,
    CasePage,
    CaseSection,
    CaseState,
    OperationCase,
)

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope


class CaseCommand(BaseModel):
    """Явная команда: ровно один вид изменения и ожидаемая revision."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    id: CaseName
    case_id: CaseName
    expected_version: int = Field(ge=0, le=2147483646)
    details: CaseDetails | None = None
    next_state: CaseState | None = None
    entry: CaseEntry | None = None

    @model_validator(mode="after")
    def validate_operation(self) -> CaseCommand:
        """Нулевая revision создаёт кейс; остальные меняют один аспект."""
        supplied = sum(
            value is not None for value in (self.details, self.next_state, self.entry)
        )
        if supplied != 1 or (self.expected_version == 0 and self.details is None):
            raise ValueError("команда должна задавать ровно одно допустимое изменение")
        if len(self.model_dump_json().encode("utf-8")) > 1048576:
            raise ValueError("команда превышает 1 MiB")
        return self

    def fingerprint(self) -> str:
        """Закрепляет семантический payload, исключая изменяемый trace контекст."""
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


class CaseCommit(BaseModel):
    """Один атомарный write set состояния, истории, аудита и outbox."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    command: CaseCommand
    case: OperationCase
    audit: AuditRecord
    event: BrainEvent

    @model_validator(mode="after")
    def validate_binding(self) -> CaseCommit:
        """Отвергает несовместимый tenant/case/revision/context envelope."""
        case = self.case
        if case.id != self.command.case_id:
            raise ValueError("case id не соответствует команде")
        if case.version != self.command.expected_version + 1:
            raise ValueError("revision не соответствует команде")
        if self.audit.context != case.context or self.event.context != case.context:
            raise ValueError("контекст envelope не соответствует кейсу")
        if self.audit.object_id != case.id or self.event.subject.id != case.id:
            raise ValueError("предмет envelope не соответствует кейсу")
        if self.audit.actor != case.context.actor or self.audit.result != "success":
            raise ValueError("audit actor/result не соответствует успешной мутации")
        if self.audit.object_type != "operation_case":
            raise ValueError("неверный тип объекта аудита")
        if self.audit.after is None or self.audit.after.get("case") != case.model_dump(
            mode="json"
        ):
            raise ValueError("audit after не соответствует снимку кейса")
        self._validate_event()
        return self

    def _validate_event(self) -> None:
        """Проверяет тип, предмет и payload события отдельно от аудита."""
        case = self.case
        if self.event.type != "operation_case.changed" or self.event.version != 1:
            raise ValueError("неверный тип/version события")
        if (
            self.event.subject.type != "operation_case"
            or self.event.provenance != case.provenance
        ):
            raise ValueError("event subject/provenance не соответствует кейсу")
        expected_payload: dict[str, object] = {
            "case_id": case.id,
            "revision": case.version,
            "state": case.state,
            "command_id": self.command.id,
        }
        if self.event.payload != expected_payload:
            raise ValueError("event payload не соответствует команде/revision")


class OperationCaseStore(Protocol):
    """Scoped хранилище с CAS и durable receipt; commit атомарен с audit/outbox."""

    def get(self, scope: TenantScope | None, case_id: str) -> OperationCase | None:
        """Чужой/отсутствующий case возвращает None, без scope — fault."""
        ...

    def receipt(
        self, scope: TenantScope | None, actor: str, command: CaseCommand
    ) -> OperationCase | None:
        """Возвращает исторический результат; другой fingerprint — conflict."""
        ...

    def commit(self, scope: TenantScope | None, change: CaseCommit) -> OperationCase:
        """Сверяет revision, атомарно фиксирует write set либо весь отказ."""
        ...

    def denied(self, scope: TenantScope | None, record: AuditRecord) -> None:
        """Записывает безопасный append-only аудит отказа без чужих данных."""
        ...

    def list_cases(
        self, scope: TenantScope | None, cursor: CaseCursor | None, limit: int
    ) -> CasePage:
        """Возвращает страницу фиксированного набора по created_at/id."""
        ...

    def history(
        self,
        scope: TenantScope | None,
        case_id: str,
        section: CaseSection,
        after_version: int,
        limit: int,
    ) -> CaseHistoryPage:
        """Читает append-only раздел в порядке revision."""
        ...

    def audit(
        self, scope: TenantScope | None, case_id: str, after_id: str, limit: int
    ) -> tuple[AuditRecord, ...]:
        """Читает страницу неизменяемой истории, включая Workflow переходы."""
        ...
