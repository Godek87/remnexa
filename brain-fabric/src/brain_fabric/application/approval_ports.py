"""Аддитивные команды и scoped transactional порт очереди согласований."""

import hashlib
import json
from typing import TYPE_CHECKING, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from brain_fabric.domain.action import ActionReference, canonical_json
from brain_fabric.domain.approval import ApprovalCursor, ApprovalPage, ApprovalRequest
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.operation_case import CaseName

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

type ApprovalOperation = Literal["APPROVE", "REJECT", "REVOKE", "EXPIRE"]


class ApprovalSubmission(BaseModel):
    """Запрос клиента без готового digest, policy, цепочки и autonomy override."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    id: CaseName
    request_id: CaseName
    case_id: CaseName
    action: ActionReference
    input: dict[str, JsonValue]

    @model_validator(mode="after")
    def validate_input_bound(self) -> ApprovalSubmission:
        """Проверяет только JSON bound; schema проверяет канонический CH-028."""
        ActionReference.model_validate(self.action.model_dump())
        canonical_json(self.input)
        return self

    def fingerprint(self) -> str:
        """Сохраняет fingerprint входа, не доверяя клиентскому готовому digest."""
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(encoded.encode()).hexdigest()


class ApprovalCommand(BaseModel):
    """Одна команда решения/отзыва/истечения с CAS и причиной."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    id: CaseName
    request_id: CaseName
    expected_revision: int = Field(ge=1, le=2147483646)
    operation: ApprovalOperation
    reason: str = Field(min_length=1, max_length=2000, pattern=r"^[^\x00]+$")

    def fingerprint(self) -> str:
        """Фиксирует неизменяемый payload команды без trace metadata."""
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(encoded.encode()).hexdigest()


class ApprovalCommit(BaseModel):
    """Атомарный state/audit/outbox/receipt write set за доверенной границей."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    command_id: CaseName
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    expected_revision: int = Field(ge=0)
    request: ApprovalRequest
    before: ApprovalRequest | None
    audit: AuditRecord
    event: BrainEvent

    @model_validator(mode="after")
    def validate_binding(self) -> ApprovalCommit:
        """Сверяет revision, неизменяемое основание и контексты записей."""
        request = self.request
        if request.revision != self.expected_revision + 1:
            raise ValueError("revision не соответствует CAS")
        if self.expected_revision == 0 and self.before is not None:
            raise ValueError("создание не имеет before")
        if self.expected_revision > 0:
            self._validate_previous()
        if (
            self.audit.context != request.context
            or self.event.context != request.context
        ):
            raise ValueError("контексты envelope не совпадают")
        if self.audit.actor != request.context.actor or self.audit.result != "success":
            raise ValueError("неверный audit actor/result")
        if (
            self.audit.object_type != "approval_request"
            or self.audit.object_id != request.id
        ):
            raise ValueError("неверный предмет аудита")
        if self.audit.after is None or json.dumps(
            self.audit.after.get("request"), sort_keys=True
        ) != json.dumps(request.model_dump(mode="json"), sort_keys=True):
            raise ValueError("audit after не соответствует состоянию")
        self._validate_audit_snapshot()
        self._validate_event()
        self._validate_transition_event()
        return self

    def _validate_audit_snapshot(self) -> None:
        """Audit before/provenance/reason относятся к тому же write set."""
        expected_before = self.before.model_dump(mode="json") if self.before else None
        if json.dumps(self.audit.before, sort_keys=True) != json.dumps(
            expected_before, sort_keys=True
        ):
            raise ValueError("audit before не соответствует предыдущему снимку")
        after = self.audit.after
        if after is None or after.get(
            "provenance"
        ) != self.request.provenance.model_dump(mode="json"):
            raise ValueError("audit provenance не соответствует запросу")
        reason = after.get("reason")
        if (
            not isinstance(reason, str)
            or not 1 <= len(reason) <= 2000
            or "\x00" in reason
        ):
            raise ValueError("audit reason должен содержать 1..2000 символов без NUL")
        if self.audit.recorded_at != self.request.updated_at:
            raise ValueError("время аудита не соответствует мутации")

    def _validate_previous(self) -> None:
        """Основание согласования и предыдущая цепочка не переписываются."""
        before = self.before
        after = self.request
        if before is None or before.revision != self.expected_revision:
            raise ValueError("неверная предыдущая revision")
        immutable = (
            "id",
            "tenant_id",
            "case_id",
            "requester",
            "definition",
            "canonical_input",
            "input_digest",
            "policy",
            "created_at",
            "expires_at",
        )
        before_json = before.model_dump(mode="json")
        after_json = after.model_dump(mode="json")
        if any(
            json.dumps(before_json[field], sort_keys=True)
            != json.dumps(after_json[field], sort_keys=True)
            for field in immutable
        ):
            raise ValueError("основание approval нельзя переписать")
        if after.decisions[: len(before.decisions)] != before.decisions:
            raise ValueError("предыдущие решения immutable")
        if before.state not in ("PENDING", "APPROVED"):
            raise ValueError("терминальное состояние неизменяемо")

    def _validate_event(self) -> None:
        """Проверяет известный тип, subject, revision и provenance события."""
        request = self.request
        if (
            self.event.type
            not in (
                "approval.requested",
                "approval.decided",
                "approval.revoked",
                "approval.expired",
            )
            or self.event.version != 1
        ):
            raise ValueError("неизвестное событие согласования")
        if (
            self.event.subject.type != "approval_request"
            or self.event.subject.id != request.id
        ):
            raise ValueError("неверный subject события")
        if self.event.provenance != request.provenance:
            raise ValueError("event provenance не совпадает")
        expected: dict[str, object] = {
            "request_id": request.id,
            "case_id": request.case_id,
            "revision": request.revision,
            "state": request.state,
        }
        if json.dumps(self.event.payload, sort_keys=True) != json.dumps(
            expected, sort_keys=True
        ):
            raise ValueError("event payload не соответствует revision")

    def _validate_transition_event(self) -> None:
        """Тип события и delta решений обязаны соответствовать переходу."""
        request = self.request
        before = self.before
        if before is None:
            if (
                request.state != "PENDING"
                or request.decisions
                or request.context.actor != request.requester
            ):
                raise ValueError("создание требует пустой PENDING от requester")
            expected_type = "approval.requested"
        elif request.state in ("REVOKED", "EXPIRED"):
            if request.decisions != before.decisions:
                raise ValueError("отзыв/expiry не добавляют решений")
            expected_type = (
                "approval.revoked" if request.state == "REVOKED" else "approval.expired"
            )
        else:
            if (
                before.state != "PENDING"
                or len(request.decisions) != len(before.decisions) + 1
            ):
                raise ValueError("решение требует ровно одного нового шага")
            if request.decisions[-1].actor != request.context.actor:
                raise ValueError("новое решение принадлежит другому actor")
            expected_type = "approval.decided"
        if self.event.type != expected_type:
            raise ValueError("тип события не соответствует переходу")


class ApprovalStore(Protocol):
    """Durable tenant очередь; ни один метод не исполняет бизнес-действие."""

    def get(self, scope: TenantScope | None, request_id: str) -> ApprovalRequest | None:
        """Возвращает только запрос своего tenant, чужой — None."""
        ...

    def receipt(
        self, scope: TenantScope | None, actor: str, command_id: str, fingerprint: str
    ) -> ApprovalRequest | None:
        """Исторический результат команды; иной fingerprint — conflict."""
        ...

    def commit(
        self, scope: TenantScope | None, change: ApprovalCommit
    ) -> ApprovalRequest:
        """CAS/state/audit/outbox/receipt коммитятся атомарно."""
        ...

    def denied(self, scope: TenantScope | None, audit: AuditRecord) -> None:
        """Дописывает safe denied audit без чужого payload."""
        ...

    def list_requests(
        self, scope: TenantScope | None, cursor: ApprovalCursor | None, limit: int
    ) -> ApprovalPage:
        """Читает bounded страницу durable очереди по created_at/id."""
        ...

    def audit(
        self, scope: TenantScope | None, request_id: str, after_id: str, limit: int
    ) -> tuple[AuditRecord, ...]:
        """Читает append-only историю своего tenant с cursor."""
        ...
