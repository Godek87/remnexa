"""Durable согласование точного действия: история не является разрешением."""

from typing import Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    model_validator,
)

from brain_fabric.domain.action import (
    ActionDefinition,
    ActionReference,
    canonical_json,
    input_digest,
)
from brain_fabric.domain.approval_policy import ApprovalPolicy
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.operation_case import CaseName
from brain_fabric.domain.provenance import BrainProvenance

type ApprovalState = Literal["PENDING", "APPROVED", "REJECTED", "REVOKED", "EXPIRED"]
type ApprovalChoice = Literal["APPROVE", "REJECT"]


class ApprovalDecision(BaseModel):
    """Неизменяемый результат одного шага с actor, причиной и временем."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    step: int = Field(ge=0, le=15)
    actor: CaseName
    choice: ApprovalChoice
    reason: str = Field(min_length=1, max_length=2000, pattern=r"^[^\x00]+$")
    decided_at: AwareDatetime


class ApprovalRequest(BaseModel):
    """Сохранённое состояние запроса; APPROVED требует отдельной validity проверки.

    Definition/input/policy неизменны после создания. Вложенный JSON —
    транспортное значение; инфраструктура хранит собственный сериализованный
    снимок. Исторический receipt не является актуальным разрешением.
    """

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    id: CaseName
    tenant_id: CaseName
    case_id: CaseName
    requester: CaseName
    definition: ActionDefinition
    canonical_input: str = Field(min_length=2, max_length=65536)
    input_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    policy: ApprovalPolicy
    state: ApprovalState = "PENDING"
    revision: int = Field(ge=1, le=2147483647)
    decisions: tuple[ApprovalDecision, ...] = Field(default=(), max_length=16)
    created_at: AwareDatetime
    updated_at: AwareDatetime
    expires_at: AwareDatetime
    context: BrainContext
    provenance: BrainProvenance

    @model_validator(mode="after")
    def validate_binding(self) -> ApprovalRequest:
        """Проверяет tenant/case, canonical input digest и временные границы."""
        if (
            self.definition.tenant_id != self.tenant_id
            or self.context.tenant_id != self.tenant_id
        ):
            raise ValueError("несогласованный tenant")
        if self.context.case_id != self.case_id:
            raise ValueError("контекст не связан с case")
        ActionDefinition.model_validate(self.definition.model_dump())
        payload = TypeAdapter(dict[str, JsonValue]).validate_json(self.canonical_input)
        if canonical_json(payload) != self.canonical_input:
            raise ValueError("input не канонический")
        if input_digest(self.canonical_input) != self.input_digest:
            raise ValueError("input digest не соответствует input")
        if self.updated_at < self.created_at or self.expires_at <= self.created_at:
            raise ValueError("неверные временные границы")
        if (
            self.expires_at - self.created_at
        ).total_seconds() != self.policy.ttl_seconds:
            raise ValueError("expires_at не соответствует policy TTL")
        self._validate_decisions()
        return self

    def _validate_decisions(self) -> None:
        """Проверяет упорядоченность, субъектов и достижимость состояния."""
        steps = self.policy.steps
        if self.requester in {step.principal_id for step in steps}:
            raise ValueError("self approval запрещён")
        if len(self.decisions) > len(steps):
            raise ValueError("решений больше, чем шагов")
        previous_time = self.created_at
        for index, decision in enumerate(self.decisions):
            if decision.step != index or decision.actor != steps[index].principal_id:
                raise ValueError("нарушен порядок/actor решения")
            if not previous_time <= decision.decided_at < self.expires_at:
                raise ValueError("решение вне срока или не по времени")
            if index < len(self.decisions) - 1 and decision.choice != "APPROVE":
                raise ValueError("решение после reject запрещено")
            previous_time = decision.decided_at
        self._validate_state()

    def _validate_state(self) -> None:
        """Запрещает неподтверждённый APPROVED и повторное открытие reject."""
        rejected = bool(self.decisions and self.decisions[-1].choice == "REJECT")
        complete = len(self.decisions) == len(self.policy.steps)
        if self.state == "APPROVED" and (not complete or rejected):
            raise ValueError("APPROVED требует всех approve")
        if self.state == "PENDING" and (complete or rejected):
            raise ValueError("PENDING не может содержать завершённую цепочку")
        if (self.state == "REJECTED") != rejected:
            raise ValueError("reject должен оставаться терминальным")
        if self.state == "EXPIRED" and self.updated_at < self.expires_at:
            raise ValueError("EXPIRED до срока запрещён")
        if self.decisions and self.updated_at < self.decisions[-1].decided_at:
            raise ValueError("updated_at предшествует решению")


class ApprovalBinding(BaseModel):
    """Точный предполагаемый эффект для read-only проверки действительности."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    case_id: CaseName
    requester: CaseName
    action: ActionReference
    input_digest: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def validate_reference(self) -> ApprovalBinding:
        """Перепроверяет исходные типы вложенной ссылки до сериализации."""
        ActionReference.model_validate(self.action.model_dump())
        return self


class ApprovalValidity(BaseModel):
    """Решение на checked_at, не transferable token для последующего эффекта."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    request_id: CaseName
    valid: bool
    reason: str
    checked_at: AwareDatetime
    revision: int = Field(ge=1)


class ApprovalCursor(BaseModel):
    """Ключ страницы фиксированного набора запросов."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    created_at: AwareDatetime
    id: CaseName


class ApprovalPage(BaseModel):
    """Ограниченная страница очереди; чтение не утверждает validity."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    items: tuple[ApprovalRequest, ...]
    next_cursor: ApprovalCursor | None = None
