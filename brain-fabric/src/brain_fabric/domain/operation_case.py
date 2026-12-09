"""OperationCase: ограниченные значения бизнес-кейса CH-034."""

from decimal import Decimal
from typing import Annotated, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.provenance import BrainProvenance

type CaseName = Annotated[
    str, StringConstraints(min_length=1, max_length=128, pattern=r"^[^\x00]+$")
]
type CaseState = Literal["OPEN", "ACTIVE", "COMPLETED", "CANCELLED"]
type CaseSection = Literal["Documents", "Messages", "Decisions", "Outcome"]


class CaseOwner(BaseModel):
    """Ссылка на принципала или команду; сама по себе не выдаёт прав."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    kind: Literal["principal", "team"]
    id: CaseName


class CaseEntity(BaseModel):
    """Непрозрачная ссылка; внешний объект требует своей авторизации."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    type: CaseName
    id: CaseName


class CaseFinancials(BaseModel):
    """Точные неотрицательные суммы одной валюты без FX-конверсии."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    expected_cost: Decimal = Field(ge=0, max_digits=18, decimal_places=4)
    actual_cost: Decimal = Field(ge=0, max_digits=18, decimal_places=4)
    currency: str = Field(pattern=r"^[A-Z]{3}$")


class CaseDeadline(BaseModel):
    """Именованный срок, всегда с часовым поясом."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    name: CaseName
    at: AwareDatetime


class CaseDetails(BaseModel):
    """Overview/Entities/Financials: полная новая редакция полей кейса."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    domain: CaseName
    type: CaseName
    domain_state: CaseName
    priority: Literal["LOW", "NORMAL", "HIGH", "URGENT"] = "NORMAL"
    owner: CaseOwner
    related_entities: tuple[CaseEntity, ...] = Field(default=(), max_length=100)
    financials: CaseFinancials | None = None
    deadlines: tuple[CaseDeadline, ...] = Field(default=(), max_length=32)

    @model_validator(mode="after")
    def unique_references(self) -> CaseDetails:
        """Отклоняет повторные ссылки и неоднозначные имена сроков."""
        refs = [(item.type, item.id) for item in self.related_entities]
        names = [item.name for item in self.deadlines]
        if len(set(refs)) != len(refs) or len(set(names)) != len(names):
            raise ValueError("повторная ссылка или имя срока")
        return self


class CaseEntry(BaseModel):
    """Append-only запись раздела; документы представлены только ссылкой.

    Outcome — отчёт указанного источника, не независимая проверка эффекта.
    Ни текст, ни ссылки не исполняются и не разыменовываются автоматически.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")
    id: CaseName
    section: CaseSection
    text: str = Field(default="", max_length=16000, pattern=r"^[^\x00]*$")
    reference: CaseEntity | None = None
    provenance: BrainProvenance

    @model_validator(mode="after")
    def validate_content(self) -> CaseEntry:
        """Требует содержимое и ограничивает сериализованную запись 64 KiB."""
        if not self.text and self.reference is None:
            raise ValueError("запись должна содержать текст или ссылку")
        if self.section == "Documents" and self.reference is None:
            raise ValueError("документ требует artifact reference")
        if len(self.model_dump_json().encode("utf-8")) > 65536:
            raise ValueError("запись превышает 64 KiB")
        return self


class OperationCase(BaseModel):
    """Durable снимок кейса; разделы, Workflow и Audit читаются отдельно."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    tenant_id: CaseName
    id: CaseName
    version: int = Field(ge=1, le=2147483647)
    state: CaseState = "OPEN"
    details: CaseDetails
    created_at: AwareDatetime
    updated_at: AwareDatetime
    context: BrainContext
    provenance: BrainProvenance

    @model_validator(mode="after")
    def validate_identity(self) -> OperationCase:
        """Контекст обязан описывать тот же tenant/case и момент времени."""
        if self.context.tenant_id != self.tenant_id or self.context.case_id != self.id:
            raise ValueError("контекст не соответствует tenant/case")
        if self.updated_at < self.created_at:
            raise ValueError("updated_at предшествует created_at")
        return self


class CaseCursor(BaseModel):
    """Стабильный ключ страницы фиксированного набора кейсов."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    created_at: AwareDatetime
    id: CaseName


class CasePage(BaseModel):
    """Ограниченная страница; next_cursor отсутствует на последней."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    items: tuple[OperationCase, ...]
    next_cursor: CaseCursor | None = None


class CaseHistoryEntry(BaseModel):
    """Сохранённая запись раздела вместе с revision её добавления."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    version: int = Field(ge=1)
    entry: CaseEntry


class CaseHistoryPage(BaseModel):
    """Страница append-only записей по revision без offset-дрейфа."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    items: tuple[CaseHistoryEntry, ...]
    next_version: int | None = None


def permits_transition(previous: CaseState, next_state: CaseState) -> bool:
    """Проверяет общий lifecycle, не смешивая его с domain_state."""
    transitions: dict[CaseState, tuple[CaseState, ...]] = {
        "OPEN": ("ACTIVE", "CANCELLED"),
        "ACTIVE": ("COMPLETED", "CANCELLED"),
        "COMPLETED": (),
        "CANCELLED": (),
    }
    return next_state in transitions[previous]
