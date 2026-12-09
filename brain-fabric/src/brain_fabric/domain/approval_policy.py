"""Версионированная доверенная policy согласований CH-035."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from brain_fabric.domain.identity import PERMISSION_PATTERN

type ApprovalName = Annotated[
    str, StringConstraints(min_length=1, max_length=128, pattern=r"^[^\x00]+$")
]
type ApprovalAutonomy = Literal["READ_ONLY", "RECOMMEND", "APPROVAL", "AUTONOMOUS"]


class ApprovalStep(BaseModel):
    """Один назначенный принципал и зарегистрированное право его шага."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    principal_id: ApprovalName
    permission: str = Field(min_length=1, max_length=128)

    @model_validator(mode="after")
    def validate_permission(self) -> ApprovalStep:
        """Проверяет форму; существование права проверяет service через CH-021."""
        if PERMISSION_PATTERN.fullmatch(self.permission) is None:
            raise ValueError("невалидная форма полномочия шага")
        return self


class ApprovalPolicy(BaseModel):
    """Immutable policy; наличие цепочки само по себе не выдаёт полномочий."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    id: ApprovalName
    version: int = Field(ge=1, le=2147483647)
    autonomy: ApprovalAutonomy
    steps: tuple[ApprovalStep, ...] = Field(min_length=1, max_length=16)
    ttl_seconds: int = Field(ge=1, le=2592000)
    force_approval: bool = False

    @model_validator(mode="after")
    def validate_chain(self) -> ApprovalPolicy:
        """Запрещает повтор принципала; requester проверяется при создании."""
        if len({step.principal_id for step in self.steps}) != len(self.steps):
            raise ValueError("принципал не может повторяться в цепочке")
        return self


class ApprovalPolicyBinding(BaseModel):
    """Явная привязка policy к tenant и точной версии действия."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, revalidate_instances="always"
    )
    tenant_id: ApprovalName
    action_id: str = Field(min_length=1, max_length=128, pattern=r"^[a-z][a-z0-9_.-]*$")
    action_version: int = Field(ge=1, le=2147483647)
    policy: ApprovalPolicy
