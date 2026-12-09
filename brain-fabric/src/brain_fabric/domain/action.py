"""Версионированные описания действий; исполнение в этот контракт не входит."""

import hashlib
import json
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from brain_fabric.domain.fault import raise_fault


class ActionReference(BaseModel):
    """Точная ссылка на версию действия внутри одного арендатора."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    id: str = Field(min_length=1, max_length=128, pattern=r"^[a-z][a-z0-9_.-]*$")
    version: int = Field(ge=1, le=2147483647)


class ActionPrecondition(BaseModel):
    """Сравнение точного ключа доверенного состояния с JSON scalar.

    Отсутствующий ключ не удовлетворяет даже not_equals. Операция exists
    проверяет наличие ключа, в том числе со значением null.
    """

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    key: str = Field(min_length=1, max_length=128)
    operator: Literal["equals", "not_equals", "exists"]
    value: str | bool | int | float | None = None

    @model_validator(mode="after")
    def validate_value(self) -> ActionPrecondition:
        """Проверяет finite scalar при создании, до оценки состояния."""
        canonical_json(self.value)
        return self

    def matches(self, state: dict[str, JsonValue]) -> bool:
        """Вычисляет предикат без выполнения кода или преобразования типов."""
        if self.key not in state:
            return False
        if self.operator == "exists":
            return True
        actual = state[self.key]
        equal = canonical_json(actual) == canonical_json(self.value)
        return equal if self.operator == "equals" else not equal


class ActionDefinition(ActionReference):
    """Описание формы, полномочия и предусловий одной неизменяемой версии.

    Вложенный JSON — транспортное значение: хранилище всегда сериализует
    собственный снимок, поэтому изменение dict клиента не меняет реестр.
    """

    tenant_id: str = Field(min_length=1, max_length=128)
    label: str = Field(min_length=1, max_length=256)
    input_schema: dict[str, JsonValue]
    required_permission: str = Field(min_length=1, max_length=128)
    requires_approval: bool
    preconditions: tuple[ActionPrecondition, ...] = Field(default=(), max_length=32)
    compensation: ActionReference | None = None

    @model_validator(mode="after")
    def validate_definition(self) -> ActionDefinition:
        """Запрещает самокомпенсацию и неограниченные JSON-значения."""
        if self.compensation == self.reference:
            raise ValueError("действие не может компенсировать себя")
        canonical_json(self.input_schema)
        return self

    @property
    def reference(self) -> ActionReference:
        """Возвращает точную ссылку без автоматического latest."""
        return ActionReference(id=self.id, version=self.version)


class ActionEligibility(BaseModel):
    """Информационная доступность; не разрешение на внешнее исполнение."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    definition: ActionDefinition
    enabled: bool
    requires_approval: bool
    reason: str


class ValidatedActionInput(BaseModel):
    """Проверенный input и digest для привязки будущего согласования."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    definition: ActionDefinition
    canonical_input: str
    input_digest: str


def canonical_json(value: JsonValue) -> str:
    """Кодирует bounded finite JSON детерминированно без coercion.

    Raises:
        FaultError: action.invalid_input при превышении 64 KiB/глубины 16
            либо при NaN/Infinity.
    """
    _check_json_size(value, depth=0, budget=[4096, 65536])
    try:
        encoded = json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (ValueError, TypeError) as exc:
        raise_fault("action.invalid_input", f"невалидный JSON: {type(exc).__name__}")
    try:
        size = len(encoded.encode("utf-8"))
    except UnicodeEncodeError:
        raise_fault("action.invalid_input", "JSON содержит невалидный Unicode")
    if size > 65536:
        raise_fault("action.invalid_input", "JSON превышает 64 KiB")
    return encoded


def input_digest(encoded: str) -> str:
    """Вычисляет SHA-256 канонического JSON, без данных в диагностике."""
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _check_json_size(value: JsonValue, *, depth: int, budget: list[int]) -> None:
    """Ограничивает память до сериализации, обходит контейнеры лениво."""
    budget[0] -= 1
    if depth > 16 or budget[0] < 0:
        raise_fault("action.invalid_input", "JSON превышает глубину/число узлов")
    if isinstance(value, str):
        budget[1] -= len(value)
    elif isinstance(value, dict):
        for key, child in value.items():
            budget[1] -= len(key)
            _check_json_size(child, depth=depth + 1, budget=budget)
    elif isinstance(value, list):
        for child in value:
            _check_json_size(child, depth=depth + 1, budget=budget)
    if budget[1] < 0:
        raise_fault("action.invalid_input", "JSON содержит слишком много текста")
