"""Ленивый адаптер jsonschema для bounded inline-профиля форм CH-028."""

from typing import TYPE_CHECKING

from brain_fabric.domain.action import canonical_json
from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from jsonschema.protocols import Validator
    from pydantic import JsonValue

_KEYWORDS = frozenset(
    {
        "$schema",
        "type",
        "properties",
        "required",
        "additionalProperties",
        "items",
        "enum",
        "const",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "minProperties",
        "maxProperties",
        "title",
        "description",
        "default",
    }
)
_DRAFT = "https://json-schema.org/draft/2020-12/schema"


class JsonSchemaActionValidator:
    """Проверяет профиль Draft202012 без refs, regex и неявного coercion."""

    def __init__(self) -> None:
        """Проверяет optional extra до первого использования адаптера.

        Raises:
            FaultError: action.extra_missing, если extra action-schema не установлен.
        """
        try:
            from jsonschema import Draft202012Validator
            from jsonschema.exceptions import SchemaError
        except ImportError:
            raise_fault(
                "action.extra_missing", "установите brain-fabric[action-schema]"
            )
        self._validator = Draft202012Validator
        self._schema_error = SchemaError

    def check_schema(self, schema: dict[str, JsonValue]) -> None:
        """Проверяет весь inline-профиль до записи определения в реестр."""
        self._checked(schema)

    def validate(
        self, schema: dict[str, JsonValue], payload: dict[str, JsonValue]
    ) -> None:
        """Проверяет input без преобразований; диагностике не передаёт значения."""
        canonical_json(payload)
        validator = self._checked(schema)
        if next(validator.iter_errors(payload), None) is not None:
            raise_fault("action.invalid_input", "input не соответствует схеме действия")

    def _checked(self, schema: dict[str, JsonValue]) -> Validator:
        """Проверяет ограничения профиля и метасхему официального валидатора."""
        canonical_json(schema)
        if schema.get("type") != "object":
            raise_fault(
                "action.invalid_schema", "корень input_schema обязан быть object"
            )
        _check_profile(schema, [512])
        try:
            self._validator.check_schema(schema)
        except self._schema_error:
            raise_fault("action.invalid_schema", "невалидная JSON Schema")
        return self._validator(schema)


def _check_profile(schema: JsonValue, budget: list[int]) -> None:
    """Обходит только позиции подсхем, не интерпретируя имена полей как keywords."""
    budget[0] -= 1
    if budget[0] < 0:
        raise_fault("action.invalid_schema", "schema превышает 512 узлов")
    if isinstance(schema, bool):
        return
    if not isinstance(schema, dict) or set(schema) - _KEYWORDS:
        raise_fault("action.invalid_schema", "unsupported schema keyword")
    if "$schema" in schema and schema["$schema"] != _DRAFT:
        raise_fault("action.invalid_schema", "поддерживается только Draft 2020-12")
    properties = schema.get("properties", {})
    if isinstance(properties, dict):
        for child in properties.values():
            _check_profile(child, budget)
    for keyword in ("items", "additionalProperties"):
        if keyword in schema:
            _check_profile(schema[keyword], budget)
