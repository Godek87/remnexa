"""Негативные проверки transport JSON и безопасности профиля CH-028."""

import math
from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from brain_fabric import FaultError
from brain_fabric.domain.action import (
    ActionPrecondition,
    ActionReference,
    canonical_json,
)
from brain_fabric.infrastructure.action_schema import JsonSchemaActionValidator

if TYPE_CHECKING:
    from pydantic import JsonValue


def test_json_budget_unicode_and_nonfinite_values() -> None:
    values: tuple[JsonValue, ...] = (
        "\ud800",
        "x" * 65537,
        [0] * 4097,
        math.nan,
        math.inf,
    )
    for value in values:
        with pytest.raises(FaultError):
            canonical_json(value)
    nested: list[JsonValue] = []
    current = nested
    for _ in range(18):
        child: list[JsonValue] = []
        current.append(child)
        current = child
    with pytest.raises(FaultError):
        canonical_json(nested)
    # Cycles terminate by depth rather than attempting serialization.
    recursive: list[JsonValue] = []
    recursive.append(recursive)
    with pytest.raises(FaultError):
        canonical_json(recursive)


def test_preconditions_preserve_scalar_types_and_missing_keys() -> None:
    equal = ActionPrecondition(key="x", operator="equals", value=1)
    assert equal.matches({"x": 1})
    assert not equal.matches({"x": True})
    assert not equal.matches({"x": 1.0})
    assert not ActionPrecondition(key="x", operator="not_equals", value=1).matches({})
    assert ActionPrecondition(key="x", operator="exists").matches({"x": None})
    with pytest.raises(FaultError):
        ActionPrecondition(key="x", operator="equals", value=math.nan)
    with pytest.raises(ValidationError):
        ActionReference(id="orders.approve", version=True)


def test_schema_keys_are_not_interpreted_as_schema_keywords() -> None:
    validator = JsonSchemaActionValidator()
    schema: dict[str, JsonValue] = {
        "type": "object",
        "properties": {"$ref": {"type": "string"}},
        "required": ["$ref"],
        "additionalProperties": False,
    }
    validator.validate(schema, {"$ref": "ordinary input"})
    with pytest.raises(FaultError):
        validator.check_schema(
            {"type": "object", "properties": {"nested": {"$ref": "#/ignored"}}}
        )
