"""Задача 3.3 CH-001: контрактные тесты схем и совместимости версий.

Источник истины — ``brain-core/contracts/fabric/*.schema.json``; Pydantic-модели
обязаны быть синхронны с ним (паттерн mmir). Плюс политика версионирования
реестра: несовместимое изменение схемы требует новой версии.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from brain_fabric import (
    BrainCommand,
    BrainContext,
    BrainEvent,
    BrainProvenance,
    EventTypeRegistry,
    create_root_context,
    new_event,
)

FABRIC = Path(__file__).resolve().parents[3] / "brain-core" / "contracts" / "fabric"
MODELS = {
    "brain-context": BrainContext,
    "brain-event": BrainEvent,
    "brain-command": BrainCommand,
    "brain-provenance": BrainProvenance,
}


def _stored_schema(name: str) -> dict[str, object]:
    raw = json.loads((FABRIC / f"{name}.schema.json").read_text())
    raw.pop("$schema")
    raw.pop("$id")
    return raw


@pytest.mark.parametrize("name", sorted(MODELS))
def test_stored_schema_is_in_sync_with_model(name: str) -> None:
    """Схема в brain-core побайтно синхронна с сериализационной схемой модели."""
    assert _stored_schema(name) == MODELS[name].model_json_schema(mode="serialization")


@pytest.mark.parametrize("name", sorted(MODELS))
def test_stored_schema_is_valid_draft_2020_12(name: str) -> None:
    """Каждая схема — валидная JSON Schema 2020-12."""
    Draft202012Validator.check_schema(_stored_schema(name))


def test_serialized_event_validates_against_stored_schema() -> None:
    """Сериализованное событие проходит валидацию по схеме из brain-core."""
    ctx = create_root_context(tenant_id="tenant_1", actor="webhook")
    event = new_event(
        context=ctx,
        type="inventory.goods_damaged",
        version=1,
        subject_type="inventory_item",
        subject_id="item_918",
        payload={"quantity": 500},
        provenance=BrainProvenance(
            source="mysql_cdc",
            producer="data-platform",
            created_at=datetime(2026, 8, 31, 12, 0, 0, tzinfo=UTC),
        ),
        occurred_at=datetime(2026, 8, 31, 12, 0, 0, tzinfo=UTC),
        observed_at=datetime(2026, 8, 31, 12, 0, 5, tzinfo=UTC),
    )
    Draft202012Validator(_stored_schema("brain-event")).validate(
        event.model_dump(mode="json")
    )


def test_registry_rejects_incompatible_reregistration() -> None:
    """Политика версионирования: несовместимое изменение требует новой версии."""
    registry = EventTypeRegistry()
    schema_v1: dict[str, object] = {"type": "object", "required": ["quantity"]}
    registry.register("inventory.goods_damaged", version=1, payload_schema=schema_v1)
    registry.register("inventory.goods_damaged", version=1, payload_schema=schema_v1)
    with pytest.raises(ValueError, match="требует новой версии"):
        registry.register(
            "inventory.goods_damaged",
            version=1,
            payload_schema={"type": "object", "required": ["quantity", "reason"]},
        )
    registry.register(
        "inventory.goods_damaged",
        version=2,
        payload_schema={"type": "object", "required": ["quantity", "reason"]},
    )
    assert registry.is_known("inventory.goods_damaged", 2)
