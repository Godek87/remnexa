"""Сериализация envelope для транспорта (Redpanda).

Wire-формат — канонический JSON (сортированные ключи, без пробелов): при
одинаковом событии байты идентичны, что даёт детерминированные ключи
дедупликации и стабильные контрактные тесты. Payload для envelope непрозрачен
и переносится как есть.
"""

import json

from brain_fabric.domain.event import BrainEvent


def canonical_json_bytes(data: object) -> bytes:
    """Кодирует данные в канонический JSON: сортированные ключи, без пробелов."""
    return json.dumps(
        data, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def serialize_envelope(event: BrainEvent) -> bytes:
    """Сериализует событие в канонический wire-формат."""
    return canonical_json_bytes(event.model_dump(mode="json"))


def deserialize_envelope(wire: bytes) -> BrainEvent:
    """Восстанавливает событие из wire-формата без потерь.

    Raises:
        pydantic.ValidationError: байты не являются валидным envelope.
    """
    parsed: object = json.loads(wire)
    return BrainEvent.model_validate(parsed)
