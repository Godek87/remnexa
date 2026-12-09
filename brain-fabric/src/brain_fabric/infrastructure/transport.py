"""Транспорт контекста: W3C traceparent, OTel baggage, Brain-заголовки.

Transport-уровень переносится стандартными заголовками W3C Trace Context /
OTel baggage; Brain-семантика (поля без места в OTel) — в собственном
заголовке ``x-brain-context`` поверх них. Пересечение сетевой границы не
теряет ни одного заполненного поля.
"""

import json
from typing import TYPE_CHECKING
from urllib.parse import quote
from uuid import uuid4

from brain_fabric.domain.context import BrainContext

if TYPE_CHECKING:
    from collections.abc import Mapping

TRACEPARENT_HEADER = "traceparent"
BAGGAGE_HEADER = "baggage"
BRAIN_CONTEXT_HEADER = "x-brain-context"

_BAGGAGE_KEYS = ("tenant_id", "operation_id", "trace_id", "causation_id")


def context_to_headers(context: BrainContext) -> dict[str, str]:
    """Сериализует контекст в транспортные заголовки.

    Возвращает ``traceparent`` (W3C, версия 00), ``baggage`` (ключи
    ``brain.*`` с percent-encoding по W3C Baggage) и ``x-brain-context``
    (полный контекст как JSON) — источник восстановления без потерь.
    """
    span_id = uuid4().hex[:16]
    baggage_items = [
        f"brain.{key}={quote(str(value), safe='')}"
        for key in _BAGGAGE_KEYS
        if (value := getattr(context, key)) is not None
    ]
    return {
        TRACEPARENT_HEADER: f"00-{context.trace_id}-{span_id}-01",
        BAGGAGE_HEADER: ",".join(baggage_items),
        BRAIN_CONTEXT_HEADER: json.dumps(
            context.model_dump(mode="json"), ensure_ascii=False, sort_keys=True
        ),
    }


def context_from_headers(headers: Mapping[str, str]) -> BrainContext:
    """Восстанавливает контекст из транспортных заголовков.

    Источник истины — ``x-brain-context``; все заполненные поля
    восстанавливаются без потерь.

    Raises:
        KeyError: заголовок ``x-brain-context`` отсутствует.
        pydantic.ValidationError: содержимое заголовка не является контекстом.
    """
    return BrainContext.model_validate(json.loads(headers[BRAIN_CONTEXT_HEADER]))
