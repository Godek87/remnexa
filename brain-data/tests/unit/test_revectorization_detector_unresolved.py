"""Тест fix-раунда 1 CH-015 (m2): пустая строка дельты → detector_unresolved.

Покрытие FaultType ``revectorization.detector_unresolved`` (единственный из
четырёх новых типов был без прогона): детектору не по чему решать — ни ключа,
ни колонок; тихая трактовка «пропустить»/«пересчитать» запрещена.
"""

from __future__ import annotations

import pytest
from brain_fabric import FaultError

from brain_data import SemanticChangeDetector


def test_empty_delta_row_is_rejected_with_detector_unresolved() -> None:
    """Fix m2: пустая строка дельты отвергается detector_unresolved.

    WHEN детектору подана пустая строка дельты (нет ни ключа, ни колонок) —
    THEN решение отвергается ``BrainFault`` типа
    ``revectorization.detector_unresolved`` — AND непустая строка решается
    штатно (контроль: детектор работоспособен).
    """
    detector = SemanticChangeDetector(
        semantic_columns=("customer",), known_columns=("order_id", "customer")
    )

    with pytest.raises(FaultError) as excinfo:
        detector.needs_revectorization({"customer": "alice"}, {})
    assert excinfo.value.fault.type == "revectorization.detector_unresolved"

    assert (
        detector.needs_revectorization(
            {"order_id": 1, "customer": "alice"},
            {"order_id": 1, "customer": "alicia"},
        )
        is True
    )
