"""Тест 6.4 CH-015: каждый из девяти триггеров §18 разрешается реестром.

Привязка — Scenario «Каждый из девяти триггеров §18 разрешается реестром»
(Req «Реестр триггеров и запись причины ревекторизации», spec.md CH-015).
Девять триггеров §18 разрешаются в ``TriggerType``; триггеры смены
модели/чанкера/бэкенда/схемы/политики уходят в полный пересчёт; чужой триггер
отвергается явно (не трактуется тихо как «без причины»).
"""

from __future__ import annotations

import pytest
from _revectorization_fixtures import make_request
from pydantic import ValidationError

from brain_data import (
    FULL_REBUILD_TRIGGERS,
    REPLAY_TRIGGERS,
    TRIGGER_TYPES,
    RevectorizationReason,
    RevectorizationTriggerRegistry,
)


def test_all_nine_triggers_resolve_and_foreign_trigger_rejected() -> None:
    """Scenario: каждый из девяти триггеров §18 разрешается реестром.

    WHEN ревекторизация инициируется любым из девяти триггеров §18 — THEN
    реестр разрешает его в ``TriggerType``, а запуск несёт соответствующий
    ``RevectorizationReason``; триггеры смены модели/чанкера/бэкенда/схемы/
    политики уходят в полный пересчёт с новой версией — AND триггер, не
    входящий в реестр §18, отвергается (не тихо трактуется как «без причины»).
    """
    registry = RevectorizationTriggerRegistry()

    # Девять триггеров §18 — исчерпывающий перечень, каждый разрешается.
    assert len(TRIGGER_TYPES) == 9
    assert registry.registered() == TRIGGER_TYPES
    for trigger in TRIGGER_TYPES:
        assert registry.resolve(trigger) == trigger

    # Запуск несёт соответствующий Reason; режимы — по реестру: смена
    # модели/чанкера/бэкенда/схемы/политики → full (новая версия), изменение
    # записи → incremental, исторические → replay.
    expected_full = frozenset(
        {
            "chunking_strategy_changed",
            "embedding_model_changed",
            "embedding_model_version_changed",
            "semantic_schema_changed",
            "policy_changed",
            "vector_backend_changed",
        }
    )
    assert expected_full == FULL_REBUILD_TRIGGERS
    expected_replay = frozenset(
        {"historical_replay_requested", "point_in_time_requested"}
    )
    assert expected_replay == REPLAY_TRIGGERS
    assert registry.mode_for("source_record_changed") == "incremental"
    for trigger in FULL_REBUILD_TRIGGERS:
        assert registry.mode_for(trigger) == "full"
        request = make_request(trigger)
        assert request.mode == "full"
        assert request.reason.trigger == trigger
    for trigger in REPLAY_TRIGGERS:
        assert registry.mode_for(trigger) == "replay"

    # Чужой триггер отвергается реестром ЯВНО (перечень §18 закрыт).
    with pytest.raises(ValueError, match="не входит в перечень §18"):
        registry.resolve("cosmic_ray_detected")

    # И не конструируется в Reason (Literal-принуждение §18) — а не тихо
    # превращается в «запуск без причины».
    with pytest.raises(ValidationError):
        RevectorizationReason.model_validate({"trigger": "cosmic_ray_detected"})
