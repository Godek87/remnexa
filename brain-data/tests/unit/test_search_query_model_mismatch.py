"""Тест 6.2 CH-014: несовпадение модели запроса и индекса отвергается.

Привязка — Scenario «Несовпадение модели запроса и индекса отвергается»
(Req «Запрос эмбеддится моделью видимой версии индекса», spec.md CH-014).

Дополнительный регрессионный тест fix-раунда 1 (Important-1, рулинг
validation-first): комбинация «пустые права + несовпадающая модель» обязана
отвергаться ``search.query_model_mismatch`` — валидация запроса предшествует
авторизации, пустой allowed-set не маскирует невалидный запрос пустым ответом.
"""

from __future__ import annotations

import pytest
from _search_fixtures import build_harness, publish, seed_entity
from brain_fabric import FaultError

from brain_data import SearchQuery


def test_query_model_mismatch_rejected() -> None:
    """Scenario: несовпадение модели запроса и индекса → query_model_mismatch.

    WHEN запрос эмбеддится моделью/версией, не совпадающей с ``model_version``
    видимой версии индекса — THEN операция отвергается ``BrainFault`` типа
    ``search.query_model_mismatch`` — AND валидный запрос использует именно
    модель видимой версии индекса (тот же запрос в её пространстве проходит).
    """
    harness = build_harness()
    publish(harness, "idx-v1")
    seed_entity(harness, "ent-1", (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"ent-1"})
    )

    # Готовый вектор из ИНОГО эмбеддинг-пространства: размерность не совпадает с
    # моделью видимой версии индекса (dim 8) — метрика несопоставима.
    wrong = SearchQuery(query_vector=(1.0, 0.0, 0.0), k=5, subject="user-1")
    with pytest.raises(FaultError) as excinfo:
        harness.service.search(wrong, harness.context)
    assert excinfo.value.fault.type == "search.query_model_mismatch"

    # Валидный запрос в пространстве модели видимой версии — проходит.
    ok = SearchQuery(
        query_vector=(1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        k=5,
        subject="user-1",
    )
    response = harness.service.search(ok, harness.context)
    assert len(response.results) == 1
    assert response.results[0].entity_id == "ent-1"


def test_model_mismatch_rejected_even_with_empty_allowed_set() -> None:
    """Fix-раунд 1 (Important-1): пустые права + чужая модель → mismatch.

    Валидация запроса ПРЕДШЕСТВУЕТ авторизации (рулинг validation-first):
    запрос с несовпадающей моделью отвергается ``search.query_model_mismatch``
    даже когда subject'у не разрешена ни одна сущность — пустой allowed-set НЕ
    маскирует невалидный запрос молчаливо пустым ответом (спека: несовпадение
    «отвергается», а не ранжируется/пропускается молча).
    """
    harness = build_harness()
    publish(harness, "idx-v1")
    seed_entity(harness, "ent-1", (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    # subject'у НИЧЕГО не выдано — allowed-set пуст; модель запроса чужая.

    wrong = SearchQuery(query_vector=(1.0, 0.0, 0.0), k=5, subject="user-1")
    with pytest.raises(FaultError) as excinfo:
        harness.service.search(wrong, harness.context)
    assert excinfo.value.fault.type == "search.query_model_mismatch"
    # До авторизации не дошли: факт поиска не аудирован как успешный пустой.
    assert harness.audit.records == []
