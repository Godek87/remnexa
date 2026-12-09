"""Тест 6.4 CH-014: пустой allowed-set → пустой результат, а не ошибка.

Привязка — Scenario «Пустой allowed-set даёт пустой результат, а не ошибку»
(Req «Права как pre-filter, не post-filter», spec.md CH-014).
"""

from __future__ import annotations

from _search_fixtures import build_harness, publish, seed_entity

from brain_data import SearchQuery


def test_empty_allowed_set_returns_empty_response_not_error() -> None:
    """Scenario: пустой allowed-set → пустой SearchResponse, без BrainFault.

    WHEN ``PolicyRuntime``/allow-резолвер не разрешают subject'у ни одной
    сущности в скоупе — THEN ``SearchService`` возвращает пустой
    ``SearchResponse`` — AND операция завершается успешно, без ``BrainFault``.
    """
    harness = build_harness()
    version = publish(harness, "idx-v1")
    seed_entity(harness, "ent-1", (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    # subject'у НИЧЕГО не выдано — allowed-set пуст.

    query = SearchQuery(
        query_vector=(1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        k=5,
        subject="user-1",
    )
    response = harness.service.search(query, harness.context)

    assert response.results == ()
    assert response.provider == "vector"
    assert response.index_version == version.index_version
    # Успех, факт поиска аудирован (result_count == 0), исключения нет.
    assert len(harness.audit.records) == 1
    after = harness.audit.records[0].after
    assert after is not None
    assert after["result_count"] == 0
