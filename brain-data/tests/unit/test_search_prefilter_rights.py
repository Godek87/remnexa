"""Тест 6.3 CH-014: пользователь без прав не видит запись даже как ближайшую.

Привязка — Scenario «Пользователь без прав на запись не видит её в результатах»
(Req «Права как pre-filter, не post-filter», spec.md CH-014).
"""

from __future__ import annotations

from _search_fixtures import build_harness, publish, seed_entity

from brain_data import SearchQuery


def test_user_without_rights_does_not_see_nearest() -> None:
    """Scenario: запись без прав отсутствует даже как ближайшая по score.

    WHEN subject не имеет прав на сущность, чей вектор ближайший к запросу —
    THEN эта сущность отсутствует в результате даже будучи лучшей по score —
    AND результат содержит только сущности из разрешённого subject'у множества
    (pre-filter: запись вне allowed-set не попадает в top-k).
    """
    harness = build_harness()
    publish(harness, "idx-v1")
    query_vec = (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    # "best" — ближайшая к запросу; "allowed" — дальше по cosine.
    seed_entity(harness, "best", (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    seed_entity(harness, "allowed", (0.6, 0.8, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    # subject имеет право ТОЛЬКО на "allowed", не на ближайшую "best".
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"allowed"})
    )

    query = SearchQuery(query_vector=query_vec, k=5, subject="user-1")
    response = harness.service.search(query, harness.context)

    ids = [result.entity_id for result in response.results]
    assert "best" not in ids  # ближайшая по score, но без прав — не видна
    assert ids == ["allowed"]  # только разрешённое множество
