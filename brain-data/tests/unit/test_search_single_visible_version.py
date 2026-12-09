"""Тест 6.9 CH-014: частично опубликованный индекс не виден; целостная версия.

Привязка — Scenario «Частично опубликованный индекс не виден поиску» (Req
«Единая видимая версия индекса», spec.md CH-014).
"""

from __future__ import annotations

from _search_fixtures import build_harness, publish, seed_entity

from brain_data import SearchQuery


def test_partial_index_not_visible_until_atomic_publish() -> None:
    """Scenario: читатель видит целостную версию до и после атомарной публикации.

    WHEN идёт запись новой версии (векторы пишутся, версия ещё не published) —
    THEN ``SearchService`` возвращает результаты ПРЕДЫДУЩЕЙ целостной версии с
    её ``index_version`` — AND после атомарной публикации читатель видит новую
    версию целиком; частично записанные векторы новой версии не наблюдаемы.
    """
    harness = build_harness()
    query_vec = (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    query = SearchQuery(query_vector=query_vec, k=5, subject="user-1")

    # Целостная версия v1: сущность записана и версия опубликована.
    publish(harness, "idx-v1")
    seed_entity(harness, "v1-ent", (0.6, 0.8, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"v1-ent"})
    )

    before = harness.service.search(query, harness.context)
    assert before.index_version == "idx-v1"
    assert [r.entity_id for r in before.results] == ["v1-ent"]

    # Запись v2 идёт: векторы новой версии пишутся физически (ближе к запросу),
    # но версия ЕЩЁ НЕ объявлена published — частично записанный индекс.
    seed_entity(harness, "v2-ent", query_vec)  # ближе к запросу, чем v1-ent
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"v2-ent"})
    )

    # Читатель по-прежнему видит ЦЕЛОСТНУЮ v1 (указатель не переключён): версия
    # ответа — v1. Частично записанное не поднимает index_version до v2.
    during = harness.service.search(query, harness.context)
    assert during.index_version == "idx-v1"
    assert all(r.index_version == "idx-v1" for r in during.results)

    # Атомарная публикация v2 — читатель видит новую версию целиком.
    publish(harness, "idx-v2")
    after = harness.service.search(query, harness.context)
    assert after.index_version == "idx-v2"
    assert all(r.index_version == "idx-v2" for r in after.results)
