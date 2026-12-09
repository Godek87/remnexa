"""Тест 6.5 CH-014: tenant A не получает векторы tenant B (физическая граница).

Привязка — Scenario «Tenant A не получает векторы tenant B» (Req «Изоляция
арендатора не пробивается поиском», spec.md CH-014).

Границу арендатора здесь моделирует ФИЗИЧЕСКИ отдельное хранилище на арендатора
(scoped-коллекция — вариант (а) рулинга CH-013): у сервиса арендатора A свой
backend/маппер, у B — свой. Живая RLS-граница pgvector проверяется отдельно
(CH-002/013 integration); здесь — что даже широкий/ошибочный allowed_ids не
пробивает физический слой: backend арендатора A не содержит векторов B.
"""

from __future__ import annotations

from _search_fixtures import build_harness, make_index_version, seed_entity

from brain_data import SearchQuery


def test_tenant_a_does_not_get_tenant_b_vectors() -> None:
    """Scenario: векторы tenant B не попадают в результат tenant A.

    WHEN поиск в скоупе A, а в (отдельном физическом) хранилище B есть векторы,
    ближайшие к запросу — THEN ни один вектор B не попадает в результат A
    (физическая граница, не post-filter) — AND результат A корректен при любом
    allowed_ids: граница держится независимо от фильтра прав.
    """
    query_vec = (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)

    # Арендатор A: своё физическое хранилище (backend/маппер), своя видимая версия.
    harness_a = build_harness()
    harness_a.pointer.publish(
        harness_a.scope, make_index_version(index_version="idx-a")
    )
    seed_entity(harness_a, "a-ent", (0.6, 0.8, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    harness_a.allowed.grant(
        harness_a.scope, "user-1", harness_a.collection, frozenset({"a-ent"})
    )

    # Арендатор B: ОТДЕЛЬНОЕ физическое хранилище с вектором, ТОЧНО совпадающим с
    # запросом (был бы лучшим по score, если бы граница пробивалась).
    harness_b = build_harness()
    seed_entity(harness_b, "b-ent", query_vec)

    # Поиск арендатора A: даже при точном совпадении вектора B в его хранилище,
    # backend A физически не содержит "b-ent" — он не может попасть в результат.
    query = SearchQuery(query_vector=query_vec, k=10, subject="user-1")
    response = harness_a.service.search(query, harness_a.context)

    ids = [result.entity_id for result in response.results]
    assert "b-ent" not in ids  # чужой арендатор — за физической границей
    assert ids == ["a-ent"]
    assert all(result.access_scope == harness_a.tenant for result in response.results)

    # Граница держится и при ПУСТОМ allowed_ids (широкий/ошибочный фильтр прав не
    # пробивает физический слой): пустой allow → пустой ответ, не векторы B.
    harness_a.allowed.revoke(harness_a.scope, "user-1", harness_a.collection, "a-ent")
    empty = harness_a.service.search(query, harness_a.context)
    assert empty.results == ()
