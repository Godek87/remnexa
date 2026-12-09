"""Тест 6.8 CH-014: лексический фолбэк несёт те же tenant/policy и форму.

Привязка — Scenario «Лексический фолбэк несёт те же tenant/policy-ограничения»
(Req «Деградация на лексический провайдер через реестр здоровья», spec.md CH-014).

Деградация активируется через ``CapabilityHealthRegistry`` (CH-006): просрочка
heartbeat vector-search → резолвер отдаёт lexical-search. Лексический путь обязан
применить ТОТ ЖЕ pre-filter allowed_ids, ту же tenant-границу и вернуть ту же
форму ``SearchResult`` (с правами/провенансом/lineage). Живой tsvector-путь —
integration-тест 6.7.
"""

from __future__ import annotations

from _search_fixtures import (
    LEXICAL_SEARCH,
    VECTOR_SEARCH,
    build_harness,
    publish,
    seed_entity,
)

from brain_data import SearchQuery


def test_lexical_fallback_carries_same_tenant_policy_and_shape() -> None:
    """Scenario: деградированный lexical несёт тот же pre-filter и ту же форму.

    WHEN поиск деградировал на lexical provider для subject'а с ограниченными
    правами — THEN результат не содержит записей вне разрешённого множества
    (тот же pre-filter allowed_ids) — AND форма ``SearchResult`` (права,
    провенанс, lineage) идентична vector-пути; ответ помечен lexical/degraded.
    """
    harness = build_harness()
    publish(harness, "idx-v1")
    # "allowed" и "forbidden" оба матчатся лексически по слову "orders".
    seed_entity(
        harness,
        "allowed",
        (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        content="orders report",
    )
    seed_entity(
        harness,
        "forbidden",
        (0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        content="orders summary",
    )
    # subject имеет право ТОЛЬКО на "allowed".
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"allowed"})
    )

    # Гасим векторный бэкенд: vector-search → UNAVAILABLE (lexical-search жив),
    # реестр здоровья CH-006 деградирует на lexical-search по fallback-цепочке.
    harness.health.heartbeat(VECTOR_SEARCH, health="UNAVAILABLE")
    harness.health.heartbeat(LEXICAL_SEARCH, health="HEALTHY")

    query = SearchQuery(text="orders", k=5, subject="user-1")
    response = harness.service.search(query, harness.context)

    assert response.provider == "lexical"
    assert response.degraded is True
    ids = [result.entity_id for result in response.results]
    # Тот же pre-filter: "forbidden" (матчится лексически) вне прав — не в выдаче.
    assert "forbidden" not in ids
    assert ids == ["allowed"]
    # Та же форма результата, что у vector-пути: права/провенанс/lineage.
    result = response.results[0]
    assert result.provider == "lexical"
    assert result.degraded is True
    assert result.access_scope == harness.tenant
    assert result.source_record_ref.primary_key == {"id": "allowed"}
    assert result.source_version.snapshot_id == "epc_1"
    assert result.lineage[0] == "index:idx-v1"
    assert result.index_version == "idx-v1"
