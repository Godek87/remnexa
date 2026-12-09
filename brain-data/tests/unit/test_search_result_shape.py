"""Тест 6.1 CH-014: результат несёт скор, источник, версию, права и lineage.

Привязка — Scenario «Результат несёт скор, источник, версию, права и lineage»
(Req «Форма результата поиска», spec.md CH-014).
"""

from __future__ import annotations

from _search_fixtures import build_harness, publish, seed_entity

from brain_data import SearchQuery


def test_result_carries_score_source_version_scope_lineage() -> None:
    """Scenario: результат несёт score/entity/запись/версию/скоуп/lineage/версию.

    WHEN ``SearchService.search`` возвращает попадание — THEN результат содержит
    ``score``, ``entity_id``, ``source_record_ref``, ``source_version``,
    ``metadata``, ``access_scope``, ``lineage`` и ``index_version`` — AND
    ``provider`` и ``degraded`` отражают путь (vector, не деградирован).
    """
    harness = build_harness()
    publish(harness, "idx-v1")
    seed_entity(harness, "ent-1", (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0))
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"ent-1"})
    )

    query = SearchQuery(
        query_vector=(1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        k=5,
        subject="user-1",
    )
    response = harness.service.search(query, harness.context)

    assert response.provider == "vector"
    assert response.degraded is False
    assert response.index_version == "idx-v1"
    assert len(response.results) == 1
    result = response.results[0]
    # Полная форма результата уровня приложения (обогащённый SearchHit CH-013).
    assert result.entity_id == "ent-1"
    assert result.source_record_ref.system == "pg"
    assert result.source_record_ref.table == "orders"
    assert result.source_record_ref.primary_key == {"id": "ent-1"}
    assert result.source_version.snapshot_id == "epc_1"
    assert result.access_scope == harness.tenant
    assert result.index_version == "idx-v1"
    assert result.provider == "vector"
    assert result.degraded is False
    # lineage — обратный путь до снапшота (несёт версию индекса и снапшот).
    assert result.lineage[0] == "index:idx-v1"
    assert any(step.startswith("snapshot:") for step in result.lineage)
    assert isinstance(result.score, float)

    # Факт поиска зафиксирован в аудите (subject/scope/provider/version).
    assert len(harness.audit.records) == 1
    after = harness.audit.records[0].after
    assert after is not None
    assert after["subject"] == "user-1"
    assert after["provider"] == "vector"
    assert after["index_version"] == "idx-v1"
