"""Тест 6.6 CH-014: результат резолвится в источник; нереверсируемый → отказ.

Привязка — Scenario «Результат резолвится в исходную запись» (Req «Результат
разрешается в исходную запись», INV-DATA-009, spec.md CH-014).
"""

from __future__ import annotations

import pytest
from _search_fixtures import build_harness, publish, seed_entity
from brain_fabric import FaultError

from brain_data import SearchQuery


def test_result_resolves_to_source_and_unresolved_rejected() -> None:
    """Scenario: результат резолвится в запись; нереверсируемый → result_unresolved.

    WHEN ``filtered_search`` вернул хит с ``backend_id`` — THEN реверсом
    разрешается canonical UUID, а по провенансу — исходная запись (PK +
    ``source_version``) и цепочка lineage до снапшота — AND нереверсируемый
    ``backend_id`` отвергается ``BrainFault`` типа ``search.result_unresolved``
    (результат не отдаётся полу-заполненным, INV-DATA-009).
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

    # THEN: попадание разрешается реверсом + провенансом в исходную запись.
    result = harness.service.search(query, harness.context).results[0]
    assert result.entity_id == "ent-1"
    assert result.source_record_ref.primary_key == {"id": "ent-1"}
    assert result.source_version.snapshot_id == "epc_1"
    assert result.lineage[-1] == "snapshot:epc_1"

    # AND: рассинхрон маппинга — forward (allowed_ids) есть, обратный удалён —
    # реверс не разрешит хит к записи → отказ, не полу-заполненный результат.
    reverse = harness.id_mapper._reverse[(harness.tenant, harness.collection)]
    del reverse["ent-1"]
    with pytest.raises(FaultError) as excinfo:
        harness.service.search(query, harness.context)
    assert excinfo.value.fault.type == "search.result_unresolved"
