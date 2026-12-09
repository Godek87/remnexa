"""Тест 6.10 CH-014: поздний CDC не воскрешает удалённую запись; нет сирот.

Привязка — Scenario «Поздний CDC не воскрешает удалённую запись в поиске» (Req
«Удалённое не видно и не воскресает», spec.md CH-014).

Компаратор доминирования — рулинг контроллера: ``(epoch_id, source_version)``
лексикографически, при равенстве tombstone доминирует.
"""

from __future__ import annotations

from _search_fixtures import build_harness, make_record, publish, seed_entity

from brain_data import SearchQuery
from brain_data.domain.vectorization import VectorSourceVersion


def test_late_cdc_does_not_resurrect_and_no_orphan_chunks() -> None:
    """Scenario: tombstone доминирует над поздней вставкой; сирот в выдаче нет.

    WHEN запись удалена (tombstone на (epoch, version)), затем приходит
    поздний/повторный CDC по той же записи (не строго новее ключа) — THEN запись
    не появляется в результатах (tombstone доминирует по ``(source_version,
    epoch)``) — AND «осиротевшие» старые chunks удалённой записи отсутствуют в
    выдаче (её вектор физически ещё в бэкенде, но не виден).
    """
    harness = build_harness()
    publish(harness, "idx-v1")
    query_vec = (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    query = SearchQuery(query_vector=query_vec, k=5, subject="user-1")

    # Живая сущность записана на snapshot epc_2 и разрешена subject'у.
    seed_entity(harness, "ent-1", query_vec, snapshot_id="epc_2")
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"ent-1"})
    )
    assert [r.entity_id for r in harness.service.search(query, harness.context).results]

    # Удаление источника: tombstone на epoch epc_3, версия snapshot epc_2.
    harness.tombstones.tombstone(
        harness.scope,
        harness.collection,
        "ent-1",
        VectorSourceVersion(snapshot_id="epc_2", lsn=None),
        epoch="epc_3",
    )

    # Поздний/out-of-order CDC: повторная вставка той же версии (epc_2) — её
    # вектор физически перезаписан, но ключ НЕ строго новее tombstone (epc_3) →
    # запись не воскресает (осиротевший старый chunk не всплывает).
    harness.backend.upsert(
        harness.collection,
        (make_record("ent-1", query_vec, snapshot_id="epc_2"),),
    )
    resp = harness.service.search(query, harness.context)
    assert [r.entity_id for r in resp.results] == []

    # Даже вставка с более поздним snapshot, но эпохой НЕ строго новее tombstone
    # (epc_3 == epc_3, версия epc_3 > epc_2), — строго новее ключа: легитимно
    # воскрешает (граница детерминирована компаратором, не «tombstone навсегда»).
    harness.backend.upsert(
        harness.collection,
        (make_record("ent-1", query_vec, snapshot_id="epc_4"),),
    )
    # Обновляем видимость: попадание несёт версию epc_4 (snapshot записи).
    resurrected = harness.service.search(query, harness.context)
    assert [r.entity_id for r in resurrected.results] == ["ent-1"]
