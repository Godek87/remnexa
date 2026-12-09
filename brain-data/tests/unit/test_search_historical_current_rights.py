"""Тест 6.11 CH-014: отзыв прав не обходится историческим поиском.

Привязка — Scenario «Отзыв прав не обходится историческим поиском» (Req
«Исторический поиск — отдельная версия, текущие права», spec.md CH-014).

Реплей-версия эпохи T — предзаписанная (рулинг: тест на двух предзаписанных
версиях; материализация реплея — CH-015). Права применяются ТЕКУЩИЕ: отзыв
доступа сегодня не обходится через старый epoch.
"""

from __future__ import annotations

from _search_fixtures import build_harness, make_index_version, publish, seed_entity

from brain_data import SearchQuery


def test_revoked_rights_not_bypassed_by_historical_search() -> None:
    """Scenario: потерявший доступ не видит запись через старый epoch.

    WHEN subject потерял доступ к сущности сегодня и ищет во времени T, когда
    доступ был — THEN сущность отсутствует в историческом результате (права —
    ТЕКУЩИЕ, не эпохи T) — AND результат помечен версией реплей-индекса эпохи T,
    отличимой от текущей ``index_version``, но пропущен через текущий pre-filter.
    """
    harness = build_harness()
    query_vec = (1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)

    # Текущая видимая версия и предзаписанная реплей-версия эпохи T (две версии).
    publish(harness, "idx-current")
    replay_version = make_index_version(index_version="idx-replay-T")
    harness.pointer.register_replay(harness.scope, "epoch-T", replay_version)

    # Сущность существует в обеих версиях (тот же collection/backend в MVP).
    seed_entity(harness, "ent-1", query_vec)

    # Сегодня subject доступ ПОТЕРЯЛ: allow-лист пуст (grant + revoke = отзыв).
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"ent-1"})
    )
    harness.allowed.revoke(harness.scope, "user-1", harness.collection, "ent-1")

    # Исторический поиск во времени T (когда доступ был): права — ТЕКУЩИЕ.
    historical = SearchQuery(
        query_vector=query_vec, k=5, subject="user-1", as_of_epoch="epoch-T"
    )
    response = harness.service.search(historical, harness.context)

    # Права текущие → отозванная сущность отсутствует даже в историческом поиске.
    assert response.results == ()
    # Версия ответа — реплей-версия эпохи T, отличима от текущей.
    assert response.index_version == "idx-replay-T"
    assert response.index_version != "idx-current"

    # Контроль: при сохранённых правах исторический поиск видит запись именно в
    # реплей-версии (epoch выбирает версию, текущий pre-filter пропускает).
    harness.allowed.grant(
        harness.scope, "user-1", harness.collection, frozenset({"ent-1"})
    )
    granted = harness.service.search(historical, harness.context)
    assert [r.entity_id for r in granted.results] == ["ent-1"]
    assert granted.results[0].index_version == "idx-replay-T"
