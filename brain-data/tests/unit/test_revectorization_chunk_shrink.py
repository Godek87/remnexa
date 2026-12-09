"""Тест 6.7 CH-015: укорачивание записи (N→M<N) удаляет осиротевшие chunks.

Привязка — Scenario «Укорачивание записи удаляет осиротевшие старые chunks»
(Req «Уменьшение числа chunks не оставляет старые chunks», spec.md CH-015).
Chunk-diff — рулинг 1: осиротевшие вычисляются как разность множеств
``vector_id`` записи (старый набор минус новый); детерминизм набора закреплён
повтором той же дельты (одна запись + одна strategy/model → один и тот же
набор ``vector_id``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _revectorization_fixtures import (
    COLLECTION,
    DIMENSION,
    MODEL_ID,
    build_harness,
    build_initial,
    make_request,
)

from brain_data import (
    DataDelta,
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def _legacy_chunk(vector_id: str, snapshot_id: str) -> VectorRecord:
    """Второй chunk записи 1 прежней эпохи (до CH-015 старые не чистились)."""
    return VectorRecord(
        vector_id=vector_id,
        values=(1.0,) + (0.0,) * (DIMENSION - 1),
        source=VectorSource(
            system="postgresql",
            database="public",
            table="orders",
            primary_key={"order_id": "1"},
        ),
        source_version=VectorSourceVersion(snapshot_id=snapshot_id),
        transformation=VectorTransformation(
            strategy="schema_aware_row_embedding", chunker_version="cv0"
        ),
        embedding=VectorEmbedding(
            model_id=MODEL_ID, model_version="v1", dimension=DIMENSION
        ),
    )


def test_record_shrink_deletes_orphaned_chunks(tmp_path: Path) -> None:
    """Scenario: укорачивание записи удаляет осиротевшие старые chunks.

    WHEN запись, ранее давшая N=2 chunks, изменяется так, что даёт M=1 chunk —
    THEN после инкремента у записи ровно M векторов; N−M прежних ``vector_id``
    удалены из бэкенда — AND ни один осиротевший старый chunk не появляется в
    последующей выдаче поиска (CH-014 читает согласованный набор); набор
    ``vector_id`` записи детерминирован (рулинг 1 — повтор той же дельты даёт
    тот же набор).
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)  # снапшот epc_1: 1 chunk записи

    # Запись 1 несёт N=2 chunks прежних эпох (второй — legacy до CH-015).
    harness.backend.upsert(COLLECTION, (_legacy_chunk("legacy-chunk-order1", "epc_0"),))
    old_ids = {
        record.vector_id
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "1"}
    }
    assert len(old_ids) == 2  # N=2

    changed = {
        "order_id": 1,
        "customer": "alice shortened",
        "note": "loves orders",
        "email": "alice@example.com",
    }
    delta = DataDelta(source_epoch="epc_2", rows=(changed,))
    request = make_request("source_record_changed")
    refreshed = harness.service.apply_delta(artifact, delta, request, harness.context)

    # После инкремента у записи ровно M=1 вектор; N−M=2 прежних удалены.
    new_ids = sorted(
        record.vector_id
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "1"}
    )
    assert len(new_ids) == 1  # M=1
    all_ids = {record.vector_id for record in harness.backend.records(COLLECTION)}
    assert not (old_ids & all_ids)  # осиротевших N−M нет в бэкенде

    # Осиротевший chunk не может попасть в выдачу: точный поиск по всей
    # коллекции не возвращает ни один из прежних vector_id записи.
    hits = harness.backend.search(
        COLLECTION, (1.0,) + (0.0,) * (DIMENSION - 1), 10, metric="cosine"
    )
    assert not (old_ids & {hit.backend_id for hit in hits})

    # Детерминизм набора vector_id записи (рулинг 1): повтор той же дельты при
    # той же strategy/model даёт ТОТ ЖЕ набор — diff вычислим воспроизводимо.
    # Через сервис повтор — подлинный дубликат (skip по снимку row_state, F1),
    # набор не меняется; прямой повтор refresh CH-012 закрепляет детерминизм
    # самого пайплайна (тот же вход → тот же вывод vector_id, upsert идемпотентен).
    harness.service.apply_delta(refreshed, delta, request, harness.context)
    harness.projection_for(MODEL_ID).refresh(
        refreshed, DataDelta(source_epoch="epc_2", rows=(changed,))
    )
    repeat_ids = sorted(
        record.vector_id
        for record in harness.backend.records(COLLECTION)
        if record.source.primary_key == {"order_id": "1"}
    )
    assert repeat_ids == new_ids

    # Артефакт несёт честный счётчик после чистки (3 записи — 3 вектора).
    assert harness.backend.count(COLLECTION) == 3
