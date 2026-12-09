"""Тест fix-раунда 2 CH-015 (F2): out-of-order CDC по ЖИВОЙ записи.

Рантайм-зонд ревьюера: запись со состоянием epc_2 получала поздний ивент epc_0
→ chunk-diff удалял epc_2-chunk как «осиротевший», в индексе оставался epc_0
(«ancient» вытеснял «newest»), row_state регрессировал. Рулинг F2: доминирование
и для upsert — инкремент с ключом строго СТАРШЕ текущего состояния записи не
перезаписывает более новое (тот же компаратор CH-014, симметрично
невоскрешению); симметрично защищено и out-of-order-удаление.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _revectorization_fixtures import (
    COLLECTION,
    build_harness,
    build_initial,
    make_request,
)

from brain_data import DataDelta, VectorProjectionArtifact

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def test_out_of_order_delta_does_not_regress_live_record(tmp_path: Path) -> None:
    """Fix F2: поздний инкремент не вытесняет более новое состояние записи.

    WHEN запись 1 доведена дельтой до состояния epc_2, затем приходит
    out-of-order дельта epc_0 (строго старше) с иными значениями — THEN поздний
    инкремент отбрасывается: в индексе остаётся chunk epc_2, версия артефакта
    не растёт, snapshot состояния записи не регрессирует; факт отражён в аудите
    как out-of-order skip — AND out-of-order УДАЛЕНИЕ (epc_0) также не сносит
    более новое состояние: chunks записи целы, запись видима.
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)
    request = make_request("source_record_changed")
    base = {"order_id": 1, "note": "loves orders", "email": "alice@example.com"}

    # Состояние записи 1 доведено до epc_2.
    current = harness.service.apply_delta(
        artifact,
        DataDelta(source_epoch="epc_2", rows=({**base, "customer": "alice v2"},)),
        request,
        harness.context,
    )
    assert isinstance(current, VectorProjectionArtifact)

    def _chunks_1() -> list[str]:
        return [
            record.source_version.snapshot_id
            for record in harness.backend.records(COLLECTION)
            if record.source.primary_key == {"order_id": "1"}
        ]

    assert _chunks_1() == ["epc_2"]

    # Out-of-order инкремент epc_0 (строго старше состояния epc_2) — отброшен:
    # «ancient» не вытесняет «newest» ни в индексе, ни в row_state.
    stale = harness.service.apply_delta(
        current,
        DataDelta(source_epoch="epc_0", rows=({**base, "customer": "ancient"},)),
        request,
        harness.context,
    )
    assert stale is current  # версия не выросла — пайплайн не запускался
    assert _chunks_1() == ["epc_2"]
    snapshot = harness.row_state.latest_row(
        harness.scope, COLLECTION, {"order_id": "1"}
    )
    assert snapshot is not None
    assert snapshot.source_epoch == "epc_2"
    assert snapshot.row["customer"] == "alice v2"
    ooo_skips = [
        record
        for record in harness.audit.records
        if record.after is not None
        and record.after.get("decision") == "skip"
        and "out-of-order" in str(record.after.get("reason"))
    ]
    assert len(ooo_skips) == 1

    # Out-of-order удаление (epc_0 строго старше состояния epc_2) — отброшено:
    # физическая чистка не сносит более новые chunks, запись остаётся в индексе.
    harness.service.apply_delta(
        current,
        DataDelta(source_epoch="epc_0", deleted=({"order_id": "1"},)),
        request,
        harness.context,
    )
    assert _chunks_1() == ["epc_2"]

    # Граница: инкремент с ключом РАВНЫМ состоянию (epc_2) не отбрасывается —
    # идемпотентный повтор/коррекция того же снапшота легитимны (dupe-skip
    # решает детектор по значениям, не guard порядка).
    corrected = harness.service.apply_delta(
        current,
        DataDelta(source_epoch="epc_2", rows=({**base, "customer": "alice v2b"},)),
        request,
        harness.context,
    )
    assert isinstance(corrected, VectorProjectionArtifact)
    assert corrected.version == current.version + 1
    assert _chunks_1() == ["epc_2"]
