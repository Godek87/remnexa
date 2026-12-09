"""Тест 6.1 CH-015: изменение несемантической колонки не вызывает перевекторизацию.

Привязка — Scenario «Изменение несемантической колонки не вызывает
перевекторизацию» (Req «Семантический детектор изменений — пропуск незначимого»,
spec.md CH-015). Колонка ``email`` — PII, исключена Policy/PII-фильтром CH-012
из представления ``schema_aware_row_embedding`` — её изменение незначимо (§17:
полная ревекторизация не выполняется без необходимости).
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

from brain_data import DataDelta, SemanticChangeDetector

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def test_nonsemantic_column_change_is_skipped_with_audited_reason(
    tmp_path: Path,
) -> None:
    """Scenario: изменение несемантической колонки не вызывает перевекторизацию.

    WHEN в ``DataDelta`` изменена только колонка ``email`` (отфильтрована
    политикой — не входит в представление ``schema_aware_row_embedding``) —
    THEN ``SemanticChangeDetector.needs_revectorization`` возвращает ``False``,
    пайплайн не запускается и вектор записи не пересчитывается — AND факт skip
    с причиной (какие колонки изменились, почему незначимо) фиксируется в
    аудите.
    """
    harness = build_harness()
    artifact = build_initial(harness, tmp_path)
    records_before = harness.backend.records(COLLECTION)

    previous = {
        "order_id": 1,
        "customer": "alice",
        "note": "loves orders",
        "email": "alice@example.com",
    }
    # Прежнее состояние — снимок ПРИМЕНЁННОГО процессом состояния записи в
    # row_state (рулинг F1: fallback'а на исходный датасет нет; без снимка
    # изменение консервативно значимо — холодный старт перевекторизует по разу).
    harness.row_state.record_row(
        harness.scope, COLLECTION, {"order_id": "1"}, previous, source_epoch="epc_1"
    )
    changed = {**previous, "email": "new-alice@example.com"}

    # Порт-форма детектора напрямую: изменение только PII-колонки незначимо.
    detector = SemanticChangeDetector(
        semantic_columns=("order_id", "customer", "note"),
        known_columns=("order_id", "customer", "note", "email"),
    )
    assert detector.needs_revectorization(previous, changed) is False

    delta = DataDelta(source_epoch="epc_2", rows=(changed,))
    result = harness.service.apply_delta(
        artifact, delta, make_request("source_record_changed"), harness.context
    )

    # Пайплайн не запущен: версия не растёт, векторы коллекции не тронуты.
    assert result is artifact
    assert harness.backend.records(COLLECTION) == records_before
    assert not any(
        record.source_version.snapshot_id == "epc_2"
        for record in harness.backend.records(COLLECTION)
    )

    # Skip зафиксирован в аудите с причиной: какие колонки и почему незначимо.
    skips = [
        record
        for record in harness.audit.records
        if record.after is not None and record.after.get("decision") == "skip"
    ]
    assert len(skips) == 1
    after = skips[0].after
    assert after is not None
    assert after["changed_columns"] == ["email"]
    assert after["insignificant_columns"] == ["email"]
    reason = after["reason"]
    assert isinstance(reason, str)
    assert "несемантические" in reason
