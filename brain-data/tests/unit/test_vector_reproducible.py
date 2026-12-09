"""Тест 4.7 CH-012: повтор задачи с теми же версиями даёт тот же результат.

Ровно один тест на Scenario «Повтор задачи с теми же версиями даёт тот же
результат (INV-DATA-006)» спеки vectorization-runtime (MUST). Задача запущена
дважды на одном снапшоте датасета с теми же ``chunker_version`` и
``model_version`` (детерминированный ``StubEmbeddingModel``): оба прогона дают
идентичный набор ``vector_id`` и значений векторов (сверка через контрольную
сумму сериализованных записей). Юнит: живой источник/pgvector не нужен.
"""

from __future__ import annotations

import hashlib
import json
from typing import TYPE_CHECKING

from _pipeline_fixtures import (
    COLLECTION,
    build_pipeline,
    make_context,
    make_request,
    make_source,
)

if TYPE_CHECKING:
    from brain_data import VectorRecord


def _checksum(records: tuple[VectorRecord, ...]) -> str:
    """Контрольная сумма набора записей: канонический JSON, отсортировано по id."""
    ordered = sorted(records, key=lambda r: r.vector_id)
    payload = json.dumps(
        [r.model_dump(mode="json") for r in ordered],
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def test_two_runs_same_versions_identical() -> None:
    """Scenario: повтор задачи с теми же версиями даёт тот же результат.

    WHEN задача запущена дважды на одном снапшоте с теми же chunker_version и
    model_version (детерминированный энкодер) — THEN оба прогона дают идентичный
    набор ``vector_id`` и значений векторов.
    """
    # Два независимых прогона с идентичными версиями и снапшотом источника.
    pipeline_a, writer_a, _aa, _ea = build_pipeline(
        model_id="stub-embed", model_version="v1"
    )
    result_a = pipeline_a.run(
        make_request(), make_source(row_count=5), make_context(), model_id="stub-embed"
    )

    pipeline_b, writer_b, _ab, _eb = build_pipeline(
        model_id="stub-embed", model_version="v1"
    )
    result_b = pipeline_b.run(
        make_request(), make_source(row_count=5), make_context(), model_id="stub-embed"
    )

    # Идентичный набор vector_id.
    ids_a = sorted(v.vector_id for v in result_a.vectors)
    ids_b = sorted(v.vector_id for v in result_b.vectors)
    assert ids_a == ids_b

    # Идентичные значения векторов (детерминированный энкодер).
    by_id_a = {v.vector_id: v.values for v in result_a.vectors}
    by_id_b = {v.vector_id: v.values for v in result_b.vectors}
    assert by_id_a == by_id_b

    # Артефакт идентичен по контрольной сумме сериализованных записей.
    checksum_a = _checksum(writer_a.records(COLLECTION))
    checksum_b = _checksum(writer_b.records(COLLECTION))
    assert checksum_a == checksum_b


def test_different_model_version_changes_result() -> None:
    """Контроль: смена ``model_version`` меняет ``vector_id`` (версия — часть ключа).

    Подтверждает, что идентичность прогонов обусловлена именно версиями: другой
    ``model_version`` даёт другой набор ``vector_id`` (воспроизводимость привязана
    к версиям, INV-DATA-006).
    """
    pipeline_a, _wa, _aa, _ea = build_pipeline(model_version="v1")
    result_a = pipeline_a.run(
        make_request(), make_source(row_count=2), make_context(), model_id="stub-embed"
    )
    pipeline_b, _wb, _ab, _eb = build_pipeline(model_version="v2")
    result_b = pipeline_b.run(
        make_request(), make_source(row_count=2), make_context(), model_id="stub-embed"
    )
    ids_a = {v.vector_id for v in result_a.vectors}
    ids_b = {v.vector_id for v in result_b.vectors}
    assert ids_a.isdisjoint(ids_b)
