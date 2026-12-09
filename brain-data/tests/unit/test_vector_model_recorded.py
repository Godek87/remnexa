"""Тест 4.5 CH-012: задача пишет модель и версию; незарегистрированная отвергается.

Ровно один тест на Scenario «Задача записывает модель и версию модели
(INV-DATA-005)» спеки vectorization-runtime (MUST). Две ветки:
* завершённая задача несёт ``model_id`` и ``model_version`` в результате и в
  каждом ``VectorRecord`` (провенанс модели, INV-DATA-005);
* Batch Embedding по незарегистрированной модели отвергается ``BrainFault`` типа
  ``vector.model_unregistered`` — до записи векторов.
Юнит: живой источник/pgvector не нужен.
"""

from __future__ import annotations

import pytest
from _pipeline_fixtures import (
    COLLECTION,
    build_pipeline,
    make_context,
    make_request,
    make_source,
)
from brain_fabric import FaultError


def test_task_records_model_and_version() -> None:
    """Ветка 1: артефакт задачи и каждый ``VectorRecord`` несут модель и версию.

    WHEN задача завершена выбранной моделью — THEN результат и каждая запись
    несут ``model_id`` и ``model_version`` (INV-DATA-005).
    """
    pipeline, writer, _audit, _engine = build_pipeline(
        model_id="stub-embed", model_version="v7", dimension=8
    )
    result = pipeline.run(
        make_request(), make_source(row_count=3), make_context(), model_id="stub-embed"
    )

    assert result.model.model_id == "stub-embed"
    assert result.model.model_version == "v7"
    # Каждая записанная запись несёт модель и версию в embedding-провенансе.
    records = writer.records(COLLECTION)
    assert len(records) == 3
    assert all(r.embedding.model_id == "stub-embed" for r in records)
    assert all(r.embedding.model_version == "v7" for r in records)


def test_unregistered_model_rejected() -> None:
    """Ветка 2: незарегистрированная модель отвергается ``vector.model_unregistered``.

    WHEN Batch Embedding запрошен по незарегистрированной модели — THEN операция
    отвергается ``BrainFault`` типа ``vector.model_unregistered`` — AND ни один
    вектор не записан.
    """
    pipeline, writer, _audit, _engine = build_pipeline(register_model=False)

    with pytest.raises(FaultError) as excinfo:
        pipeline.run(
            make_request(),
            make_source(row_count=3),
            make_context(),
            model_id="ghost-model",
        )

    assert excinfo.value.fault.type == "vector.model_unregistered"
    assert "ghost-model" in excinfo.value.fault.message
    assert writer.count(COLLECTION) == 0
