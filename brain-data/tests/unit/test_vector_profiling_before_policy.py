"""Тест 2.1 change-vectorization-gate-order: профилирование не стартует без политики.

Ровно один тест на Scenario «Профилирование не выполняется до решения политики»
спеки vectorization-runtime (INV-DATA-010, MODIFIED, ревью v1.5). Профилирование —
тоже обработка содержимого: Semantic Profiler без предъявленного ``PolicyDecision``
отвергается ``BrainFault`` типа ``vector.policy_not_evaluated``, и ни одна
характеристика содержимого не вычислена и не сохранена. Тест доводит состояние
пайплайна до Semantic Profiler без вынесенного решения (шаги Policy/PII Filter
пропущены) и проверяет отказ границы и неизменность состояния. Юнит: живой
источник/pgvector не нужен.
"""

from __future__ import annotations

import pytest
from _pipeline_fixtures import (
    TENANT,
    build_pipeline,
    make_context,
    make_request,
    make_source,
)
from brain_fabric import FaultError, TenantScope

from brain_data import SchemaAwareRowEmbedding, StubEmbeddingModel
from brain_data.application.vectorization import _PipelineState, _RunScope

CHUNKER_VERSION = "cv1"


def test_semantic_profiler_without_policy_decision_rejected() -> None:
    """Scenario: Профилирование не выполняется до решения политики (негативный).

    WHEN пайплайн доходит до Semantic Profiler, но ``PolicyDecision`` не вынесен —
    THEN шаг отвергается ``BrainFault`` типа ``vector.policy_not_evaluated`` —
    AND ни одна характеристика содержимого не вычислена и не сохранена.
    """
    pipeline, writer, _audit, _engine = build_pipeline()
    source = make_source(row_count=3)

    # Состояние доведено до Semantic Profiler (кандидаты отобраны резолвером),
    # но решение политики НЕ вынесено (Policy/PII Filter пропущены) — прямое
    # нарушение порядка INV-DATA-010: обработка содержимого до политики.
    state = _PipelineState()
    state.candidate_columns = source.schema_columns
    state.decision = None
    run = _RunScope(
        request=make_request(),
        source=source,
        scope=TenantScope.for_tenant(TENANT),
        strategy=SchemaAwareRowEmbedding(version=CHUNKER_VERSION),
        model=StubEmbeddingModel(),
        state=state,
    )

    with pytest.raises(FaultError) as excinfo:
        pipeline._step_profile(run, make_context())

    assert excinfo.value.fault.type == "vector.policy_not_evaluated"
    # Ни одна характеристика содержимого не вычислена: состояние без представлений,
    # без допущенных колонок, без записей; writer пуст.
    assert state.representations == ()
    assert state.allowed_columns == ()
    assert state.written_by_batch == {}
    assert writer.count("customers_vec") == 0


def test_schema_analyzer_without_policy_decision_rejected() -> None:
    """Schema Analyzer тоже не стартует без решения политики (тот же guard).

    Schema Analyzer предшествует Semantic Profiler в новом порядке; он также —
    обработка содержимого и требует вынесенного ``PolicyDecision`` (INV-DATA-010).
    """
    pipeline, _writer, _audit, _engine = build_pipeline()
    source = make_source(row_count=3)

    state = _PipelineState()
    state.candidate_columns = source.schema_columns
    state.decision = None
    run = _RunScope(
        request=make_request(),
        source=source,
        scope=TenantScope.for_tenant(TENANT),
        strategy=SchemaAwareRowEmbedding(version=CHUNKER_VERSION),
        model=StubEmbeddingModel(),
        state=state,
    )

    with pytest.raises(FaultError) as excinfo:
        pipeline._step_analyze(run, make_context())

    assert excinfo.value.fault.type == "vector.policy_not_evaluated"
    assert state.representations == ()
    assert state.allowed_columns == ()
