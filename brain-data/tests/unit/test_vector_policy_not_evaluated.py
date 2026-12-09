"""Тест 4.2 CH-012: эмбеддинг не стартует без решения политики (негативный).

Ровно один тест на Scenario «Эмбеддинг не стартует без решения политики
(негативный)» спеки vectorization-runtime (INV-DATA-010, MUST). Политика
оценивается ДО трансформации: шаг Batch Embedding без предъявленного
``PolicyDecision`` отвергается ``BrainFault`` типа ``vector.policy_not_evaluated``,
и ни один вектор не записан. Тест доводит состояние пайплайна до Batch Embedding
без вынесенного решения (шаги Policy/PII Filter пропущены) и проверяет отказ
границы и пустой writer. Юнит: живой источник/pgvector не нужен.
"""

from __future__ import annotations

import pytest
from _pipeline_fixtures import (
    CHUNKER_VERSION,
    STRATEGY,
    TENANT,
    build_pipeline,
    make_request,
    make_source,
)
from brain_fabric import FaultError, TenantScope

from brain_data import SchemaAwareRowEmbedding, StubEmbeddingModel
from brain_data.application.vectorization import _PipelineState, _RunScope


def test_batch_embedding_without_policy_decision_rejected() -> None:
    """Scenario: Эмбеддинг не стартует без решения политики (негативный).

    WHEN пайплайн доходит до Batch Embedding, но ``PolicyDecision`` не вынесен —
    THEN операция отвергается ``BrainFault`` типа ``vector.policy_not_evaluated``
    — AND ни один вектор не записан.
    """
    pipeline, writer, _audit, _engine = build_pipeline()
    source = make_source(row_count=3)

    # Состояние доведено до Batch Embedding, но решение политики НЕ вынесено
    # (Policy/PII Filter пропущены) — прямое нарушение порядка INV-DATA-010.
    state = _PipelineState()
    state.decision = None
    state.allowed_columns = source.schema_columns
    strategy = SchemaAwareRowEmbedding(version=CHUNKER_VERSION)
    state.representations = tuple(
        strategy.represent(row.values, state.allowed_columns) for row in source.rows
    )
    run = _RunScope(
        request=make_request(),
        source=source,
        scope=TenantScope.for_tenant(TENANT),
        strategy=strategy,
        model=StubEmbeddingModel(),
        state=state,
    )

    with pytest.raises(FaultError) as excinfo:
        pipeline._embed_write_batch(run, 0)

    assert excinfo.value.fault.type == "vector.policy_not_evaluated"
    # Ни один вектор не записан: writer пуст, состояние без записей.
    assert writer.count("customers_vec") == 0
    assert state.written_by_batch == {}
    assert strategy.strategy_name == STRATEGY
