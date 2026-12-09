"""Тест 4.3 CH-012: PII-колонка при запрете политики не векторизуется.

Ровно один тест на Scenario «PII-колонка при запрете политики не векторизуется»
спеки vectorization-runtime. Датасет содержит колонку, классифицированную
``StubPiiClassifier`` как PII; представление строки
(``schema_aware_row_embedding``) не содержит этой колонки — вектор построен
только по допущенным колонкам. Факт исключения зафиксирован в ``PolicyDecision``
и в аудите (``InMemoryAuditStore``). Юнит: живой источник/pgvector не нужен.
"""

from __future__ import annotations

from _pipeline_fixtures import (
    COLLECTION,
    SCHEMA_COLUMNS,
    TENANT,
    build_pipeline,
    make_context,
    make_request,
    make_source,
)
from brain_fabric import TenantScope


def test_pii_column_excluded_from_representation_and_audited() -> None:
    """Scenario: PII-колонка при запрете политики не векторизуется.

    WHEN датасет содержит PII-колонку ``email`` — THEN представление строки не
    содержит её, вектор построен по допущенным колонкам — AND факт исключения
    зафиксирован в ``PolicyDecision`` и в аудите.
    """
    pipeline, writer, audit, _engine = build_pipeline(pii_columns=("email",))
    source = make_source(row_count=3)
    context = make_context()

    result = pipeline.run(make_request(), source, context, model_id="stub-embed")

    # Допущенные колонки — все, кроме PII ``email`` (в порядке схемы).
    expected_allowed = tuple(c for c in SCHEMA_COLUMNS if c != "email")
    assert result.allowed_columns == expected_allowed
    assert "email" not in result.allowed_columns

    # Представление строки построено только по допущенным колонкам — PII нет.
    strategy = pipeline._strategies.resolve("schema_aware_row_embedding")
    representation = strategy.represent(source.rows[0].values, result.allowed_columns)
    assert "email" not in representation
    assert "customer_id" in representation

    # Вектор построен и записан (по вектору на запись), размерность модели.
    assert writer.count(COLLECTION) == 3
    assert all(len(v.values) == 8 for v in result.vectors)

    # Факт исключения зафиксирован в аудите (InMemoryAuditStore): after несёт
    # excluded_columns с ``email``.
    scope = TenantScope.for_tenant(TENANT)
    records = audit.read(scope)
    assert len(records) == 1
    after = records[0].after
    assert after is not None
    excluded = after["excluded_columns"]
    assert isinstance(excluded, list)
    assert "email" in excluded
