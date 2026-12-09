"""Тест 4.6 CH-012: падение на батче 40 из 100, возобновление с батча 40.

Ровно один тест на Scenario «Падение на батче 40 из 100, возобновление с батча
40» спеки vectorization-runtime (durable DataRun, MUST). Батчи — отдельные
RunStep-чекпоинты (``vector_batch_{n}``, ревью V1): отказ инжектируется в
эффект батча 40 (писатель падает на 40-м upsert), run фиксируется ``failed``;
повторный ``run()`` (тот же детерминированный идемпотентный ключ → тот же
``run_id``) возобновляет исполнение С БАТЧА 40 — батчи 1..39 не повторяются
(ассерты по счётчикам вызовов эмбеддера и писателя: их эффекты зажурналированы
движком). Итоговый набор векторов совпадает с безотказным прогоном (сверка с
чистым прогоном на свежем writer). ``JournalRunEngine`` — эталонная семантика
CH-005 (durability достаточно журнальной). Юнит: живой pgvector не нужен.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from _pipeline_fixtures import (
    CHUNKER_VERSION,
    COLLECTION,
    STRATEGY,
    make_context,
    make_request,
    make_source,
)
from brain_fabric import (
    InMemoryAuditStore,
    InMemoryRunStore,
    JournalRunEngine,
    PolicyRuntime,
    StubPiiClassifier,
)

from brain_data import (
    ChunkingStrategyRegistry,
    EmbeddingModelRegistry,
    InMemoryVectorWriter,
    SchemaAwareRowEmbedding,
    StubEmbeddingModel,
    VectorizationPipeline,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_data import EmbeddingModelRef, VectorRecord

_TOTAL_BATCHES = 100
_FAILING_BATCH = 40  # 1-based: отказ на 40-м батче из 100.


class _FixedClock:
    def now(self) -> datetime:
        return datetime(2026, 9, 4, 12, 0, 0, tzinfo=UTC)


class _CountingModel:
    """Обёртка стаб-энкодера: считает вызовы embed (наблюдаемость повторов)."""

    def __init__(self) -> None:
        self._inner = StubEmbeddingModel()
        self.embed_calls: list[tuple[str, ...]] = []

    @property
    def ref(self) -> EmbeddingModelRef:
        return self._inner.ref

    def embed(self, batch: Sequence[str]) -> tuple[tuple[float, ...], ...]:
        self.embed_calls.append(tuple(batch))
        return self._inner.embed(batch)


class _FlakyWriter:
    """Обёртка in-memory писателя: единожды падает на N-м upsert (инжекция).

    Отказ — в эффекте батча N (шаг ``vector_batch_{N}``): embed батча N уже
    выполнен, запись — нет; шаг не зажурналирован и при возобновлении
    повторяется целиком (контракт RunStep).
    """

    def __init__(self, inner: InMemoryVectorWriter, fail_at_call: int) -> None:
        self._inner = inner
        self._fail_at_call = fail_at_call
        self.upsert_batches: list[tuple[VectorRecord, ...]] = []
        self._failed = False

    def upsert(self, collection: str, batch: Sequence[VectorRecord]) -> None:
        call_number = len(self.upsert_batches) + 1
        if not self._failed and call_number == self._fail_at_call:
            self._failed = True
            msg = f"инжектированный отказ записи на батче {call_number}"
            raise RuntimeError(msg)
        self.upsert_batches.append(tuple(batch))
        self._inner.upsert(collection, batch)

    def build_index(self, collection: str) -> None:
        self._inner.build_index(collection)

    def count(self, collection: str) -> int:
        return self._inner.count(collection)


def _build_pipeline(
    writer: _FlakyWriter | InMemoryVectorWriter, model: _CountingModel
) -> VectorizationPipeline:
    """Собирает пайплайн с батчем в одну строку: 100 строк → 100 батчей."""
    strategies = ChunkingStrategyRegistry()
    strategies.register(STRATEGY, SchemaAwareRowEmbedding(version=CHUNKER_VERSION))
    models = EmbeddingModelRegistry()
    models.register(model)
    pii = StubPiiClassifier()
    return VectorizationPipeline(
        run_engine=JournalRunEngine(store=InMemoryRunStore()),
        policy_runtime=PolicyRuntime(policy_id="vec_policy", pii_classifier=pii),
        pii_classifier=pii,
        strategy_registry=strategies,
        model_registry=models,
        writer=writer,
        audit=InMemoryAuditStore(),
        clock=_FixedClock(),
        batch_size=1,
    )


def test_run_fails_at_batch_40_resumes_from_batch_40() -> None:
    """Scenario: падение на батче 40 из 100, возобновление с батча 40.

    WHEN ``DataRun`` падает после успешной записи 39 батчей из 100 (отказ
    инжектирован в эффект батча 40) и перезапускается — THEN run возобновляется
    с батча 40, не перезаписывая ранее записанные векторы заново по значению
    (батчи 1..39 не повторялись: эмбеддер и писатель их больше не видели —
    шаги зажурналированы) — AND итоговый набор векторов совпадает с набором
    безотказного прогона.
    """
    model = _CountingModel()
    flaky = _FlakyWriter(InMemoryVectorWriter(), fail_at_call=_FAILING_BATCH)
    pipeline = _build_pipeline(flaky, model)
    request = make_request()
    source = make_source(row_count=_TOTAL_BATCHES)
    context = make_context()

    # Прогон 1: отказ в эффекте батча 40 — run падает, состояние failed
    # пробрасывается вызывающему (JournalRunEngine фиксирует и re-raise).
    with pytest.raises(RuntimeError, match="инжектированный отказ"):
        pipeline.run(request, source, context, model_id="stub-embed")

    # До падения записано ровно 39 батчей; батч 40 эмбеддирован, но не записан.
    assert len(flaky.upsert_batches) == _FAILING_BATCH - 1
    assert flaky.count(COLLECTION) == _FAILING_BATCH - 1
    assert len(model.embed_calls) == _FAILING_BATCH

    # Прогон 2 (перезапуск): тот же детерминированный идемпотентный ключ → тот
    # же run_id; движок пропускает зажурналированные шаги (батчи 1..39).
    result = pipeline.run(request, source, context, model_id="stub-embed")

    # Возобновление С БАТЧА 40: первый upsert после падения — записи батча 40
    # (строка с индексом 39), батчи 1..39 писателю больше не предъявлялись.
    resumed_first = flaky.upsert_batches[_FAILING_BATCH - 1]
    assert resumed_first[0].source.primary_key == {"customer_id": "39"}

    # Батчи 1..39 не повторялись: эмбеддер видел 100 + 1 батчей (батч 40 —
    # дважды: прерванный шаг повторяется целиком, контракт RunStep), писатель —
    # 100 успешных upsert (39 до падения + 61 с батча 40).
    assert len(model.embed_calls) == _TOTAL_BATCHES + 1
    assert model.embed_calls[_FAILING_BATCH] == model.embed_calls[_FAILING_BATCH - 1]
    assert len(flaky.upsert_batches) == _TOTAL_BATCHES

    # Итог совпадает с безотказным прогоном: те же vector_id и значения.
    clean_writer = InMemoryVectorWriter()
    clean = _build_pipeline(clean_writer, _CountingModel())
    clean_result = clean.run(request, source, context, model_id="stub-embed")

    inner = flaky._inner
    assert inner.count(COLLECTION) == _TOTAL_BATCHES
    assert inner.records(COLLECTION) == clean_writer.records(COLLECTION)

    # Результат возобновлённого прогона полон (журнал + состояние прогона):
    # все 100 векторов, run завершён.
    assert len(result.vectors) == _TOTAL_BATCHES
    assert {v.vector_id for v in result.vectors} == {
        v.vector_id for v in clean_result.vectors
    }
    assert result.provenance is not None
    assert result.provenance.inputs == clean_result.provenance.inputs  # type: ignore[union-attr]
