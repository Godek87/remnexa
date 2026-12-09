"""Оркестратор векторизации: порты, реестры, стратегия, пайплайн (CH-012).

Векторизация — application-сервис :class:`VectorizationPipeline`: 13 явных шагов
одного оркестратора (design.md решение 2), исполняемых как ``DataRun`` через порт
``RunEngine`` (CH-005). Порядок фиксирован; Policy Filter (шаг 2) и PII Filter
(шаг 3) стоят СРАЗУ после Dataset Resolver — ДО Schema Analyzer/Semantic Profiler
и Batch Embedding: политика оценивается до ЛЮБОЙ обработки содержимого (ревью
v1.5, INV-DATA-010). Тяжёлые энкодеры за портом :class:`EmbeddingModel` (адаптеры в
infrastructure/за extra ``embeddings``), запись — за портом :class:`VectorWriter`
(идемпотентный upsert по ``vector_id``). Реестры стратегий/моделей — паттерн
``ProjectionTypeRegistry`` (CH-011) / ``EventTypeRegistry`` (CH-001):
незарегистрированная стратегия → ``vector.strategy_unregistered``,
незарегистрированная модель → ``vector.model_unregistered``.

Батчи — отдельные RunStep-чекпоинты (ревью V1, Important): шаги 9–10 (Batch
Embedding + Vector Writer) нарезаны на шаги ``vector_batch_{n}`` — по одному
объединённому шагу на батч, определение run строится динамически по числу
батчей входа. Контракт RunStep (CH-005): прерванный шаг повторяется целиком,
поэтому честное «возобновление с батча N» требует шаг-на-батч — упавший run при
повторном ``submit`` с тем же идемпотентным ключом возобновляется с батча N, не
переисполняя эмбеддинг батчей 1..N-1 (их шаги зажурналированы). Upsert
идемпотентен по ``vector_id`` — повтор прерванного батча безопасен.

Слоистость (§20): оркестратор живёт в application и зависит только от портов —
``RunEngine`` (CH-005), ``PolicyRuntime`` / ``PiiClassifier`` (CH-003), реестров
стратегий/моделей, ``EmbeddingModel`` / ``VectorWriter``, аудита и часов. Тяжёлое
(энкодеры, драйвер pgvector) — за адаптерами; оркестратор их не импортирует.
"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Protocol

from brain_fabric.application.policy_runtime import prepare_transformation
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.domain.run import RunDefinition, RunStep
from brain_fabric.domain.scope import TenantScope

from brain_data.domain.vectorization import (
    ChunkingStrategyRef,
    EmbeddingModelRef,
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from brain_fabric.application.policy_runtime import PiiClassifier, PolicyRuntime
    from brain_fabric.application.run_engine import RunEngine
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.policy import PolicyDecision

    from brain_data.application.registry import AuditSink, Clock
    from brain_data.domain.vectorization import VectorizationRequest


# --------------------------------------------------------------------------- #
# Порты (2.1)
# --------------------------------------------------------------------------- #


class EmbeddingModel(Protocol):
    """Порт модели эмбеддингов: батч текстов → батч векторов (design.md решение 4).

    Тяжёлые энкодеры (``sentence-transformers`` и т. п.) НЕ в ядре — за адаптером
    в infrastructure/за extra ``embeddings`` (INV-ML-001-дух). Референс для тестов
    — детерминированный ``StubEmbeddingModel``. Модель объявляет свою ссылку
    (id + версия + размерность): её несёт каждая запись (INV-DATA-005).
    """

    @property
    def ref(self) -> EmbeddingModelRef:
        """Ссылка модели: id + версия + размерность (INV-DATA-005)."""
        ...

    def embed(self, batch: Sequence[str]) -> tuple[tuple[float, ...], ...]:
        """Кодирует батч представлений строк в батч векторов.

        Детерминизм (INV-DATA-006): при фиксированной ``model_version`` один и тот
        же вход даёт один и тот же вектор. Длина каждого вектора равна
        ``ref.dimension``.
        """
        ...


class VectorWriter(Protocol):
    """Порт записи векторов: идемпотентный upsert по ``vector_id`` (design.md 5).

    Минимальный порт под pgvector-референс (НЕ полный ``VectorBackend`` — тот в
    CH-013): ``upsert`` (идемпотентно по ``vector_id`` — повтор батча при
    возобновлении ``DataRun`` безопасен), ``build_index`` (ANN дефолтными
    параметрами MVP), ``count``.
    """

    def upsert(self, collection: str, batch: Sequence[VectorRecord]) -> None:
        """Записывает (upsert) батч векторов идемпотентно по ``vector_id``."""
        ...

    def build_index(self, collection: str) -> None:
        """Строит ANN-индекс коллекции дефолтными параметрами MVP."""
        ...

    def count(self, collection: str) -> int:
        """Возвращает число векторов в коллекции."""
        ...


# --------------------------------------------------------------------------- #
# Реестры (2.2)
# --------------------------------------------------------------------------- #


class RowRepresentationStrategy(Protocol):
    """Порт стратегии представления строки: допущенные колонки → текст.

    Стратегия строит воспроизводимое текстовое представление строки по
    допущенным (после Policy/PII Filter) колонкам. Несёт версию чанкера
    (:attr:`version`) — часть ключа воспроизводимости (INV-DATA-006).
    """

    @property
    def version(self) -> str:
        """Версия чанкера (ключ воспроизводимости INV-DATA-006)."""
        ...

    def represent(self, row: dict[str, object], allowed_columns: Sequence[str]) -> str:
        """Строит текст представления строки по допущенным колонкам."""
        ...


class SchemaAwareRowEmbedding:
    """Стратегия ``schema_aware_row_embedding`` (2.3, design.md решение 8).

    Строка БД не конкатенируется наивно: представление — текст вида
    ``<column>: <value>`` по допущенным (после Policy/PII Filter) колонкам, в
    стабильном порядке колонок схемы, разделённый переводом строки. Стабильный
    порядок + версия чанкера делают вектор воспроизводимым (INV-DATA-006) и
    объяснимым, а исключение PII-колонки — наблюдаемым в самом представлении
    (её пары ``<column>: <value>`` в тексте нет).
    """

    strategy_name = "schema_aware_row_embedding"

    def __init__(self, *, version: str) -> None:
        """Принимает версию чанкера явной зависимостью (ключ воспроизводимости)."""
        self._version = version

    @property
    def version(self) -> str:
        """Версия чанкера (ключ воспроизводимости INV-DATA-006)."""
        return self._version

    def represent(self, row: dict[str, object], allowed_columns: Sequence[str]) -> str:
        """Строит ``<column>: <value>`` по допущенным колонкам в порядке схемы.

        Порядок колонок берётся из ``allowed_columns`` (порядок схемы,
        отфильтрованный политикой) — стабилен, поэтому представление
        воспроизводимо. Колонки, исключённой политикой/PII, в тексте нет.

        Args:
            row: строка датасета (колонка → значение).
            allowed_columns: допущенные колонки в стабильном порядке схемы.

        Returns:
            Текст представления строки (пары ``<column>: <value>``, по одной на
            строку текста).
        """
        return "\n".join(f"{column}: {row.get(column)!r}" for column in allowed_columns)


class ChunkingStrategyRegistry:
    """Реестр стратегий чанкинга (тип + версия), паттерн реестров brain-fabric.

    Единственная точка истины о том, какие стратегии представления строки умеет
    система. Разрешение по незарегистрированной стратегии отвергается
    ``vector.strategy_unregistered`` — до какого-либо построения. Регистрация
    иммутабельна: повторная другой реализацией — ошибка программирования.
    """

    def __init__(self) -> None:
        """Создаёт пустой реестр стратегий."""
        self._strategies: dict[str, RowRepresentationStrategy] = {}

    def register(self, name: str, strategy: RowRepresentationStrategy) -> None:
        """Регистрирует стратегию представления строки под её именем.

        Raises:
            ValueError: имя уже зарегистрировано другой реализацией —
                иммутабельность записей реестра.
        """
        existing = self._strategies.get(name)
        if existing is not None and existing is not strategy:
            msg = (
                f"стратегия {name!r} уже зарегистрирована другой реализацией; "
                "перерегистрация запрещена"
            )
            raise ValueError(msg)
        self._strategies[name] = strategy

    def registered(self) -> tuple[str, ...]:
        """Возвращает зарегистрированные имена в детерминированном порядке."""
        return tuple(sorted(self._strategies))

    def resolve(self, name: str) -> RowRepresentationStrategy:
        """Возвращает стратегию по имени или отвергает незарегистрированную.

        Raises:
            FaultError: ``vector.strategy_unregistered`` — стратегия не
                зарегистрирована; сообщение перечисляет зарегистрированные.
        """
        strategy = self._strategies.get(name)
        if strategy is None:
            registered = ", ".join(self.registered()) or "нет"
            raise_fault(
                "vector.strategy_unregistered",
                f"стратегия чанкинга не зарегистрирована: {name!r}; "
                f"зарегистрированные: {registered}",
            )
        return strategy


class EmbeddingModelRegistry:
    """Реестр моделей эмбеддингов (id + версия + размерность), паттерн реестров.

    Точка истины о допустимых моделях. Batch Embedding по незарегистрированной
    модели отвергается ``vector.model_unregistered`` (INV-DATA-005) — до записи
    векторов. Регистрация иммутабельна.
    """

    def __init__(self) -> None:
        """Создаёт пустой реестр моделей."""
        self._models: dict[str, EmbeddingModel] = {}

    def register(self, model: EmbeddingModel) -> None:
        """Регистрирует модель эмбеддингов под её ``model_id``.

        Raises:
            ValueError: ``model_id`` уже зарегистрирован другой реализацией —
                иммутабельность записей реестра.
        """
        model_id = model.ref.model_id
        existing = self._models.get(model_id)
        if existing is not None and existing is not model:
            msg = (
                f"модель {model_id!r} уже зарегистрирована другой реализацией; "
                "перерегистрация запрещена"
            )
            raise ValueError(msg)
        self._models[model_id] = model

    def registered(self) -> tuple[str, ...]:
        """Возвращает зарегистрированные id моделей в детерминированном порядке."""
        return tuple(sorted(self._models))

    def resolve(self, model_id: str) -> EmbeddingModel:
        """Возвращает модель по id или отвергает незарегистрированную.

        Raises:
            FaultError: ``vector.model_unregistered`` — модель не
                зарегистрирована (INV-DATA-005); сообщение перечисляет
                зарегистрированные.
        """
        model = self._models.get(model_id)
        if model is None:
            registered = ", ".join(self.registered()) or "нет"
            raise_fault(
                "vector.model_unregistered",
                f"модель эмбеддингов не зарегистрирована: {model_id!r}; "
                f"зарегистрированные: {registered}",
            )
        return model


# --------------------------------------------------------------------------- #
# Оркестратор (2.4)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class DatasetRow:
    """Строка датасета для векторизации: значения + первичный ключ.

    ``values`` — колонка → значение (по колонкам схемы); ``primary_key`` —
    подмножество ключевых колонок (строкой) для обратной разрешимости вектора к
    строке (INV-DATA-009).
    """

    values: dict[str, object]
    primary_key: dict[str, str]


@dataclass(frozen=True, slots=True)
class VectorizationInput:
    """Разрешённый вход пайплайна: строки датасета, схема, версия источника.

    Резолвится вне оркестратора (шаг Dataset Resolver поставляет его как факт):
    строки материализованного датасета (CH-010), упорядоченные колонки схемы,
    координаты источника и версия источника (снапшот/epoch) для провенанса.
    """

    dataset_id: str
    system: str
    database: str
    table: str
    schema_columns: tuple[str, ...]
    source_version: VectorSourceVersion
    rows: tuple[DatasetRow, ...]


class VectorizationResult:
    """Наблюдаемый результат прогона пайплайна: run_id, векторы, провенанс, аудит.

    Собирается оркестратором по завершении ``DataRun``. Несёт разрешённую модель,
    стратегию и допущенные колонки — фактурные поля для тестов детерминизма
    (INV-DATA-006), провенанса модели (INV-DATA-005) и исключения PII
    (наблюдается в ``allowed_columns`` и в аудите). ``provenance`` — артефакт-
    провенанс задачи, записанный шагом 13 (Lineage Recorder): ``inputs`` несёт
    ``dataset_id`` и ``snapshot_id`` (epoch) источника — по нему артефакт
    векторной проекции разрешим к датасету и снапшоту (INV-DATA-009).
    """

    def __init__(
        self,
        *,
        run_id: str,
        vectors: tuple[VectorRecord, ...],
        model: EmbeddingModelRef,
        chunker: ChunkingStrategyRef,
        allowed_columns: tuple[str, ...],
        provenance: BrainProvenance | None,
    ) -> None:
        """Собирает результат из полей прогона."""
        self.run_id = run_id
        self.vectors = vectors
        self.model = model
        self.chunker = chunker
        self.allowed_columns = allowed_columns
        self.provenance = provenance


class VectorizationPipeline:
    """Оркестратор векторизации: 13 шагов как ``DataRun`` (CH-005, design.md 2).

    Пайплайн строит :class:`RunDefinition` типа ``DataRun`` с шагами-чекпоинтами
    и исполняет его через порт ``RunEngine`` (референс тестов — ``JournalRunEngine``).
    Инвариант порядка (INV-DATA-010, ревью v1.5): Policy Filter и PII Filter стоят
    СРАЗУ после Dataset Resolver — ДО Schema Analyzer, Semantic Profiler и Batch
    Embedding. Любая обработка содержимого (профилирование, анализ, эмбеддинг) без
    предъявленного ``PolicyDecision`` отвергается ``vector.policy_not_evaluated``,
    и ни один вектор не записывается. Запись —
    по батчам через порт ``VectorWriter`` (идемпотентный upsert), поэтому повтор
    батча при возобновлении ``DataRun`` безопасен. Lineage Recorder пишет
    провенанс каждой записи (вектор → строка → версия датасета → снапшот,
    INV-DATA-009).
    """

    def __init__(
        self,
        *,
        run_engine: RunEngine,
        policy_runtime: PolicyRuntime,
        pii_classifier: PiiClassifier,
        strategy_registry: ChunkingStrategyRegistry,
        model_registry: EmbeddingModelRegistry,
        writer: VectorWriter,
        audit: AuditSink,
        clock: Clock,
        batch_size: int = 32,
    ) -> None:
        """Собирает оркестратор из портов CH-003/005 и реестров/писателя.

        Args:
            run_engine: порт исполнителя ``DataRun`` (CH-005).
            policy_runtime: runtime политики (CH-003) — решение ДО трансформации.
            pii_classifier: классификатор PII (CH-003, ``StubPiiClassifier``).
            strategy_registry: реестр стратегий представления строки.
            model_registry: реестр моделей эмбеддингов.
            writer: порт записи векторов (идемпотентный upsert).
            audit: приёмник аудита (факт исключения PII фиксируется в аудите).
            clock: часы — момент провенанса записей и решения.
            batch_size: размер батча Batch Embedding / Vector Writer (чекпоинт).
        """
        self._run_engine = run_engine
        self._policy = policy_runtime
        self._pii = pii_classifier
        self._strategies = strategy_registry
        self._models = model_registry
        self._writer = writer
        self._audit = audit
        self._clock = clock
        self._batch_size = batch_size
        # Состояние прогона по идемпотентному ключу: возобновляемый submit того
        # же run переиспользует накопленное состояние (паритет durability с
        # in-memory журналом JournalRunEngine — см. run()).
        self._states: dict[str, _PipelineState] = {}

    def run(
        self,
        request: VectorizationRequest,
        source: VectorizationInput,
        context: BrainContext,
        *,
        model_id: str,
        idempotency_key: str | None = None,
    ) -> VectorizationResult:
        """Исполняет 13-шаговый пайплайн векторизации как ``DataRun``.

        Порядок шагов фиксирован; Policy/PII Filter — до Batch Embedding
        (INV-DATA-010). Модель и стратегия разрешаются реестрами до записи
        (незарегистрированные → ``vector.model_unregistered`` /
        ``vector.strategy_unregistered``). Итог возобновляемого прогона
        совпадает с безотказным (идемпотентный upsert).

        Возобновляемость (durable DataRun): идемпотентный ключ по умолчанию
        ДЕТЕРМИНИРОВАН по задаче (датасет + снапшот + стратегия + модель +
        коллекция + режим) — упавший run при повторном ``run()`` попадает в тот
        же ``run_id`` и возобновляется с первого незавершённого батча (шаги
        батчей 1..N-1 зажурналированы движком и не переисполняются). Состояние
        прогона кэшируется по ключу в границах процесса — тот же домен
        durability, что и in-memory журнал эталонного ``JournalRunEngine``;
        durable-состояние между процессами — забота DBOS-адаптера (CH-005).

        Args:
            request: вход задачи (§7).
            source: разрешённый вход (строки, схема, версия источника).
            context: контекст вызова (несёт арендатора и провенанс run).
            model_id: id модели эмбеддингов к разрешению в реестре.
            idempotency_key: явный идемпотентный ключ run; ``None`` — вывести
                детерминированно из задачи (возобновляемость по умолчанию).

        Returns:
            :class:`VectorizationResult` — run_id, записанные векторы, модель,
            стратегия, допущенные колонки, провенанс задачи (шаг 13).

        Raises:
            FaultError: ``vector.strategy_unregistered`` / ``vector.model_unregistered``
                — стратегия/модель не зарегистрированы; ``vector.policy_not_evaluated``
                — попытка Batch Embedding без решения политики;
                ``policy.decision_missing`` — решение политики не разрешает.
        """
        scope = TenantScope.from_context(context)
        # Шаги 7–8: Chunking Strategy / Embedding Model Selector — разрешение до
        # какой-либо записи (незарегистрированные отвергаются здесь).
        strategy = self._strategies.resolve(request.strategy)
        model = self._models.resolve(model_id)

        key = idempotency_key or _derive_idempotency_key(request, source, model.ref)
        state = self._states.setdefault(key, _PipelineState())
        definition = self._build_definition(
            request, source, scope, strategy, model, state
        )
        run_id = self._run_engine.submit(definition, context, idempotency_key=key)
        return VectorizationResult(
            run_id=run_id,
            vectors=state.written(),
            model=model.ref,
            chunker=ChunkingStrategyRef(
                strategy=strategy_name_of(strategy, request.strategy),
                version=strategy.version,
            ),
            allowed_columns=tuple(state.allowed_columns),
            provenance=state.provenance,
        )

    def _build_definition(
        self,
        request: VectorizationRequest,
        source: VectorizationInput,
        scope: TenantScope,
        strategy: RowRepresentationStrategy,
        model: EmbeddingModel,
        state: _PipelineState,
    ) -> RunDefinition:
        """Собирает :class:`RunDefinition` типа ``DataRun`` — динамически по батчам.

        Шаги 2–3 (Policy/PII Filter) выносят решение политики и фиксируют
        исключения СРАЗУ после Dataset Resolver — ДО любой обработки содержимого
        (ревью v1.5, INV-DATA-010). Шаги 4–5 (analyze/profile) и 6 (plan) над
        допущенными колонками — отбор векторизуемых колонок; они требуют
        вынесенного решения (guard ``vector.policy_not_evaluated``). Шаги 9–10
        (Batch Embedding + Vector Writer) нарезаны на RunStep-чекпоинты
        ``vector_batch_{n}`` — по одному объединённому шагу на батч (ревью V1,
        Important): число батчей известно после резолва входа (строки датасета
        уже на руках), определение строится по нему. Прерванный батч повторяется
        целиком (контракт RunStep), завершённые батчи зажурналированы и не
        переисполняются — возобновление с батча N честное. Шаги 11–13
        (index/validate/lineage) замыкают run. Эффекты — методы ``_step_*``,
        привязанные к run-параметрам через ``partial``.
        """
        run = _RunScope(
            request=request,
            source=source,
            scope=scope,
            strategy=strategy,
            model=model,
            state=state,
        )
        prefix: tuple[tuple[str, Callable[[_RunScope, BrainContext], None]], ...] = (
            ("dataset_resolver", self._step_resolve),
            ("policy_filter", self._step_policy_filter),
            ("pii_filter", self._step_pii_filter),
            ("schema_analyzer", self._step_analyze),
            ("semantic_profiler", self._step_profile),
            ("projection_planner", self._step_plan),
            ("chunking_strategy", self._step_chunking),
            ("embedding_model_selector", self._step_model_select),
        )
        suffix: tuple[tuple[str, Callable[[_RunScope, BrainContext], None]], ...] = (
            ("index_builder", self._step_index_builder),
            ("validation", self._step_validation),
            ("lineage_recorder", self._step_lineage_recorder),
        )
        batch_count = math.ceil(len(source.rows) / self._batch_size)
        batch_steps = tuple(
            RunStep(
                name=f"vector_batch_{index + 1:05d}",
                effect=partial(self._step_vector_batch, run, index),
            )
            for index in range(batch_count)
        )
        steps = (
            *(
                RunStep(name=name, effect=partial(effect, run))
                for name, effect in prefix
            ),
            *batch_steps,
            *(
                RunStep(name=name, effect=partial(effect, run))
                for name, effect in suffix
            ),
        )
        return RunDefinition(type="DataRun", steps=steps)

    # --- Шаги пайплайна (эффекты ``DataRun``; сигнатура run + context) -------- #

    def _step_resolve(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 1 Dataset Resolver: отбор колонок-кандидатов из входа."""
        run.state.candidate_columns = _select_columns(run.request, run.source)

    def _step_analyze(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 4 Schema Analyzer: отбор векторизуемых колонок (MVP — тождество).

        Обработка содержимого — только после решения политики (INV-DATA-010):
        без вынесенного ``PolicyDecision`` шаг отвергается
        ``vector.policy_not_evaluated``, ни одна характеристика не вычислена.
        """
        _require_policy_decision(run.state, step="Schema Analyzer")
        # MVP: тождество — семантический отбор векторизуемых колонок придёт
        # волной 3; кандидаты резолвера проходят как есть.
        run.state.candidate_columns = tuple(run.state.candidate_columns)

    def _step_profile(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 5 Semantic Profiler: профиль колонок (MVP — над входом резолвера).

        Профилирование — тоже обработка содержимого (ревью v1.5): без вынесенного
        ``PolicyDecision`` шаг отвергается ``vector.policy_not_evaluated``
        (INV-DATA-010), ни одна характеристика содержимого не вычислена.
        """
        _require_policy_decision(run.state, step="Semantic Profiler")
        # MVP: тождество — профилирование типов/кардинальности придёт волной 3.
        run.state.candidate_columns = tuple(run.state.candidate_columns)

    def _step_policy_filter(self, run: _RunScope, context: BrainContext) -> None:
        """Шаг 2 Policy Filter: решение политики до трансформации + аудит.

        PolicyRuntime классифицирует PII и column-level запреты в момент оценки —
        исключённые колонки перечислены в решении. Факт исключения фиксируется
        записью аудита (наблюдаемость исключения PII, спек-сценарий).
        """
        decision = self._policy.evaluate(
            "pre_transform",
            run.scope,
            run.request.dataset_id,
            columns=run.state.candidate_columns,
        )
        record = self._policy.audit_for_decision(
            decision,
            context,
            object_type="vectorization",
            object_id=run.request.dataset_id,
        )
        self._audit.append(run.scope, record)
        run.state.decision = decision

    def _step_pii_filter(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 3 PII Filter: допущенные колонки как вход трансформации (INV-DATA-010).

        PII учтён в решении политики (PolicyRuntime классифицирует PII); шаг 3
        материализует допущенные колонки — исключённые не попадают в представление
        строки. Без решения политики ``prepare_transformation`` отвергает
        ``policy.decision_missing`` (решение обязано предшествовать).
        """
        run.state.allowed_columns = prepare_transformation(
            run.state.decision, run.state.candidate_columns
        )

    def _step_plan(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 6 Projection Planner: ссылка стратегии чанкинга (strategy + версия)."""
        run.state.strategy_ref = ChunkingStrategyRef(
            strategy=strategy_name_of(run.strategy, run.request.strategy),
            version=run.strategy.version,
        )

    def _step_chunking(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 7 Chunking Strategy: представления строк по допущенным колонкам."""
        run.state.representations = tuple(
            run.strategy.represent(row.values, run.state.allowed_columns)
            for row in run.source.rows
        )

    def _step_model_select(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 8 Embedding Model Selector: фиксация ссылки модели (INV-DATA-005)."""
        run.state.model_ref = run.model.ref

    def _step_vector_batch(self, run: _RunScope, index: int, _: BrainContext) -> None:
        """Шаги 9–10 на батч ``index``: Batch Embedding + Vector Writer, чекпоинт.

        Один RunStep — один батч (ревью V1, Important): шаг кодирует батч и
        идемпотентно (upsert по ``vector_id``) пишет его; успешный шаг —
        durable-чекпоинт «батч записан». Прерванный шаг повторяется целиком
        (контракт RunStep) — повтор безопасен благодаря идемпотентности upsert;
        завершённые батчи при возобновлении не переисполняются (журнал движка).
        """
        self._embed_write_batch(run, index)

    def _step_index_builder(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 11 Index Builder: ANN-индекс коллекции дефолтными параметрами MVP."""
        self._writer.build_index(run.request.target_collection)

    def _step_validation(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 12 Validation: покрытие — вектор на каждую допущенную запись."""
        self._validate_coverage(run)

    def _step_lineage_recorder(self, run: _RunScope, _: BrainContext) -> None:
        """Шаг 13 Lineage Recorder: пишет артефакт-провенанс задачи векторизации.

        Реальная запись (ревью V1): :class:`BrainProvenance` с ``inputs`` =
        (``dataset_id``, ``snapshot_id`` epoch источника) и моментом часов —
        фиксируется в результате прогона и переносится в артефакт векторной
        проекции (``VectorProjectionArtifact.provenance``). Версии трансформации
        и модели несёт каждая запись (`transformation`/`embedding`) и результат
        (``model``/``chunker``) — цепочка вектор → строка → версия датасета →
        снапшот разрешима (INV-DATA-009).
        """
        run.state.provenance = BrainProvenance(
            source=f"vectorization:{run.request.dataset_id}",
            producer="brain-data",
            inputs=(run.request.dataset_id, run.source.source_version.snapshot_id),
            created_at=self._clock.now(),
        )
        run.state.lineage_recorded = True

    def _embed_write_batch(self, run: _RunScope, index: int) -> None:
        """Кодирует и пишет один батч; строит provenance-first записи.

        Без предъявленного решения политики шаг отвергается
        ``vector.policy_not_evaluated`` (INV-DATA-010): ни один вектор не
        конструируется и не записывается. Каждая запись несёт полный провенанс
        (source/version/transformation/embedding) — конструирование без него
        невозможно (``vector.provenance_missing``). Результат батча кладётся в
        ``state.written_by_batch[index]`` — идемпотентно по ключу батча (повтор
        шага не удваивает учтённые записи).
        """
        state = run.state
        _require_policy_decision(state, step="Batch Embedding")
        if state.strategy_ref is None:
            msg = "Batch Embedding до Projection Planner: strategy_ref не задан"
            raise RuntimeError(msg)
        transformation = VectorTransformation(
            strategy=state.strategy_ref.strategy,
            chunker_version=run.strategy.version,
        )
        embedding_ref = run.model.ref
        start = index * self._batch_size
        rows = run.source.rows[start : start + self._batch_size]
        texts = state.representations[start : start + self._batch_size]
        vectors = run.model.embed(texts)
        batch = tuple(
            _build_record(row, values, run.source, transformation, embedding_ref)
            for row, values in zip(rows, vectors, strict=True)
        )
        self._writer.upsert(run.request.target_collection, batch)
        state.written_by_batch[index] = batch

    def _validate_coverage(self, run: _RunScope) -> None:
        """Шаг 12: покрытие — вектор на каждую допущенную запись + счётчик бэкенда.

        Два измерения: (1) учтённые батчи прогона покрывают все строки входа
        (включая батчи, записанные до возобновления — состояние прогона
        накапливается по идемпотентному ключу run); (2) счётчик бэкенда:
        в режиме ``full`` коллекция обязана нести ровно по вектору на строку
        (MVP-допущение: полная сборка владеет своей коллекцией), в режиме
        ``incremental`` — не меньше строк дельты. Несовпадение — программная
        ошибка построения, не доменный отказ границы.

        Raises:
            ValueError: покрытие не полно либо счётчик бэкенда разошёлся.
        """
        covered = sum(len(batch) for batch in run.state.written_by_batch.values())
        expected = len(run.source.rows)
        if covered != expected:
            msg = f"покрытие не полно: строк {expected}, векторов {covered}"
            raise ValueError(msg)
        actual = self._writer.count(run.request.target_collection)
        if run.request.mode == "full" and actual != expected:
            msg = (
                f"счётчик бэкенда {actual} не равен числу строк {expected} "
                f"(mode=full: коллекция полной сборки)"
            )
            raise ValueError(msg)
        if run.request.mode == "incremental" and actual < expected:
            msg = (
                f"счётчик бэкенда {actual} меньше числа строк дельты {expected} "
                f"(mode=incremental)"
            )
            raise ValueError(msg)


# --------------------------------------------------------------------------- #
# Вспомогательные функции и внутреннее состояние
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class _RunScope:
    """Неизменяемые параметры одного прогона пайплайна (вход шагов-эффектов).

    Собирается один раз в :meth:`VectorizationPipeline._build_definition` и
    привязывается к каждому шагу через ``partial``: эффекты — методы ``_step_*``
    с сигнатурой ``(run, context)``, поэтому таксономия шагов не растёт вложенными
    замыканиями. Изменяемое состояние прогона держится отдельно в ``state``.
    """

    request: VectorizationRequest
    source: VectorizationInput
    scope: TenantScope
    strategy: RowRepresentationStrategy
    model: EmbeddingModel
    state: _PipelineState


class _PipelineState:
    """Изменяемое состояние прогона между шагами (внутреннее, не публичное).

    Шаги ``DataRun`` — чистые callables без возврата; накопление между ними
    держится здесь. Состояние живёт по идемпотентному ключу run (кэш
    оркестратора): возобновляемый submit того же run видит батчи, записанные до
    падения, — ``written_by_batch`` идемпотентен по номеру батча (повтор
    прерванного шага не удваивает учтённые записи). Наблюдаемые поля
    (``written_by_batch``, ``allowed_columns``, ``provenance``) читаются
    оркестратором для сборки результата.
    """

    def __init__(self) -> None:
        """Создаёт пустое состояние прогона."""
        self.candidate_columns: tuple[str, ...] = ()
        self.allowed_columns: tuple[str, ...] = ()
        self.decision: PolicyDecision | None = None
        self.strategy_ref: ChunkingStrategyRef | None = None
        self.model_ref: EmbeddingModelRef | None = None
        self.representations: tuple[str, ...] = ()
        self.written_by_batch: dict[int, tuple[VectorRecord, ...]] = {}
        self.provenance: BrainProvenance | None = None
        self.lineage_recorded: bool = False

    def written(self) -> tuple[VectorRecord, ...]:
        """Возвращает записанные векторы в порядке батчей (порядке строк входа)."""
        return tuple(
            record
            for index in sorted(self.written_by_batch)
            for record in self.written_by_batch[index]
        )


def _require_policy_decision(state: _PipelineState, *, step: str) -> None:
    """Отвергает обработку содержимого без вынесенного решения политики.

    INV-DATA-010 (ревью v1.5): ЛЮБАЯ обработка содержимого — профилирование,
    анализ схемы, эмбеддинг — не выполняется без предъявленного
    ``PolicyDecision``. Без него шаг отвергается ``vector.policy_not_evaluated``
    до вычисления какой-либо характеристики содержимого: политика/PII стоят сразу
    после Dataset Resolver, поэтому корректный прогон никогда сюда не попадает без
    решения; guard ловит нарушение порядка.

    Raises:
        FaultError: ``vector.policy_not_evaluated`` — решение политики не вынесено.
    """
    if state.decision is None:
        raise_fault(
            "vector.policy_not_evaluated",
            f"{step} без вынесенного PolicyDecision невозможен: обработка "
            "содержимого требует решения политики до трансформации (INV-DATA-010)",
        )


def strategy_name_of(strategy: RowRepresentationStrategy, requested: str) -> str:
    """Возвращает каноническое имя стратегии (у референса — атрибут класса).

    Референс ``SchemaAwareRowEmbedding`` объявляет ``strategy_name``; произвольная
    реализация без него именуется по запросу (``requested``) — имя, под которым
    её разрешил реестр.
    """
    return getattr(strategy, "strategy_name", requested)


def _select_columns(
    request: VectorizationRequest, source: VectorizationInput
) -> tuple[str, ...]:
    """Отбирает колонки-кандидаты: явные из запроса или все колонки схемы.

    Пустой ``request.columns`` = все колонки схемы (в порядке схемы). Явный набор
    сохраняет порядок запроса, но ограничивается существующими колонками схемы.
    """
    if not request.columns:
        return source.schema_columns
    schema_set = set(source.schema_columns)
    return tuple(column for column in request.columns if column in schema_set)


def _build_record(
    row: DatasetRow,
    values: tuple[float, ...],
    source: VectorizationInput,
    transformation: VectorTransformation,
    embedding_ref: EmbeddingModelRef,
) -> VectorRecord:
    """Строит provenance-first ``VectorRecord`` для одной строки (INV-DATA-001/009).

    ``vector_id`` детерминирован по источнику, PK, версии источника, стратегии и
    версии модели — повтор задачи с теми же версиями даёт тот же id
    (INV-DATA-006), а upsert по нему идемпотентен.
    """
    vector_id = _vector_id(row, source, transformation, embedding_ref)
    return VectorRecord(
        vector_id=vector_id,
        values=values,
        source=VectorSource(
            system=source.system,
            database=source.database,
            table=source.table,
            primary_key=row.primary_key,
        ),
        source_version=source.source_version,
        transformation=transformation,
        embedding=VectorEmbedding(
            model_id=embedding_ref.model_id,
            model_version=embedding_ref.model_version,
            dimension=embedding_ref.dimension,
        ),
    )


def _vector_id(
    row: DatasetRow,
    source: VectorizationInput,
    transformation: VectorTransformation,
    embedding_ref: EmbeddingModelRef,
) -> str:
    """Детерминированно выводит ``vector_id`` из провенанса и версий.

    Ключ идемпотентности и воспроизводимости: один и тот же (источник, PK, версия
    источника, стратегия+версия чанкера, модель+версия) → один и тот же id.
    """
    pk = ",".join(f"{key}={row.primary_key[key]}" for key in sorted(row.primary_key))
    version = source.source_version
    return (
        f"{source.system}/{source.database}/{source.table}"
        f"#{pk}@{version.snapshot_id}:{version.lsn or ''}"
        f"|{transformation.strategy}:{transformation.chunker_version}"
        f"|{embedding_ref.model_id}:{embedding_ref.model_version}"
    )


def _derive_idempotency_key(
    request: VectorizationRequest,
    source: VectorizationInput,
    model_ref: EmbeddingModelRef,
) -> str:
    """Детерминированно выводит идемпотентный ключ run из задачи.

    Одна задача (датасет + снапшот источника + стратегия + модель/версия +
    коллекция + режим) — один run: упавший прогон при повторном ``run()``
    попадает в тот же ``run_id`` и возобновляется с первого незавершённого
    батча (durable DataRun). Явный ключ вызывающего имеет приоритет.
    """
    seed = "\x1f".join(
        (
            request.dataset_id,
            source.source_version.snapshot_id,
            source.source_version.lsn or "",
            request.strategy,
            model_ref.model_id,
            model_ref.model_version,
            request.target_backend,
            request.target_collection,
            request.mode,
        )
    )
    return f"vec_{hashlib.sha256(seed.encode()).hexdigest()[:32]}"


__all__ = [
    "ChunkingStrategyRegistry",
    "DatasetRow",
    "EmbeddingModel",
    "EmbeddingModelRegistry",
    "RowRepresentationStrategy",
    "SchemaAwareRowEmbedding",
    "VectorWriter",
    "VectorizationInput",
    "VectorizationPipeline",
    "VectorizationResult",
    "strategy_name_of",
]
