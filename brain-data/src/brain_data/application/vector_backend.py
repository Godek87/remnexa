"""Полный контракт векторного бэкенда и реестр адаптеров (CH-013, application).

Порт :class:`VectorBackend` — **надтип** ``VectorWriter`` (CH-012, design.md
решение 1): к upsert-части (``upsert`` / ``build_index`` / ``count``) он
добавляет query- и lifecycle-часть (``search`` / ``filtered_search`` /
``delete`` / ``snapshot``). Обратная совместимость: пайплайн векторизации
CH-012, пишущий через ``VectorWriter``, продолжает работать без изменений — а
адаптер CH-013 удовлетворяет ОБОИМ портам одним классом (статическая
совместимость проверяется mypy-аннотацией в тестах, паттерн CH-011/012).

Смена бэкенда НЕ меняет наблюдаемый контракт (INV: одинаковое поведение на трёх
адаптерах): различия остаются только в :class:`BackendCapabilities` (дескриптор
поддержки ``filtered_search`` / ``snapshot`` / ``native_tenant_scope``, метрика
расстояния, тип backend-ID) — вызов операции, не заявленной в возможностях,
отвергается ``vector_backend.capability_unsupported``, а не деградирует молча.

:class:`VectorBackendRegistry` резолвит адаптеры по имени
(``VectorizationRequest.target_backend``: ``pgvector`` / ``qdrant`` /
``turbovec``) — паттерн реестров brain-fabric (``ChunkingStrategyRegistry``
CH-012, ``BackendRegistry`` ML-002). Резолв незарегистрированного имени
отвергается ``vector_backend.unknown_backend``; перечень зарегистрированных имён
доступен для диагностики. Реестр открыт для будущих адаптеров (Milvus,
Elasticsearch) — фабрики ленивы, ядро реестра драйверы бэкендов не импортирует
(INV-ML-001-дух).

Слоистость (§20): порт и реестр живут в application и зависят только от домена
(``VectorRecord``) и fabric-fault; тяжёлое (драйвер pgvector, клиенты Qdrant/
TurboVec) — за адаптерами infrastructure за extras.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, NoReturn, Protocol, runtime_checkable

from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from brain_data.application.vectorization import VectorWriter
    from brain_data.domain.vectorization import VectorRecord


type DistanceMetric = Literal["cosine", "l2", "dot"]
"""Метрика расстояния коллекции (design.md решение 8).

Коллекция объявляет метрику; адаптер обязан её поддержать или отвергнуть.
``cosine`` — pgvector ``<=>``; ``l2`` — ``<->``; ``dot`` — ``<#>``. Запрос с
метрикой, не совпадающей с метрикой коллекции, отвергается
``vector_backend.metric_mismatch`` — молчаливого расхождения recall между
бэкендами нет.
"""

type BackendIdKind = Literal["uuid", "uint64"]
"""Тип backend-native ID адаптера (часть :class:`BackendCapabilities`).

``uuid`` — backend-ID тождествен canonical UUID (pgvector: маппинг
тождественен, но через единый интерфейс); ``uint64`` — производный целочисленный
ID (TurboVec ``IdMapIndex`` / Qdrant point-id).
"""


@dataclass(frozen=True, slots=True)
class SearchHit:
    """Хит поиска backend-уровня: backend_id + score (design.md «Форма»).

    Намеренно БЕЗ прав/lineage — форма продуктового результата (скор, исходная
    сущность, версия, скоуп прав, lineage) — это Semantic Search CH-014. Здесь
    ``backend_id`` — backend-native идентификатор записи (реверсом
    :class:`~brain_data.application.vector_id_mapper.VectorIdMapper` разрешается к
    canonical UUID, INV-DATA-009), ``score`` — расстояние/близость по метрике
    коллекции (порядок задаёт сам бэкенд ``ORDER BY``).
    """

    backend_id: str
    score: float


@dataclass(frozen=True, slots=True)
class BackendCapabilities:
    """Дескриптор возможностей адаптера (задел под Component Registry).

    Инспектируется ДО вызова: вызов операции, не заявленной дескриптором,
    отвергается ``vector_backend.capability_unsupported`` (не деградирует молча).
    ``native_tenant_scope`` отражает механику изоляции арендатора адаптера
    (pgvector — RLS; не-PG бэкенды — tenant-scoped коллекция, рулинг контроллера
    вариант (а)); ``False`` означает, что нативной физической границы у адаптера
    нет и он не годен к продуктивному multi-tenant использованию.

    Атрибуты:
        filtered_search: поддержка pre-filter ``filtered_search``.
        snapshot: поддержка ``snapshot``.
        native_tenant_scope: нативная физическая изоляция арендатора.
        metric: метрика расстояния коллекций адаптера.
        backend_id_kind: тип backend-native ID (``uuid`` / ``uint64``).
    """

    filtered_search: bool
    snapshot: bool
    native_tenant_scope: bool
    metric: DistanceMetric
    backend_id_kind: BackendIdKind


@runtime_checkable
class VectorBackend(Protocol):
    """Полный контракт бэкенда: надтип ``VectorWriter`` CH-012 (design.md 1).

    К upsert-части, унаследованной от ``VectorWriter`` (``upsert`` /
    ``build_index`` / ``count`` — идемпотентный upsert по ``vector_id``),
    добавляет query- и lifecycle-часть. Адаптер (``PgVectorBackend``) реализует
    ОБА порта одним классом — пайплайн CH-012 продолжает писать через
    ``VectorWriter``, CH-014 читает через ``VectorBackend`` (обратная
    совместимость). ``capabilities`` инспектируется до вызова; вызов
    незаявленной операции — ``vector_backend.capability_unsupported``.
    """

    @property
    def capabilities(self) -> BackendCapabilities:
        """Дескриптор возможностей адаптера (инспектируется до вызова)."""
        ...

    def upsert(self, collection: str, batch: Sequence[VectorRecord]) -> None:
        """Записывает (upsert) батч векторов идемпотентно по ``vector_id``."""
        ...

    def build_index(self, collection: str) -> None:
        """Строит ANN-индекс коллекции дефолтными параметрами MVP."""
        ...

    def count(self, collection: str) -> int:
        """Возвращает число векторов в коллекции."""
        ...

    def search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """Возвращает k ближайших ``SearchHit`` по метрике коллекции.

        Порядок — по score метрики коллекции (``ORDER BY`` бэкенда). Запрос с
        ``metric``, не совпадающей с метрикой коллекции, отвергается
        ``vector_backend.metric_mismatch``.
        """
        ...

    def filtered_search(
        self,
        collection: str,
        query_vector: Sequence[float],
        k: int,
        allowed_ids: Sequence[str],
        *,
        metric: DistanceMetric,
    ) -> tuple[SearchHit, ...]:
        """k-NN среди ``allowed_ids`` как pre-filter ДО поиска (не post-filter).

        Множество разрешённых entity ID применяется ДО k-NN (задел под скоупинг
        прав CH-014, INV-DATA-007): запись вне ``allowed_ids`` не попадает в
        top-k даже при большем score. Требует
        ``capabilities.filtered_search`` — иначе
        ``vector_backend.capability_unsupported``.
        """
        ...

    def delete(self, collection: str, backend_ids: Sequence[str]) -> None:
        """Удаляет записи коллекции по backend-native ID (lifecycle)."""
        ...

    def snapshot(self, collection: str) -> str:
        """Снимает снапшот коллекции, возвращает его идентификатор.

        Требует ``capabilities.snapshot`` — иначе
        ``vector_backend.capability_unsupported``.
        """
        ...


# Фабрика строит адаптер лениво — драйвер бэкенда импортируется за адаптером, а
# не в ядре реестра (INV-ML-001-дух, паттерн ML-002 ``BackendFactory``).
type VectorBackendFactory = Callable[[], VectorBackend]


class VectorBackendRegistry:
    """Реестр векторных бэкендов: резолв ``name -> factory`` (design.md 4).

    Единственная точка истины о зарегистрированных адаптерах. Резолв
    незарегистрированного имени отвергается ``vector_backend.unknown_backend``
    (зеркало ``source.not_registered`` CH-007 / ``ml.backend.not_registered``
    ML-002) — до вызова фабрики. Реестр открыт для будущих адаптеров;
    регистрация иммутабельна (повторная другой фабрикой — ошибка
    программирования). Дескрипторы возможностей регистрируются рядом с фабрикой —
    инспекция ``describe`` строит только дескриптор, драйвер не конструируется.
    """

    def __init__(self) -> None:
        """Создаёт пустой реестр (in-memory, process-level)."""
        self._factories: dict[str, VectorBackendFactory] = {}
        self._capabilities: dict[str, BackendCapabilities] = {}

    def register(
        self,
        name: str,
        factory: VectorBackendFactory,
        capabilities: BackendCapabilities,
    ) -> None:
        """Регистрирует адаптер под именем бэкенда с его дескриптором.

        Args:
            name: имя бэкенда (``pgvector`` / ``qdrant`` / ``turbovec``).
            factory: фабрика, строящая адаптер лениво (драйвер — за адаптером).
            capabilities: дескриптор возможностей (данные для инспекции без
                построения драйвера).

        Raises:
            ValueError: имя уже зарегистрировано другой фабрикой —
                иммутабельность записей реестра.
        """
        existing = self._factories.get(name)
        if existing is not None and existing is not factory:
            msg = (
                f"бэкенд {name!r} уже зарегистрирован другой фабрикой; "
                "перерегистрация запрещена"
            )
            raise ValueError(msg)
        self._factories[name] = factory
        self._capabilities[name] = capabilities

    def registered(self) -> tuple[str, ...]:
        """Возвращает зарегистрированные имена в детерминированном порядке."""
        return tuple(sorted(self._factories))

    def describe(self, name: str) -> BackendCapabilities:
        """Возвращает дескриптор возможностей адаптера без построения драйвера.

        Args:
            name: имя бэкенда.

        Returns:
            :class:`BackendCapabilities` зарегистрированного адаптера.

        Raises:
            FaultError: ``vector_backend.unknown_backend`` — имя не
                зарегистрировано; к драйверу обращения не происходит.
        """
        capabilities = self._capabilities.get(name)
        if capabilities is None:
            self._reject_unknown(name)
        return capabilities

    def resolve(self, name: str) -> VectorBackend:
        """Строит адаптер зарегистрированного бэкенда через его фабрику.

        Резолв незарегистрированного имени отвергается ДО вызова фабрики.

        Args:
            name: имя бэкенда.

        Returns:
            Адаптер, удовлетворяющий :class:`VectorBackend`.

        Raises:
            FaultError: ``vector_backend.unknown_backend`` — имя не
                зарегистрировано; фабрика не вызывается, драйвер не
                импортируется.
        """
        factory = self._factories.get(name)
        if factory is None:
            self._reject_unknown(name)
        return factory()

    def _reject_unknown(self, name: str) -> NoReturn:
        """Отвергает незарегистрированное имя; перечисляет известные (диагностика).

        Raises:
            FaultError: ``vector_backend.unknown_backend`` — всегда.
        """
        registered = ", ".join(self.registered()) or "нет"
        raise_fault(
            "vector_backend.unknown_backend",
            f"векторный бэкенд не зарегистрирован: {name!r}; "
            f"зарегистрированные: {registered}",
        )


def ensure_capability(
    capabilities: BackendCapabilities,
    capability: Literal["filtered_search", "snapshot"],
) -> None:
    """Отвергает вызов операции, не заявленной дескриптором адаптера.

    Дескриптор — источник истины о поддержке операции (design.md требование
    «Дескрипторы возможностей»): вызов ``filtered_search`` / ``snapshot`` при
    ``False`` в дескрипторе отвергается ``vector_backend.capability_unsupported``,
    а не деградирует молча. Метрика проверяется адаптером отдельно
    (``metric_mismatch`` — свойство коллекции, не булев флаг возможности).

    Args:
        capabilities: дескриптор возможностей адаптера.
        capability: имя проверяемой возможности.

    Raises:
        FaultError: ``vector_backend.capability_unsupported`` — возможность не
            заявлена дескриптором.
    """
    supported = getattr(capabilities, capability)
    if not supported:
        raise_fault(
            "vector_backend.capability_unsupported",
            f"операция {capability!r} не поддержана бэкендом "
            f"(BackendCapabilities.{capability} = False)",
        )


def _assert_backend_is_writer(backend: VectorBackend) -> VectorWriter:
    """Статический мост: ``VectorBackend`` — надтип ``VectorWriter`` (mypy).

    Существует только для проверки типов (паттерн CH-011/012): любой
    :class:`VectorBackend` присваивается ``VectorWriter`` без приведения —
    upsert-часть контракта унаследована. В рантайме не используется; служит
    доказательством надтипа в статической аннотации.
    """
    writer: VectorWriter = backend
    return writer


__all__ = [
    "BackendCapabilities",
    "BackendIdKind",
    "DistanceMetric",
    "SearchHit",
    "VectorBackend",
    "VectorBackendFactory",
    "VectorBackendRegistry",
    "ensure_capability",
]
