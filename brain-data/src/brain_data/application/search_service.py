"""SearchService — продуктовое API семантического поиска (CH-014, application).

Оркестратор пользовательского пути поверх готовых стыков волны 1 (design.md
«Рамки»): CH-014 не реализует ни ANN, ни векторизацию — он собирает путь из
существующих контрактов и добавляет то, чего в них по определению нет: **права
на результатах, провенанс/lineage в ответе, единую видимость версии индекса,
lexical fallback через реестр здоровья и исторический поиск с текущими правами**.

Строгий порядок :meth:`SearchService.search` (design.md решения 2, 3, 6, 7, 9):

1. **Резолв видимой версии индекса** через :class:`PublishedIndexPointer` —
   ОДИН согласованный указатель ``(index_version, lineage, model_ref)``, не
   скан «самых свежих строк»: частично опубликованный индекс не наблюдаем
   (решение 7). Исторический запрос (``as_of_epoch``) резолвит ОТДЕЛЬНУЮ
   реплей-версию эпохи (решение 9).
2. **Проверка модели запроса** против ``model_ref`` видимой версии: текст
   эмбеддится ТОЙ ЖЕ моделью+версией, что писала индекс (решение 2); вектор,
   эмбеддённый иной моделью, отвергается ``search.query_model_mismatch`` —
   молчаливо неверного ранжирования нет.
3. **Pre-filter прав** (решение 3, INV-DATA-007/010): ``PolicyRuntime`` выносит
   pre-read решение (deny → пустой ответ + аудит), :class:`AllowedEntityResolver`
   отдаёт множество разрешённых subject'у ``entity_id``, ``VectorIdMapper``
   переводит их в ``allowed_ids`` бэкенда. Пустой allowed-set → **пустой
   ответ, НЕ ошибка**.
4. **Исполнение** — vector-путь (``filtered_search``) при ``vector-search``
   HEALTHY, либо lexical fallback ЧЕРЕЗ ``CapabilityHealthRegistry`` (решение 6)
   при ``UNAVAILABLE``: тот же pre-filter, та же tenant-граница, метка
   ``provider=lexical`` / ``degraded=true``.
5. **Видимость удаления** (решение 8): tombstone исключает entity из выдачи;
   доминирование над поздним/out-of-order CDC — :class:`TombstoneRegistry`.
6. **Резолвинг в источник** (решение 5, INV-DATA-009): каждое попадание
   разрешается :class:`SourceRecordResolver` в исходную запись; нерезолвимое —
   ``search.result_unresolved`` (не полу-заполненный результат).
7. **Аудит** факта поиска (решения все): subject, скоуп, provider, degraded,
   index_version.

tenant-граница — ОТДЕЛЬНЫЙ физический слой (RLS/scoped-коллекция, CH-002/013),
не заменяемый фильтром прав (решение 4): скоуп передаётся во все стыки, ошибка в
``allowed_ids`` не пробивает границу арендатора.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

from brain_data.application.search_result import (
    SearchProvider,
    SearchQuery,
    SearchResponse,
    SearchResult,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_fabric.application.health_registry import CapabilityHealthRegistry
    from brain_fabric.application.policy_runtime import PolicyRuntime
    from brain_fabric.domain.context import BrainContext

    from brain_data.application.lexical_provider import LexicalSearchProvider
    from brain_data.application.registry import AuditSink, Clock
    from brain_data.application.source_resolver import (
        ResolvedSource,
        SourceRecordResolver,
    )
    from brain_data.application.vector_backend import SearchHit, VectorBackendRegistry
    from brain_data.application.vector_id_mapper import VectorIdMapper
    from brain_data.domain.vectorization import EmbeddingModelRef, VectorSourceVersion


# Имена capability реестра здоровья CH-006 (fallback-цепочка объявлена там):
# vector-search → lexical-search. SearchService резолвит исполнителя ТОЛЬКО
# через реестр — собственного ad-hoc фолбэка нет (design.md решение 6).
VECTOR_SEARCH_CAPABILITY = "vector-search"
LEXICAL_SEARCH_CAPABILITY = "lexical-search"

# Метрика поиска — метрика коллекции адаптера (CH-013): SearchService не
# навязывает метрику, а берёт объявленную дескриптором бэкенда.


class QueryEmbedder(Protocol):
    """Порт эмбеддинга текста запроса моделью ВИДИМОЙ версии индекса.

    Текст запроса эмбеддится той же моделью+версией, что писала индекс
    (design.md решение 2, INV-DATA-006): метрика расстояния сопоставима только
    в одном эмбеддинг-пространстве. Реализация разрешает модель по её ссылке
    (``EmbeddingModelRef`` версии индекса) — обычно через реестр моделей CH-012.
    """

    def embed_query(self, model_ref: EmbeddingModelRef, text: str) -> tuple[float, ...]:
        """Эмбеддит текст запроса моделью версии индекса.

        Raises:
            FaultError: ``search.query_model_mismatch`` — модель ссылки не
                разрешима/не совпадает с моделью индекса (реализация вправе
                отвергнуть до эмбеддинга).
        """
        ...


class IndexVersionView(Protocol):
    """Видимая (или реплей-) версия индекса: единый согласованный коммит.

    Читатель видит ровно одну согласованную пару ``(index_version, lineage)`` +
    модель версии (design.md решение 7). Для исторического поиска — реплей-
    версия эпохи, отличимая от текущей ``index_version`` (решение 9).
    """

    @property
    def index_version(self) -> str:
        """Идентификатор версии индекса (единый видимый коммит)."""
        ...

    @property
    def collection(self) -> str:
        """Коллекция бэкенда/лексического индекса этой версии."""
        ...

    @property
    def backend(self) -> str:
        """Имя векторного бэкенда версии (резолв через реестр CH-013)."""
        ...

    @property
    def model_ref(self) -> EmbeddingModelRef:
        """Модель+версия, писавшая индекс (для эмбеддинга запроса)."""
        ...

    @property
    def lineage(self) -> tuple[str, ...]:
        """Обратный путь версии индекса до снапшота (провенанс версии)."""
        ...


class PublishedIndexPointer(Protocol):
    """Порт указателя видимой версии индекса (published pointer, решение 7).

    Публикация версии атомарна с точки зрения читателя: указатель отдаёт ОДНУ
    согласованную версию, а не «самые свежие строки». Частично опубликованный
    индекс не наблюдаем. Рулинг контроллера: MVP — строка-указатель под RLS в
    PostgreSQL (паттерн CH-002), включая не-PG бэкенды.
    """

    def visible(self, scope: TenantScope | None) -> IndexVersionView:
        """Возвращает текущую видимую версию индекса скоупа.

        Raises:
            FaultError: ``search.provider_unavailable`` — видимой версии нет
                (ни одна версия не опубликована — исполнять поиск не над чем);
                ``scope.missing_tenant`` — вызов без скоупа.
        """
        ...

    def replay(self, scope: TenantScope | None, epoch_id: str) -> IndexVersionView:
        """Возвращает реплей-версию индекса эпохи ``epoch_id`` (решение 9).

        Raises:
            FaultError: ``search.epoch_unresolved`` — для эпохи нет реплей-
                версии индекса; ``scope.missing_tenant`` — вызов без скоупа.
        """
        ...


class AllowedEntityResolver(Protocol):
    """Порт множества разрешённых subject'у ``entity_id`` (pre-read, решение 3).

    Строгий pre-filter прав (INV-DATA-010): множество разрешённых сущностей
    вычисляется ДО k-NN и передаётся в ``filtered_search``. Пустое множество —
    валидный результат «ничего» (subject не имеет прав ни на одну сущность), а
    НЕ ошибка. Реализация — источник row-level allow-листа (в MVP явный
    перечень; полноценный row-level policy — за этим портом).
    """

    def allowed_entities(
        self, scope: TenantScope | None, subject: str, collection: str
    ) -> frozenset[str]:
        """Возвращает разрешённые subject'у canonical ``entity_id`` в скоупе."""
        ...


class TombstoneRegistry(Protocol):
    """Порт видимости удаления: tombstone доминирует над поздним CDC (решение 8).

    Удаление источника исключает entity из видимого результата немедленно, даже
    если чистка производных chunks идёт асинхронно. Компаратор доминирования
    (рулинг контроллера): ``(epoch_id, source_version)`` лексикографически, при
    равенстве **tombstone доминирует** — поздний/повторный/out-of-order CDC по
    уже удалённой записи не воскрешает её. Реализация ведёт tombstone'ы под
    скоупом арендатора.
    """

    def is_visible(
        self,
        scope: TenantScope | None,
        collection: str,
        entity_id: str,
        source_version: VectorSourceVersion,
    ) -> bool:
        """Видима ли entity версии ``source_version`` (не перекрыта tombstone).

        Returns:
            ``True`` — entity видима (tombstone отсутствует либо доминирует
            вставка); ``False`` — удалена (tombstone доминирует по компаратору).
        """
        ...


class SearchService:
    """Оркестратор семантического поиска: права, провенанс, видимость, fallback.

    Зависимости — конструкторные (design.md «Форма», task 1.3): реестр бэкендов
    и маппер ID (CH-013), эмбеддер запроса и указатель версии (CH-012/014),
    policy-runtime и резолвер allowed-set (CH-003), реестр здоровья и lexical
    provider (CH-006), резолвер источника (INV-DATA-009), tombstone-реестр
    (решение 8), аудит и часы (CH-003). Тяжёлое (драйверы) — за адаптерами.
    """

    def __init__(
        self,
        *,
        backend_registry: VectorBackendRegistry,
        id_mapper: VectorIdMapper,
        published_pointer: PublishedIndexPointer,
        query_embedder: QueryEmbedder,
        policy_runtime: PolicyRuntime,
        allowed_resolver: AllowedEntityResolver,
        health_registry: CapabilityHealthRegistry,
        lexical_provider: LexicalSearchProvider,
        source_resolver: SourceRecordResolver,
        tombstones: TombstoneRegistry,
        audit: AuditSink,
        clock: Clock,
    ) -> None:
        """Собирает оркестратор из портов волны 1 (все — явные зависимости)."""
        self._backends = backend_registry
        self._id_mapper = id_mapper
        self._pointer = published_pointer
        self._embedder = query_embedder
        self._policy = policy_runtime
        self._allowed = allowed_resolver
        self._health = health_registry
        self._lexical = lexical_provider
        self._source_resolver = source_resolver
        self._tombstones = tombstones
        self._audit = audit
        self._clock = clock

    def search(self, query: SearchQuery, context: BrainContext) -> SearchResponse:
        """Исполняет продуктовый поиск в строгом порядке (см. модуль).

        Args:
            query: вход поиска (текст|вектор, k, subject, опц. ``as_of_epoch``).
            context: контекст вызова (несёт арендатора и причинную цепочку).

        Returns:
            :class:`SearchResponse` — результаты (пропущены через права и
            резолвинг в источник), метка пути (``provider``/``degraded``) и
            версия индекса.

        Raises:
            FaultError: ``search.query_model_mismatch`` — модель запроса ≠
                модель индекса; ``search.result_unresolved`` — попадание не
                разрешается к записи; ``search.epoch_unresolved`` — нет реплей-
                версии эпохи; ``search.provider_unavailable`` — ни vector, ни
                lexical исполнитель недоступен.
        """
        scope = TenantScope.from_context(context)
        version = self._resolve_version(scope, query.as_of_epoch)

        # (2) валидация модели запроса — ДО авторизации (рулинг validation-first):
        # несовпадение модели ОТВЕРГАЕТСЯ всегда, а не маскируется пустым ответом
        # пустого allowed-set. Вектор запроса готовится здесь один раз.
        query_vector = self._query_vector(query, version)

        # (3) pre-filter прав: pre-read решение → allowed entity IDs → backend_id.
        allowed_ids = self._resolve_allowed_ids(scope, query, version, context)
        # (4) исполнитель: vector штатно или lexical через реестр здоровья CH-006.
        provider, degraded = self._resolve_provider()

        if allowed_ids is None:
            # Пустой allowed-set — валидный пустой ответ (решение 3), не ошибка.
            self._audit_search(scope, context, query, version, provider, degraded, 0)
            return SearchResponse(
                results=(),
                provider=provider,
                degraded=degraded,
                index_version=version.index_version,
            )

        hits = self._execute(scope, query, query_vector, version, allowed_ids, provider)
        results = self._enrich(scope, version, hits, provider, degraded)
        self._audit_search(
            scope, context, query, version, provider, degraded, len(results)
        )
        return SearchResponse(
            results=results,
            provider=provider,
            degraded=degraded,
            index_version=version.index_version,
        )

    # --- шаги оркестратора --------------------------------------------------- #

    def _resolve_version(
        self, scope: TenantScope, as_of_epoch: str | None
    ) -> IndexVersionView:
        """Резолвит видимую (штатно) или реплей- (исторически) версию индекса.

        Единый согласованный коммит через указатель (решение 7); исторический
        запрос — отдельная реплей-версия эпохи (решение 9), отличимая от текущей.
        """
        if as_of_epoch is not None:
            return self._pointer.replay(scope, as_of_epoch)
        return self._pointer.visible(scope)

    def _query_vector(
        self, query: SearchQuery, version: IndexVersionView
    ) -> tuple[float, ...]:
        """Валидирует модель запроса и готовит его вектор (истинный этап 2).

        Валидация ПРЕДШЕСТВУЕТ авторизации (рулинг validation-first, fix-раунд 1):
        несовпадение модели отвергается ДО pre-filter прав — пустой allowed-set
        не маскирует невалидный запрос молчаливо пустым ответом. Текст эмбеддится
        моделью ВИДИМОЙ версии (решение 2). Готовый вектор принимается как есть,
        но его размерность обязана совпасть с моделью версии — иначе он из
        другого пространства (несопоставимая метрика).

        Raises:
            FaultError: ``search.query_model_mismatch`` — модель текста
                недоступна/не совпадает либо размерность готового вектора не
                совпадает с размерностью модели версии индекса.
        """
        if query.text is not None:
            return self._embedder.embed_query(version.model_ref, query.text)
        vector = query.query_vector or ()
        if len(vector) != version.model_ref.dimension:
            raise_fault(
                "search.query_model_mismatch",
                f"размерность вектора запроса {len(vector)} не совпадает с "
                f"размерностью модели индекса {version.model_ref.dimension} "
                f"(модель {version.model_ref.model_id}:"
                f"{version.model_ref.model_version}) — иное эмбеддинг-пространство",
            )
        return vector

    def _resolve_allowed_ids(
        self,
        scope: TenantScope,
        query: SearchQuery,
        version: IndexVersionView,
        context: BrainContext,
    ) -> list[str] | None:
        """Выносит pre-read решение и переводит allowed entity IDs в backend_id.

        Порядок строгий (решение 3): policy pre-read (deny → аудит + пустой
        ответ через ``None``); allowed entity IDs subject'а; перевод в backend_id
        через ``VectorIdMapper``. Пустой allowed-set → ``None`` (пустой ответ,
        не ошибка). Историческому поиску права — ТЕКУЩИЕ (решение 9): allowed_ids
        считаются текущим policy-решением, не эпохой запроса.
        """
        decision = self._policy.evaluate(
            "pre_read", scope, version.collection, columns=()
        )
        if decision.decision != "allow":
            record = self._policy.audit_for_decision(
                decision,
                context,
                object_type="semantic_search",
                object_id=version.collection,
            )
            self._audit.append(scope, record)
            return None
        allowed_entities = self._allowed.allowed_entities(
            scope, query.subject, version.collection
        )
        if not allowed_entities:
            return None
        backend_ids = [
            self._id_mapper.backend_id_of(scope, version.collection, entity_id)
            for entity_id in sorted(allowed_entities)
        ]
        return backend_ids

    def _resolve_provider(self) -> tuple[SearchProvider, bool]:
        """Резолвит исполнителя ЧЕРЕЗ реестр здоровья CH-006 (решение 6).

        ``vector-search`` HEALTHY/DEGRADED → vector-путь; ``UNAVAILABLE`` →
        fallback-цепочка отдаёт ``lexical-search`` с пометкой деградации.
        Собственного ad-hoc фолбэка нет — только реестр.

        Raises:
            FaultError: ``search.provider_unavailable`` — ни vector, ни lexical
                исполнитель недоступен (деградировать некуда).
        """
        try:
            resolved = self._health.resolve(VECTOR_SEARCH_CAPABILITY)
        except (ValueError, RuntimeError) as exc:
            raise_fault(
                "search.provider_unavailable",
                f"исполнитель поиска не разрешён реестром здоровья CH-006: {exc}",
            )
        if resolved.name == VECTOR_SEARCH_CAPABILITY:
            return "vector", False
        if resolved.name == LEXICAL_SEARCH_CAPABILITY:
            return "lexical", True
        raise_fault(
            "search.provider_unavailable",
            f"реестр здоровья разрешил неизвестного исполнителя {resolved.name!r} "
            f"(ожидались {VECTOR_SEARCH_CAPABILITY}/{LEXICAL_SEARCH_CAPABILITY})",
        )

    def _execute(
        self,
        scope: TenantScope,
        query: SearchQuery,
        query_vector: Sequence[float],
        version: IndexVersionView,
        allowed_ids: Sequence[str],
        provider: SearchProvider,
    ) -> tuple[SearchHit, ...]:
        """Исполняет поиск выбранным путём с тем же pre-filter и tenant-границей.

        Вектор запроса подготовлен (и модель провалидирована) на этапе 2 — до
        авторизации (validation-first). vector-путь: ``filtered_search`` бэкенда
        версии (метрика — метрика коллекции адаптера). lexical-путь: тот же
        ``allowed_ids`` и скоуп на живом ``tsvector``-провайдере (вектор не
        нужен — ранкинг лексический). Оба под tenant-границей скоупа (решение 4).
        """
        if provider == "lexical":
            text = query.text if query.text is not None else ""
            return self._lexical.search(
                scope, version.collection, text, query.k, allowed_ids
            )
        backend = self._backends.resolve(version.backend)
        return backend.filtered_search(
            version.collection,
            query_vector,
            query.k,
            allowed_ids,
            metric=backend.capabilities.metric,
        )

    def _enrich(
        self,
        scope: TenantScope,
        version: IndexVersionView,
        hits: Sequence[SearchHit],
        provider: SearchProvider,
        degraded: bool,
    ) -> tuple[SearchResult, ...]:
        """Обогащает хиты в ``SearchResult``: резолвинг в источник + видимость.

        Каждый хит резолвится в источник (INV-DATA-009); удалённое исключается
        tombstone-реестром (решение 8) — «осиротевший» chunk удалённой записи в
        выдачу не попадает. Нерезолвимый хит отвергается ``search.result_unresolved``
        (не полу-заполненный результат).
        """
        results: list[SearchResult] = []
        for hit in hits:
            resolved = self._source_resolver.resolve(
                scope, version.collection, hit.backend_id, version.index_version
            )
            if not self._tombstones.is_visible(
                scope, version.collection, resolved.entity_id, resolved.source_version
            ):
                continue
            results.append(
                self._build_result(
                    scope, version, hit.score, resolved, provider, degraded
                )
            )
        return tuple(results)

    @staticmethod
    def _build_result(
        scope: TenantScope,
        version: IndexVersionView,
        score: float,
        resolved: ResolvedSource,
        provider: SearchProvider,
        degraded: bool,
    ) -> SearchResult:
        """Собирает ``SearchResult`` из хита, резолва источника и меток пути."""
        return SearchResult(
            score=score,
            entity_id=resolved.entity_id,
            source_record_ref=resolved.source_record_ref,
            source_version=resolved.source_version,
            metadata=dict(resolved.metadata),
            access_scope=scope.tenant_id,
            lineage=resolved.lineage,
            index_version=version.index_version,
            provider=provider,
            degraded=degraded,
        )

    def _audit_search(
        self,
        scope: TenantScope,
        context: BrainContext,
        query: SearchQuery,
        version: IndexVersionView,
        provider: SearchProvider,
        degraded: bool,
        result_count: int,
    ) -> None:
        """Пишет факт поиска в аудит (subject, скоуп, provider, degraded, версия).

        Аудит поиска — обязательный шаг (proposal «Аудит поиска», CH-003): факт,
        subject, скоуп, provider, degraded и ``index_version`` фиксируются.
        """
        record = AuditRecord(
            id=f"aud_{uuid4().hex}",
            context=context,
            actor=context.actor,
            object_type="semantic_search",
            object_id=version.collection,
            before=None,
            after={
                "subject": query.subject,
                "scope": scope.tenant_id,
                "provider": provider,
                "degraded": degraded,
                "index_version": version.index_version,
                "as_of_epoch": query.as_of_epoch,
                "result_count": result_count,
            },
            result="success",
            recorded_at=self._clock.now(),
        )
        self._audit.append(scope, record)


__all__ = [
    "LEXICAL_SEARCH_CAPABILITY",
    "VECTOR_SEARCH_CAPABILITY",
    "AllowedEntityResolver",
    "IndexVersionView",
    "PublishedIndexPointer",
    "QueryEmbedder",
    "SearchService",
    "TombstoneRegistry",
]
