"""RevectorizationService — процесс инкрементальной/исторической ревекторизации.

Оркестратор CH-015 поверх готовых стыков волны 1 (design.md «Рамки»): он НЕ
переписывает пайплайн CH-012 и не меняет контракт бэкенда CH-013 — собирает
§17-процесс из существующих контрактов и добавляет то, чего в них нет:

* **семантический детектор** (решение 3): изменение записи идёт через
  :class:`~brain_data.application.semantic_change_detector.SemanticChangeDetector`
  — несемантическое изменение пропускается (skip фиксируется в аудите с
  причиной), пайплайн не гоняется зря;
* **причина каждой ревекторизации** (решение 4, §18): запуск несёт
  :class:`RevectorizationReason`; причина пишется в провенанс версии
  (маркер ``revectorization:<trigger>...`` в ``inputs``/lineage) и в аудит;
* **цикл удаления как ЗАПИСЬ** (решение 5, рулинг 2): для ``delta.deleted``
  tombstone выписывается ПЕРВЫМ (PG — авторитет видимости, CH-014 читает её
  оттуда), ``VectorBackend.delete`` — догоняющая чистка; при частичном сбое
  осиротевший chunk уже невидим, повтор чистки идемпотентен. Идентичность
  tombstone (рулинг M2, fix-раунд 1) совмещена с читателем CH-014: tombstone
  выписывается и на идентичность ЗАПИСИ (`revectorization_entity_id`, авторитет
  доминирования процесса), и на каждый **canonical id chunk'а** (== ``vector_id``
  CH-012 — та же деривация, что у пишущего пути CH-012/CH-013: маппер uuid-kind
  тождественен) — живой резолвер CH-014 проверяет видимость именно по canonical;
  дельта-строки, доминируемые tombstone'ом записи, получают tombstone и на свои
  новые chunks (невоскрешение собрано сквозняком, а не в двух реестрах);
* **chunk-diff N→M** (рулинг 1): осиротевшие chunks записи вычисляются как
  разность множеств ``vector_id`` записи (старый набор минус новый);
  ключ chunk-идентичности — существующий вывод CH-012 (источник+PK+версия+
  стратегия+модель), новый набор детерминирован;
* **единый видимый commit** (решение 6): публикация версии — атомарный
  ``publish`` указателя ТОЛЬКО после Validation+Lineage пайплайна (шаги 12–13
  ``DataRun``); частично записанный индекс не наблюдаем;
* **живой реплей из прошлого epoch** (решение 7, §30 п.6–8): ``require_epoch``
  → датасет, пиненный на T (``DatasetMaterializer.materialize_at``) → пайплайн
  ``full`` моделью ТОЙ эпохи → ``register_replay`` (INSERT, рулинг 4) —
  отдельная реплей-версия; текущая видимая версия не затрагивается; права
  применяет читатель (CH-014, ТЕКУЩИЕ — отзыв прав историей не обходится).

Зависимости конструкторные (задача 3.3): ``VectorProjection`` (фабрика по
model_id — модель адаптера CH-012 фиксируется конструктором, поэтому смена
модели/реплей моделью эпохи = адаптер под нужную модель), ``VectorBackend``
(delete + наблюдательный ``records`` — провенанс CH-012 живёт рядом с вектором),
``PublishedIndexPointer`` (publish/register_replay/visible), ``TombstoneRegistry``
(выписка), ``DatasetMaterializer`` (датасет прошлого epoch), ``PolicyRuntime``
(состав представления после Policy/PII — семантические колонки детектора),
``AuditSink`` + ``Clock`` (CH-003). Прежнее состояние записи (fix-раунды 1–2,
C1/F1) — ТОЛЬКО состояние ТЕКУЩЕЙ версии проекции: порт ``ProjectionRowState``
(снимок строки при каждом применённом инкременте, эталон
``InMemoryProjectionRowState``); fallback'а на исходный Parquet-датасет НЕТ
(рулинг F1: после первого инкремента исходный снапшот ненадёжен, для удалённой
записи он давал ложный skip легитимного переввода). Нет снимка → изменение
ЗНАЧИМО (консервативная перевекторизация; холодный старт перевекторизует по
разу — корректность > экономия). Out-of-order по живой записи (F2): инкремент
со строго СТАРШИМ ключом, чем снимок записи, не перезаписывает более новое
состояние (тот же компаратор, симметрично невоскрешению).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from brain_fabric.application.policy_runtime import prepare_transformation
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import FaultError, raise_fault
from brain_fabric.domain.scope import TenantScope

from brain_data.application.epoch import require_epoch
from brain_data.application.index_version import IndexVersion
from brain_data.application.revectorization_trigger_registry import (
    RevectorizationTriggerRegistry,
)
from brain_data.application.semantic_change_detector import (
    ChangeDecision,
    SemanticChangeDetector,
)
from brain_data.domain.projection import DataDelta
from brain_data.domain.revectorization import revectorization_entity_id
from brain_data.domain.vectorization import (
    VectorSourceVersion,
    require_vector_artifact,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from brain_fabric.application.policy_runtime import PolicyRuntime
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.provenance import BrainProvenance

    from brain_data.application.registry import AuditSink, Clock
    from brain_data.application.revectorization_reason import RevectorizationRequest
    from brain_data.application.semantic_change_detector import (
        ProjectionRowState,
    )
    from brain_data.domain.dataset import DatasetArtifact, DatasetSelector
    from brain_data.domain.epoch import EnterpriseEpoch
    from brain_data.domain.projection import ProjectionArtifact, ProjectionSpec
    from brain_data.domain.vectorization import (
        VectorProjectionArtifact,
        VectorRecord,
    )

# Разделитель компонентов идентичности записи (US — как _source_row_id CH-011).
_KEY_SEP = "\x1f"


class VectorProjectionPort(Protocol):
    """Порт адаптера векторной проекции CH-012 (build/refresh как у DataProjection)."""

    def build(
        self, spec: ProjectionSpec, dataset: DatasetArtifact
    ) -> VectorProjectionArtifact:
        """Строит векторную проекцию датасета пайплайном CH-012 (mode=full)."""
        ...

    def refresh(
        self, artifact: ProjectionArtifact, delta: DataDelta
    ) -> VectorProjectionArtifact:
        """Инкремент по дельте (mode=incremental), идемпотентный upsert."""
        ...


class RevectorizationBackend(Protocol):
    """Порт бэкенда для цикла удаления: delete CH-013 + наблюдательный records.

    ``records(collection)`` — тот же наблюдательный контракт, что у
    ``BackendProvenanceLookup`` CH-014: полный ``VectorRecord`` (провенанс
    CH-012) живёт рядом с вектором и в in-memory-, и в pgvector-бэкенде —
    по нему вычисляется набор ``vector_id`` записи (chunk-diff, рулинг 1).
    """

    def delete(self, collection: str, backend_ids: Sequence[str]) -> None:
        """Удаляет записи коллекции по backend-native ID (CH-013)."""
        ...

    def records(self, collection: str) -> tuple[VectorRecord, ...]:
        """Возвращает записи коллекции с провенансом (скоуп — у бэкенда)."""
        ...


class PublishedIndexPointerStore(Protocol):
    """Порт указателя версии с ЗАПИСЬЮ: publish/register_replay + visible.

    Пишущая сторона порта ``PublishedIndexPointer`` CH-014 (тот читает):
    эталон — ``InMemoryPublishedIndexPointer``, продукт —
    ``PgPublishedIndexPointer`` (строка под RLS, атомарный UPDATE, задача 5.1).
    """

    def publish(self, scope: TenantScope | None, version: IndexVersion) -> None:
        """Атомарно объявляет ``version`` видимой версией индекса скоупа."""
        ...

    def register_replay(
        self, scope: TenantScope | None, epoch_id: str, version: IndexVersion
    ) -> None:
        """Регистрирует ОТДЕЛЬНУЮ реплей-версию эпохи (INSERT, рулинг 4)."""
        ...

    def visible(self, scope: TenantScope | None) -> IndexVersion:
        """Возвращает текущую видимую версию (для аудита старая→новая).

        Raises:
            FaultError: ``search.provider_unavailable`` — версии ещё нет.
        """
        ...


class TombstoneStore(Protocol):
    """Сторона записи+сверки ``TombstoneRegistry`` CH-014 (fix-раунд 1, M2).

    Компаратор доминирования — CH-014 (``tombstone_dominates``): поздний/
    повторный/out-of-order CDC не воскрешает удалённое. ``is_visible`` нужен
    пишущему пути для РАСПРОСТРАНЕНИЯ tombstone: строка дельты, доминируемая
    tombstone'ом записи, получает tombstone и на свои новые chunks — иначе
    невидимость держалась бы только на идентичности записи, которую живой
    резолвер CH-014 не проверяет (он проверяет canonical id chunk'а). Эталон —
    ``InMemoryTombstoneRegistry`` (несёт оба метода).
    """

    def tombstone(
        self,
        scope: TenantScope | None,
        collection: str,
        entity_id: str,
        source_version: VectorSourceVersion,
        *,
        epoch: str,
    ) -> None:
        """Ставит tombstone на entity версии ``source_version`` в эпоху."""
        ...

    def is_visible(
        self,
        scope: TenantScope | None,
        collection: str,
        entity_id: str,
        source_version: VectorSourceVersion,
    ) -> bool:
        """Видима ли entity версии ``source_version`` (компаратор CH-014)."""
        ...


class EpochDatasetMaterializer(Protocol):
    """Порт материализатора датасета на прошлый epoch (DatasetMaterializer CH-010)."""

    def materialize_at(
        self, selector: DatasetSelector, epoch: EnterpriseEpoch
    ) -> DatasetArtifact:
        """Материализует датасет, пиненный на прошлый ``epoch`` (CH-010)."""
        ...


class RevectorizationService:
    """Оркестратор §17/§18: детектор → причина → refresh|full|replay → publish.

    Три операции по режимам :class:`RevectorizationRequest`:
    :meth:`apply_delta` (инкремент по ``DataDelta`` с циклом удаления),
    :meth:`rebuild_full` (полный пересчёт по триггерам смены
    модели/чанкера/бэкенда/схемы/политики) и :meth:`replay` (живой реплей из
    прошлого epoch отдельной версией). Каждая операция публикует/регистрирует
    версию через указатель и пишет причину в провенанс и аудит.
    """

    def __init__(
        self,
        *,
        projection_for: Callable[[str], VectorProjectionPort],
        backend: RevectorizationBackend,
        backend_name: str,
        pointer: PublishedIndexPointerStore,
        tombstones: TombstoneStore,
        materializer: EpochDatasetMaterializer,
        policy_runtime: PolicyRuntime,
        row_state: ProjectionRowState,
        audit: AuditSink,
        clock: Clock,
    ) -> None:
        """Собирает оркестратор из портов волны 1 (задача 3.3).

        Args:
            projection_for: фабрика ``VectorProjection`` CH-012 по ``model_id``
                (модель адаптера фиксируется его конструктором: инкремент —
                модель артефакта, full — новая модель, реплей — модель эпохи).
            backend: бэкенд CH-013 (delete) с наблюдательным ``records``.
            backend_name: имя бэкенда в реестре CH-013 (координата версии).
            pointer: указатель версии (publish/register_replay/visible).
            tombstones: сторона записи+сверки tombstone-реестра CH-014.
            materializer: материализатор датасета на прошлый epoch (CH-010).
            policy_runtime: runtime политики CH-003 — состав представления
                после Policy/PII-фильтра (семантические колонки детектора).
            row_state: состояние ТЕКУЩЕЙ версии проекции по записям (снимки
                применённых строк — ЕДИНСТВЕННЫЙ источник прежнего состояния
                детектора, C1/F1; нет снимка → консервативная перевекторизация).
            audit: приёмник аудита CH-003.
            clock: часы — момент записей аудита.
        """
        self._projection_for = projection_for
        self._backend = backend
        self._backend_name = backend_name
        self._pointer = pointer
        self._tombstones = tombstones
        self._materializer = materializer
        self._policy = policy_runtime
        self._row_state = row_state
        self._audit = audit
        self._clock = clock
        self._triggers = RevectorizationTriggerRegistry()

    # --- инкремент по дельте (mode=incremental) ---------------------------- #

    def apply_delta(
        self,
        artifact: ProjectionArtifact,
        delta: DataDelta,
        request: RevectorizationRequest,
        context: BrainContext,
    ) -> VectorProjectionArtifact | ProjectionArtifact:
        """Инкрементальная ревекторизация по дельте: §17-пайплайн от Changed Record.

        Порядок (design.md решение 5, рулинги 1–2): (1) для каждого ключа
        ``delta.deleted`` — tombstone ПЕРВЫМ (PG — авторитет видимости), затем
        ``VectorBackend.delete`` производных chunks (догоняющая чистка); (2)
        каждая строка дельты — через семантический детектор (skip несемантики
        с аудитом причины); (3) строки, требующие перевекторизации, — через
        ``VectorProjection.refresh`` CH-012 (mode=incremental, идемпотентный
        upsert по ``vector_id``); (4) chunk-diff: осиротевшие старые chunks
        записи (старый набор ``vector_id`` минус новый) удаляются; (5) новая
        версия публикуется атомарно; (6) причина — в провенанс и аудит. Если
        ни одна строка не значима и удалений нет — пайплайн НЕ запускается,
        возвращается прежний артефакт (skip зафиксирован в аудите).

        Args:
            artifact: артефакт прежней версии векторной проекции.
            delta: дельта-значение (строки-приращения + удалённые ключи).
            request: запрос с причиной (``mode`` обязан быть ``incremental``).
            context: контекст вызова (несёт арендатора).

        Returns:
            НОВЫЙ :class:`VectorProjectionArtifact` версии ``version+1`` (или
            прежний артефакт без изменений, если перевекторизация не нужна).

        Raises:
            FaultError: ``revectorization.detector_unresolved`` — пустая строка
                дельты; ``policy.decision_missing`` — политика не разрешает.
            ValueError: режим запроса не соответствует триггеру причины.
        """
        self._require_mode(request, "incremental")
        scope = TenantScope.from_context(context)
        vector_artifact = require_vector_artifact(artifact)
        collection = artifact.projection_id
        pk_columns = tuple(artifact.schema_.primary_key)

        # (1) Цикл удаления как запись: tombstone ПЕРВЫМ, delete — догоняющая
        # чистка (рулинг 2). Идемпотентно: повтор выписывает тот же tombstone.
        # Out-of-order удаления (F2) отброшены и в применённые не входят.
        applied_deletes, deleted_chunks = self._delete_records(
            scope, collection, pk_columns, delta
        )

        # (2) Семантический детектор по каждой строке дельты (решение 3);
        # прежнее состояние — ТОЛЬКО текущая версия проекции (row_state, C1/F1:
        # нет снимка → консервативная перевекторизация); инкремент со строго
        # старшим ключом, чем снимок, отбрасывается (F2, компаратор CH-014).
        detector = self._build_detector(scope, artifact)
        needed_rows, skipped = self._detect_rows(
            scope, collection, pk_columns, delta, detector
        )
        for primary_key, decision in skipped:
            self._audit_skip(scope, context, collection, primary_key, decision)

        if not needed_rows and not applied_deletes:
            # Пересчитывать нечего (все строки скипнуты, применённых удалений
            # нет): пайплайн не запускается, версия не растёт.
            return artifact

        # (3) Инкремент CH-012 только над значимыми строками (upsert по vector_id).
        before_sets = {
            self._pk_key(pk_columns, dict(row)): self._chunk_ids_of(
                collection, self._primary_key_of(pk_columns, dict(row))
            )
            for row in needed_rows
        }
        projection = self._projection_for(vector_artifact.model.model_id)
        refreshed = projection.refresh(
            artifact,
            DataDelta(source_epoch=delta.source_epoch, rows=needed_rows),
        )

        # (4) Chunk-diff N→M (рулинг 1): старый набор vector_id записи минус
        # новый (детерминированный вывод CH-012) → осиротевшие удаляются.
        orphan_count = self._delete_orphans(
            collection, pk_columns, needed_rows, delta.source_epoch, before_sets
        )

        # (4a) Распространение tombstone (M2): строка, доминируемая
        # tombstone'ом записи (поздний/out-of-order CDC по удалённой), получает
        # tombstone и на свои новые chunks — читатель CH-014 (canonical) не
        # отдаст её, невоскрешение собрано сквозняком.
        self._propagate_tombstones(
            scope, collection, pk_columns, needed_rows, delta.source_epoch
        )

        # (5) Причина в провенанс версии; счётчики честны после чистки
        # (vector_count — chunks, row_count — различимые записи; m5).
        records = self._backend.records(collection)
        distinct_records = len(
            {tuple(sorted(record.source.primary_key.items())) for record in records}
        )
        final = refreshed.model_copy(
            update={
                "provenance": _amend_provenance(refreshed.provenance, request),
                "vector_count": len(records),
                "row_count": distinct_records,
            }
        )

        # (6) Атомарная публикация новой версии; снимки применённых строк
        # фиксируются ПОСЛЕ publish (F3): crash до публикации оставляет
        # row_state прежним, и повтор той же дельты честно допубликовывает
        # версию (идемпотентный upsert по vector_id делает повтор безопасным).
        previous_version = self._visible_or_none(scope)
        version = self._index_version(final, request, delta.source_epoch)
        self._pointer.publish(scope, version)
        for row in needed_rows:
            self._row_state.record_row(
                scope,
                collection,
                self._primary_key_of(pk_columns, dict(row)),
                dict(row),
                source_epoch=delta.source_epoch,
            )
        self._audit_revectorization(
            scope,
            context,
            request,
            collection,
            old_index_version=previous_version,
            new_index_version=version.index_version,
            epoch=delta.source_epoch,
            entity_count=len(needed_rows) + applied_deletes,
            upserted=len(needed_rows),
            deleted=len(deleted_chunks) + orphan_count,
        )
        return final

    # --- полный пересчёт (mode=full) --------------------------------------- #

    def rebuild_full(
        self,
        *,
        spec: ProjectionSpec,
        dataset: DatasetArtifact,
        model_id: str,
        request: RevectorizationRequest,
        context: BrainContext,
    ) -> VectorProjectionArtifact:
        """Полный пересчёт по §18-триггеру «не по записи» (design.md решение 8).

        Триггеры смены модели/версии модели/чанкера/бэкенда/схемы/политики
        меняют само пространство или состав представления — пересчитываются ВСЕ
        векторы: пайплайн CH-012 ``full`` над текущим снапшотом новой
        моделью/конфигурацией → новая ``index_version`` → атомарный ``publish``
        (только после Validation+Lineage — шаги 12–13 пайплайна). Причина
        (что именно сменилось) — в провенанс версии и аудит. Эти триггеры не
        идут через детектор (он — про изменение записи).

        Args:
            spec: спецификация проекции (тип ``vector``).
            dataset: материализованный датасет текущего снапшота (CH-010).
            model_id: id модели пересчёта (новая модель/версия — фабрика
                ``projection_for`` собирает адаптер под неё).
            request: запрос с причиной (``mode`` обязан быть ``full``).
            context: контекст вызова.

        Returns:
            Новый :class:`VectorProjectionArtifact` полного пересчёта с
            причиной в провенансе; новая версия опубликована атомарно.

        Raises:
            ValueError: режим запроса не соответствует триггеру причины.
        """
        self._require_mode(request, "full")
        scope = TenantScope.from_context(context)
        projection = self._projection_for(model_id)
        artifact = projection.build(spec, dataset)
        final = artifact.model_copy(
            update={"provenance": _amend_provenance(artifact.provenance, request)}
        )
        previous_version = self._visible_or_none(scope)
        version = self._index_version(final, request, dataset.manifest.epoch_id)
        self._pointer.publish(scope, version)
        self._audit_revectorization(
            scope,
            context,
            request,
            final.projection_id,
            old_index_version=previous_version,
            new_index_version=version.index_version,
            epoch=dataset.manifest.epoch_id,
            entity_count=final.row_count,
            upserted=final.vector_count,
            deleted=0,
        )
        return final

    # --- исторический реплей (mode=replay) --------------------------------- #

    def replay(
        self,
        *,
        selector: DatasetSelector,
        spec: ProjectionSpec,
        epoch: EnterpriseEpoch | None,
        epoch_model_id: str,
        request: RevectorizationRequest,
        context: BrainContext,
    ) -> IndexVersion:
        """Живой реплей из прошлого epoch T — ОТДЕЛЬНАЯ версия (§30 п.6–8).

        Порядок (design.md решение 7): (1) ``require_epoch`` резолвит epoch T
        (CH-008, INV-DATA-004 — «сейчас» молча не подставляется); (2)
        ``DatasetMaterializer`` даёт датасет, пиненный на T (CH-010); (3)
        пайплайн CH-012 ``full`` над снапшотом T моделью ТОЙ эпохи
        (``epoch_model_id`` — из провенанса версии эпохи; текущая модель дала
        бы несопоставимое пространство, CH-014 решение 2); (4) результат
        регистрируется ``register_replay`` (INSERT, рулинг 4) — реплей-версия
        отличима от текущей, видимая версия не затрагивается. CH-015 версию
        только СОЗДАЁТ; права применяет читатель CH-014 (ТЕКУЩИЕ — отзыв прав
        историей не обходится). Снимает тупик ``search.epoch_unresolved``
        эталона CH-014 («материализация реплея — CH-015»).

        Args:
            selector: селектор датасета реплея (CH-010).
            spec: спецификация векторной проекции реплея.
            epoch: зафиксированный epoch T либо ``None`` (→ отказ).
            epoch_model_id: id модели ЭПОХИ T (из провенанса версии эпохи —
                например ``model`` артефакта проекции эпохи T).
            request: запрос с причиной (``mode`` обязан быть ``replay``,
                ``epoch_id`` обязателен).
            context: контекст вызова.

        Returns:
            Зарегистрированная реплей-:class:`IndexVersion` эпохи T
            (``index_version`` отличен от текущей видимой версии).

        Raises:
            FaultError: ``revectorization.replay_epoch_missing`` — запрос без
                ``epoch_id``; ``epoch.missing`` — epoch не разрешён
                (INV-DATA-004); ``dataset.epoch_not_current`` — материализация
                на прошлый epoch недоступна (нет клон-материализатора CH-009a).
            ValueError: режим запроса не соответствует триггеру причины либо
                ``epoch.id`` не равен ``request.epoch_id``.
        """
        self._require_mode(request, "replay")
        scope = TenantScope.from_context(context)
        if request.epoch_id is None:
            raise_fault(
                "revectorization.replay_epoch_missing",
                "историческая ревекторизация без разрешимого epoch отвергнута: "
                "ни as_of, ни зафиксированный epoch T — «сейчас» молча не "
                "подставляется (INV-DATA-004)",
            )
        resolved = require_epoch(epoch)
        if resolved.id != request.epoch_id:
            msg = (
                f"epoch запроса {request.epoch_id!r} не совпадает с разрешённым "
                f"epoch {resolved.id!r} — программная ошибка вызова"
            )
            raise ValueError(msg)
        dataset = self._materializer.materialize_at(selector, resolved)
        projection = self._projection_for(epoch_model_id)
        artifact = projection.build(spec, dataset)
        final = artifact.model_copy(
            update={"provenance": _amend_provenance(artifact.provenance, request)}
        )
        version = IndexVersion(
            index_version=f"idxr_{uuid4().hex}",
            backend=self._backend_name,
            collection=final.projection_id,
            model_ref=final.model,
            lineage=(
                request.reason.provenance_marker(),
                f"projection:{final.projection_id}",
                f"dataset:{final.dataset_id}",
                f"epoch:{resolved.id}",
                f"snapshot:{dataset.manifest.epoch_id}",
            ),
        )
        self._pointer.register_replay(scope, resolved.id, version)
        self._audit_revectorization(
            scope,
            context,
            request,
            final.projection_id,
            old_index_version=self._visible_or_none(scope),
            new_index_version=version.index_version,
            epoch=resolved.id,
            entity_count=final.row_count,
            upserted=final.vector_count,
            deleted=0,
        )
        return version

    # --- шаги оркестратора -------------------------------------------------- #

    def _require_mode(self, request: RevectorizationRequest, expected: str) -> None:
        """Сверяет режим запроса с операцией и режимом триггера причины.

        Raises:
            ValueError: режим не соответствует операции либо триггеру —
                программная ошибка вызова (реестр §18 задаёт режим триггера).
        """
        if request.mode != expected:
            msg = f"операция требует mode={expected!r}, запрошен {request.mode!r}"
            raise ValueError(msg)
        trigger_mode = self._triggers.mode_for(request.reason.trigger)
        if trigger_mode != request.mode:
            msg = (
                f"триггер {request.reason.trigger!r} исполняется в режиме "
                f"{trigger_mode!r} (реестр §18), запрошен {request.mode!r}"
            )
            raise ValueError(msg)

    def _build_detector(
        self, scope: TenantScope, artifact: ProjectionArtifact
    ) -> SemanticChangeDetector:
        """Собирает детектор из состава представления ПОСЛЕ Policy/PII-фильтра.

        Семантические колонки — те, что реально попадают в
        ``schema_aware_row_embedding``: решение политики CH-003 в точке
        ``pre_transform`` + ``prepare_transformation`` (исключённые PII/
        запрещённые колонки не в составе). Известные колонки — схема проекции.

        Raises:
            FaultError: ``policy.decision_missing`` — решение политики не
                разрешает трансформацию.
        """
        known = tuple(column.name for column in artifact.schema_.columns)
        decision = self._policy.evaluate(
            "pre_transform", scope, artifact.dataset_id, columns=known
        )
        semantic = prepare_transformation(decision, known)
        return SemanticChangeDetector(semantic_columns=semantic, known_columns=known)

    def _detect_rows(
        self,
        scope: TenantScope,
        collection: str,
        pk_columns: tuple[str, ...],
        delta: DataDelta,
        detector: SemanticChangeDetector,
    ) -> tuple[
        tuple[dict[str, object], ...],
        tuple[tuple[dict[str, str], ChangeDecision], ...],
    ]:
        """Прогоняет строки дельты через детектор: (значимые, пропущенные).

        Прежнее состояние (рулинг F1, fix-раунд 2): ТОЛЬКО снимок текущей
        версии проекции (``ProjectionRowState``); fallback'а на исходный
        Parquet нет — после первого инкремента исходный снапшот ненадёжен по
        построению (для удалённой записи он «воскрешал» прежние значения и
        давал ложный skip легитимного переввода). Нет снимка → изменение
        значимо (консервативно: новая запись / переввод после удаления /
        холодный старт). Инкремент со строго СТАРШИМ ключом, чем снимок записи
        (``delta.source_epoch < snapshot.source_epoch``), отбрасывается как
        out-of-order (F2, тот же компаратор CH-014 — симметрично
        невоскрешению): «ancient» не вытесняет «newest», ни в индексе, ни в
        row_state.
        """
        needed: list[dict[str, object]] = []
        skipped: list[tuple[dict[str, str], ChangeDecision]] = []
        for row in delta.rows:
            primary_key = self._primary_key_of(pk_columns, dict(row))
            snapshot = self._row_state.latest_row(scope, collection, primary_key)
            if snapshot is not None and delta.source_epoch < snapshot.source_epoch:
                skipped.append(
                    (
                        primary_key,
                        ChangeDecision(
                            needs_revectorization=False,
                            changed_columns=(),
                            significant_columns=(),
                            insignificant_columns=(),
                            reason=(
                                f"out-of-order: ключ дельты "
                                f"{delta.source_epoch!r} строго старше "
                                f"состояния записи "
                                f"{snapshot.source_epoch!r} — инкремент не "
                                "перезаписывает более новое (компаратор "
                                "CH-014, F2)"
                            ),
                        ),
                    )
                )
                continue
            previous = snapshot.row if snapshot is not None else None
            decision = detector.explain(previous, row)
            if decision.needs_revectorization:
                needed.append(dict(row))
            else:
                skipped.append((primary_key, decision))
        return tuple(needed), tuple(skipped)

    def _delete_records(
        self,
        scope: TenantScope,
        collection: str,
        pk_columns: tuple[str, ...],
        delta: DataDelta,
    ) -> tuple[int, tuple[str, ...]]:
        """Цикл удаления для ``delta.deleted``: tombstone ПЕРВЫМ, delete следом.

        Возвращает (число ПРИМЕНЁННЫХ удалений, удалённые chunk-id): удаления,
        отброшенные guard'ом out-of-order (F2), применёнными не считаются.

        Рулинг 2: tombstone (PG — авторитет видимости, CH-014 читает её оттуда)
        выписывается ДО чистки бэкенда; при частичном сбое между ними
        осиротевший chunk уже невидим, повтор чистки идемпотентен. Идентичность
        (рулинг M2, fix-раунд 1): tombstone выписывается и на идентичность
        ЗАПИСИ (авторитет доминирования процесса — по нему сверяются поздние
        строки дельт), и на каждый **canonical id chunk'а** записи (==
        ``vector_id`` CH-012, деривация пишущего пути CH-012/CH-013 — маппер
        uuid-kind тождественен) — по canonical читает живой резолвер CH-014.
        Версия tombstone — ``(epoch=delta.source_epoch, source_version=
        source_epoch)``: компаратор доминирования CH-014 не даёт позднему/
        повторному/out-of-order CDC воскресить запись.
        """
        applied = 0
        deleted_chunks: list[str] = []
        version = VectorSourceVersion(snapshot_id=delta.source_epoch)
        for primary_key in delta.deleted:
            snapshot = self._row_state.latest_row(scope, collection, primary_key)
            if snapshot is not None and delta.source_epoch < snapshot.source_epoch:
                # Out-of-order удаление (F2): состояние записи строго новее
                # ключа дельты — удаление не регрессирует индекс (его tombstone
                # всё равно не доминировал бы, а физическая чистка снесла бы
                # более новые chunks). Симметрично guard'у для строк.
                continue
            entity_id = revectorization_entity_id(pk_columns, primary_key)
            chunk_ids = self._chunk_ids_of(collection, primary_key)
            # Tombstone ПЕРВЫМ (рулинг 2): идентичность записи + каждый chunk.
            self._tombstones.tombstone(
                scope, collection, entity_id, version, epoch=delta.source_epoch
            )
            for chunk_id in chunk_ids:
                self._tombstones.tombstone(
                    scope, collection, chunk_id, version, epoch=delta.source_epoch
                )
            # Состояние записи снимается: последующий переввод — «новая»
            # запись, консервативная перевекторизация (C1/F1).
            self._row_state.forget_row(scope, collection, primary_key)
            applied += 1
            if chunk_ids:
                self._backend.delete(collection, chunk_ids)
                deleted_chunks.extend(chunk_ids)
        return applied, tuple(deleted_chunks)

    def _propagate_tombstones(
        self,
        scope: TenantScope,
        collection: str,
        pk_columns: tuple[str, ...],
        needed_rows: tuple[dict[str, object], ...],
        source_epoch: str,
    ) -> None:
        """Распространяет доминирующий tombstone записи на её новые chunks (M2).

        Поздний/повторный/out-of-order CDC по удалённой записи проходит через
        upsert (идемпотентность CH-012), но НЕ должен воскресить её у читателя
        CH-014: если версия вставки не превосходит строго tombstone записи
        (компаратор CH-014), новые chunks строки получают tombstone с ключом
        вставки — при равенстве ключей tombstone доминирует, chunk невидим по
        canonical. Легитимная строго более новая вставка не затрагивается
        (``is_visible`` истинно — распространения нет).
        """
        version = VectorSourceVersion(snapshot_id=source_epoch)
        for row in needed_rows:
            primary_key = self._primary_key_of(pk_columns, row)
            entity_id = revectorization_entity_id(pk_columns, primary_key)
            if self._tombstones.is_visible(scope, collection, entity_id, version):
                continue
            for chunk_id in self._chunk_ids_of(collection, primary_key):
                self._tombstones.tombstone(
                    scope, collection, chunk_id, version, epoch=source_epoch
                )

    def _delete_orphans(
        self,
        collection: str,
        pk_columns: tuple[str, ...],
        needed_rows: tuple[dict[str, object], ...],
        source_epoch: str,
        before_sets: dict[str, tuple[str, ...]],
    ) -> int:
        """Chunk-diff N→M (рулинг 1): осиротевшие старые chunks удаляются.

        Новый набор ``vector_id`` записи — chunks, выведенные CH-012 для
        снапшота дельты (ключ идентичности детерминирован: источник+PK+версия+
        стратегия+модель); осиротевшие = старый набор минус новый. Уменьшение
        числа chunks (было N, стало M<N) не оставляет старых.
        """
        orphan_count = 0
        for row in needed_rows:
            primary_key = self._primary_key_of(pk_columns, row)
            key = self._pk_key(pk_columns, row)
            new_ids = {
                record.vector_id
                for record in self._backend.records(collection)
                if record.source.primary_key == primary_key
                and record.source_version.snapshot_id == source_epoch
            }
            orphans = tuple(
                vector_id
                for vector_id in before_sets.get(key, ())
                if vector_id not in new_ids
            )
            if orphans:
                self._backend.delete(collection, orphans)
                orphan_count += len(orphans)
        return orphan_count

    def _chunk_ids_of(
        self, collection: str, primary_key: dict[str, str]
    ) -> tuple[str, ...]:
        """Возвращает набор ``vector_id`` записи (детерминированный, рулинг 1).

        Chunk-идентичность — существующий вывод CH-012: запись опознаётся по
        ``source.primary_key`` провенанса (все её chunks всех снапшотов).
        """
        return tuple(
            sorted(
                record.vector_id
                for record in self._backend.records(collection)
                if record.source.primary_key == primary_key
            )
        )

    @staticmethod
    def _primary_key_of(
        pk_columns: tuple[str, ...], row: dict[str, object]
    ) -> dict[str, str]:
        """Первичный ключ записи из строки дельты (форма CH-012, значения str)."""
        names = pk_columns if pk_columns else tuple(sorted(row))
        return {name: str(row[name]) for name in names}

    @staticmethod
    def _pk_key(pk_columns: tuple[str, ...], row: dict[str, object]) -> str:
        """Хешируемый ключ записи для словарей diff-наборов."""
        names = pk_columns if pk_columns else tuple(sorted(row))
        return _KEY_SEP.join(f"{name}={row[name]}" for name in names)

    def _index_version(
        self,
        artifact: VectorProjectionArtifact,
        request: RevectorizationRequest,
        snapshot_id: str,
    ) -> IndexVersion:
        """Собирает новую видимую версию индекса (единый коммит, решение 6)."""
        return IndexVersion(
            index_version=f"idx_{uuid4().hex}",
            backend=self._backend_name,
            collection=artifact.projection_id,
            model_ref=artifact.model,
            lineage=(
                request.reason.provenance_marker(),
                f"projection:{artifact.projection_id}",
                f"dataset:{artifact.dataset_id}",
                f"snapshot:{snapshot_id}",
            ),
        )

    def _visible_or_none(self, scope: TenantScope) -> str | None:
        """Текущая видимая версия для аудита «старая→новая» (или ``None``)."""
        try:
            return self._pointer.visible(scope).index_version
        except FaultError:
            # ``search.provider_unavailable`` — до первой публикации версии нет.
            return None

    def _audit_skip(
        self,
        scope: TenantScope,
        context: BrainContext,
        collection: str,
        primary_key: dict[str, str],
        decision: ChangeDecision,
    ) -> None:
        """Фиксирует skip несемантического изменения в аудите (задача 2.2)."""
        record = AuditRecord(
            id=f"aud_{uuid4().hex}",
            context=context,
            actor=context.actor,
            object_type="revectorization",
            object_id=collection,
            before=None,
            after={
                "decision": "skip",
                "primary_key": dict(primary_key),
                "changed_columns": list(decision.changed_columns),
                "insignificant_columns": list(decision.insignificant_columns),
                "reason": decision.reason,
            },
            result="success",
            recorded_at=self._clock.now(),
        )
        self._audit.append(scope, record)

    def _audit_revectorization(
        self,
        scope: TenantScope,
        context: BrainContext,
        request: RevectorizationRequest,
        collection: str,
        *,
        old_index_version: str | None,
        new_index_version: str,
        epoch: str,
        entity_count: int,
        upserted: int,
        deleted: int,
    ) -> None:
        """Пишет факт ревекторизации в аудит (задача 3.4, proposal «Аудит»).

        Факт запуска, триггер+причина, mode, затронутые entity, число
        upsert/delete, старая→новая ``index_version``, epoch — в audit-log
        (CH-003).
        """
        record = AuditRecord(
            id=f"aud_{uuid4().hex}",
            context=context,
            actor=context.actor,
            object_type="revectorization",
            object_id=collection,
            before=None,
            after={
                "trigger": request.reason.trigger,
                "details": dict(request.reason.details),
                "mode": request.mode,
                "entity_count": entity_count,
                "upserted": upserted,
                "deleted": deleted,
                "old_index_version": old_index_version,
                "new_index_version": new_index_version,
                "epoch": epoch,
            },
            result="success",
            recorded_at=self._clock.now(),
        )
        self._audit.append(scope, record)


def _amend_provenance(
    provenance: BrainProvenance, request: RevectorizationRequest
) -> BrainProvenance:
    """Дописывает маркер причины §18 в провенанс версии (задача 3.4).

    Причина каждой ревекторизации разрешима из провенанса артефакта: маркер
    ``revectorization:<trigger>[:детали]`` добавляется во ``inputs`` записи
    Lineage Recorder CH-012 (Update Lineage, §17).
    """
    marker = request.reason.provenance_marker()
    if marker in provenance.inputs:
        return provenance
    return provenance.model_copy(update={"inputs": (*provenance.inputs, marker)})


__all__ = [
    "EpochDatasetMaterializer",
    "PublishedIndexPointerStore",
    "RevectorizationBackend",
    "RevectorizationService",
    "TombstoneStore",
    "VectorProjectionPort",
    "revectorization_entity_id",
]
