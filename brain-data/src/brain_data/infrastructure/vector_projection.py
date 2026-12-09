"""Адаптер проекции ``vector`` за портом DataProjection (CH-012, задача 3.1).

Реализация порта :class:`~brain_data.application.projection.DataProjection` для
типа ``vector`` (design.md решение 1): векторизация — тип проекции реестра
CH-011, а не отдельный plane. Сигнатуры операций — строго по порту
(``build(spec, dataset)`` / ``validate(artifact)`` / ``refresh(artifact,
delta)``); контекст вызова, id модели и резолвер датасета-источника приходят в
КОНСТРУКТОР (паттерн :class:`~brain_data.infrastructure.sql_projection.SqlProjection`)
— адаптер структурно удовлетворяет Protocol и регистрируется в
``ProjectionTypeRegistry`` как тип ``vector`` как есть.

* :meth:`VectorProjection.build` — читает содержимое датасета CH-010 из его
  Parquet-артефакта (extra ``datasets``, ленивый guard как у
  :mod:`sql_projection`), собирает :class:`VectorizationInput` (версия источника
  = ``manifest.epoch_id`` — вектор разрешим до снапшота, INV-DATA-009) и
  запускает :class:`VectorizationPipeline` (13 шагов, durable ``DataRun``).
  Результат — :class:`VectorProjectionArtifact` с провенансом шага 13 (Lineage
  Recorder): ``inputs = (dataset_id, epoch_id)``;
* :meth:`VectorProjection.validate` — счётчики записей: число векторов бэкенда
  (``writer.count``) против ``artifact.vector_count`` и против числа записей
  датасета-источника (каждая запись датасета покрыта вектором; векторы дельт
  сверх датасета легитимны). Расхождение → отрицательный
  :class:`ValidationResult` с перечнем измерений;
* :meth:`VectorProjection.refresh` — MVP-инкремент по :class:`DataDelta`:
  векторизует ТОЛЬКО строки дельты (режим ``incremental``, версия источника =
  ``delta.source_epoch``), upsert идемпотентен по ``vector_id`` — повтор
  безопасен. Возвращается НОВЫЙ артефакт следующей версии; прежняя иммутабельна
  (как у CH-010/011). Семантика дельты — append (строки под новым epoch).

Имя коллекции векторов ВСЕГДА равно ``projection_id`` артефакта (как имя
таблицы у ``SqlProjection``) — validate/refresh восстанавливают его из
артефакта без внешних параметров.

Координаты источника в провенансе вектора (:class:`VectorSource`): ``system`` =
``manifest.source_id`` (разрешим к реестру CH-007), ``database`` = неймспейс
схемы источника (или ``default``), ``table`` = имя таблицы схемы. Обратная
разрешимость (INV-DATA-009) идёт по ``dataset_id`` провенанса артефакта + PK
записи: :func:`resolve_vector_source_row` находит исходную строку артефакта
датасета по паттерну ``resolve_source_row`` CH-011.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_data.application.projection import ensure_no_unhandled_deletes
from brain_data.application.vectorization import DatasetRow, VectorizationInput
from brain_data.domain.projection import ValidationResult
from brain_data.domain.revectorization import revectorization_entity_id
from brain_data.domain.vectorization import (
    VectorizationRequest,
    VectorProjectionArtifact,
    VectorSourceVersion,
    require_vector_artifact,
)
from brain_data.infrastructure.sql_projection import (
    _load_pyarrow_parquet,
    resolve_source_row,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from brain_fabric.domain.context import BrainContext

    from brain_data.application.vectorization import (
        VectorizationPipeline,
        VectorWriter,
    )
    from brain_data.domain.dataset import DatasetArtifact
    from brain_data.domain.projection import (
        DataDelta,
        ProjectionArtifact,
        ProjectionSpec,
    )
    from brain_data.domain.schema_artifact import TableSchema
    from brain_data.domain.vectorization import VectorRecord

# Разделитель компонентов ключа _source_row_id (US — как в sql_projection).
_KEY_SEP = "\x1f"


def _primary_key_of(
    pk_columns: tuple[str, ...], row: dict[str, object]
) -> dict[str, str]:
    """Строит первичный ключ записи вектора из строки датасета.

    Значения — строкой (``str``, round-trip-стабильно, как ``_source_row_id``
    CH-011). Без PK у таблицы идентичность выводится из всех колонок (fallback
    ``_source_row_id`` — запись всё равно разрешима к источнику).
    """
    names = pk_columns if pk_columns else tuple(sorted(row))
    return {name: str(row[name]) for name in names}


def _row_id_from_primary_key(
    pk_columns: tuple[str, ...], primary_key: dict[str, str]
) -> str:
    """Восстанавливает ``_source_row_id`` CH-011 из первичного ключа записи.

    Формат идентичен ``sql_projection._source_row_id``; единая точка формата —
    :func:`revectorization_entity_id` домена (fix-раунд 1 CH-015, m6): по нему
    запись вектора разрешима к исходной строке артефакта датасета, и по нему же
    ставится tombstone записи — дрейф формата исключён делегированием.
    """
    return revectorization_entity_id(pk_columns, primary_key)


def resolve_vector_source_row(
    dataset: DatasetArtifact, record: VectorRecord
) -> dict[str, object] | None:
    """Разрешает вектор к исходной записи артефакта датасета (INV-DATA-009).

    По провенансу записи (``source.primary_key``) восстанавливается
    идентификатор исходной записи (паттерн ``resolve_source_row`` CH-011) и
    находится строка в содержимом артефакта датасета. Дальше цепочка ведёт до
    снапшота: ``record.source_version.snapshot_id`` == ``manifest.epoch_id``
    датасета (обход ``provenance.inputs`` артефакта доводит до epoch).

    Args:
        dataset: артефакт датасета-источника векторной проекции.
        record: запись вектора с провенансом источника.

    Returns:
        Исходная строка датасета (колонка → значение) либо ``None``, если по
        провенансу строка не найдена (идентичность не разрешима).

    Raises:
        RuntimeError: extra ``datasets`` (pyarrow) не установлен.
    """
    pk_columns = tuple(dataset.manifest.schema_.primary_key)
    row_id = _row_id_from_primary_key(pk_columns, record.source.primary_key)
    return resolve_source_row(dataset, row_id)


class VectorProjection:
    """Адаптер проекции ``vector``: build/validate/refresh через пайплайн CH-012.

    Сигнатуры операций — строго по порту :class:`DataProjection`; контекст,
    id модели и резолвер датасета — зависимости конструктора (паттерн
    ``SqlProjection``). Имя коллекции векторов == ``projection_id`` артефакта.
    """

    def __init__(
        self,
        *,
        pipeline: VectorizationPipeline,
        writer: VectorWriter,
        context: BrainContext,
        model_id: str,
        dataset_for: Callable[[str], DatasetArtifact],
    ) -> None:
        """Принимает пайплайн, писатель, контекст, модель и резолвер датасета.

        Args:
            pipeline: оркестратор векторизации (13 шагов, durable ``DataRun``).
            writer: порт записи векторов ТОГО ЖЕ бэкенда, что у пайплайна —
                validate сверяет счётчик коллекции через ``count``.
            context: контекст вызова (несёт арендатора; передаётся в run).
            model_id: id модели эмбеддингов (разрешается реестром пайплайна;
                незарегистрированная → ``vector.model_unregistered``).
            dataset_for: резолвер ``dataset_id -> DatasetArtifact`` — validate и
                refresh получают по порту только артефакт проекции; датасет
                разрешается по ``artifact.dataset_id`` (чтение каталога CH-010).
        """
        self._pipeline = pipeline
        self._writer = writer
        self._context = context
        self._model_id = model_id
        self._dataset_for = dataset_for

    @staticmethod
    def _projection_id(spec: ProjectionSpec, dataset: DatasetArtifact) -> str:
        """Идентификатор проекции (== имя коллекции): из параметров либо по датасету."""
        return spec.parameters.get("projection_id") or (
            f"prj_{dataset.manifest.dataset_id}_{spec.projection_type}"
        )

    @staticmethod
    def _read_dataset_rows(
        dataset: DatasetArtifact,
    ) -> tuple[DatasetRow, ...]:
        """Читает строки датасета из Parquet-артефакта как :class:`DatasetRow`.

        Каждая строка несёт первичный ключ (по ключам discovery схемы манифеста,
        значения строкой) — обратная разрешимость вектора к строке (INV-DATA-009).

        Raises:
            RuntimeError: extra ``datasets`` (pyarrow) не установлен.
        """
        parquet = _load_pyarrow_parquet()
        table = parquet.read_table(dataset.content_path)
        schema = dataset.manifest.schema_
        pk_columns = tuple(schema.primary_key)
        column_names = [column.name for column in schema.columns]
        pydata = table.to_pydict()
        row_count = len(pydata[column_names[0]]) if column_names else 0
        rows = []
        for index in range(row_count):
            values: dict[str, object] = {
                name: pydata[name][index] for name in column_names
            }
            rows.append(
                DatasetRow(
                    values=values, primary_key=_primary_key_of(pk_columns, values)
                )
            )
        return tuple(rows)

    def _vectorization_input(
        self,
        dataset: DatasetArtifact,
        schema: TableSchema,
        rows: tuple[DatasetRow, ...],
        snapshot_id: str,
    ) -> VectorizationInput:
        """Собирает вход пайплайна из артефакта датасета и версии источника."""
        manifest = dataset.manifest
        return VectorizationInput(
            dataset_id=manifest.dataset_id,
            system=manifest.source_id,
            database=schema.namespace or "default",
            table=schema.name,
            schema_columns=tuple(column.name for column in schema.columns),
            source_version=VectorSourceVersion(snapshot_id=snapshot_id),
            rows=rows,
        )

    def build(
        self, spec: ProjectionSpec, dataset: DatasetArtifact
    ) -> VectorProjectionArtifact:
        """Строит векторную проекцию: пайплайн CH-012 из Parquet-артефакта датасета.

        Читает содержимое датасета (CH-010), запускает 13-шаговый пайплайн
        (политика ДО эмбеддинга, батчи-чекпоинты, идемпотентный upsert в
        коллекцию == ``projection_id``) и собирает
        :class:`VectorProjectionArtifact` из :class:`VectorizationResult`.
        Провенанс артефакта — запись шага 13 (Lineage Recorder):
        ``inputs = (dataset_id, epoch_id)`` — артефакт разрешим к датасету и
        снапшоту (INV-DATA-009); тип ``vector`` и производность — по построению
        (INV-DATA-002).

        Args:
            spec: спецификация (тип ``vector``; параметры ``projection_id``,
                ``strategy`` — дефолт ``schema_aware_row_embedding``,
                ``target_backend`` — дефолт ``pgvector``).
            dataset: материализованный датасет-источник (CH-010).

        Returns:
            :class:`VectorProjectionArtifact` версии 1.

        Raises:
            FaultError: ``vector.strategy_unregistered`` /
                ``vector.model_unregistered`` — стратегия/модель не в реестрах;
                ``policy.decision_missing`` — политика не разрешает.
            RuntimeError: extra ``datasets`` (pyarrow) не установлен либо
                пайплайн завершился без провенанса (программная ошибка).
        """
        manifest = dataset.manifest
        schema = manifest.schema_
        projection_id = self._projection_id(spec, dataset)
        rows = self._read_dataset_rows(dataset)
        request = VectorizationRequest(
            dataset_id=manifest.dataset_id,
            strategy=spec.parameters.get("strategy", "schema_aware_row_embedding"),
            target_backend=spec.parameters.get("target_backend", "pgvector"),
            target_collection=projection_id,
            pin_source_version=manifest.epoch_id,
            mode="full",
        )
        source = self._vectorization_input(dataset, schema, rows, manifest.epoch_id)
        result = self._pipeline.run(
            request, source, self._context, model_id=self._model_id
        )
        if result.provenance is None:  # pragma: no cover — страж контракта
            msg = "пайплайн завершился без провенанса Lineage Recorder"
            raise RuntimeError(msg)
        return VectorProjectionArtifact(
            projection_id=projection_id,
            dataset_id=manifest.dataset_id,
            projection_type=spec.projection_type,
            schema=schema,
            row_count=len(rows),
            version=1,
            provenance=result.provenance,
            strategy=result.chunker.strategy,
            model=result.model,
            dimension=result.model.dimension,
            vector_count=len(result.vectors),
        )

    def validate(self, artifact: ProjectionArtifact) -> ValidationResult:
        """Сверяет счётчики записей: бэкенд против артефакта и датасета-источника.

        Измерения (перечислены в результате):

        * ``vector_count`` — число векторов коллекции бэкенда (``writer.count``,
          коллекция == ``projection_id``) против ``artifact.vector_count``
          (кумулятивен после refresh);
        * ``dataset_coverage`` — каждая запись датасета-источника покрыта
          вектором: счётчик бэкенда не меньше ``manifest.row_count`` датасета
          (векторы дельт сверх датасета легитимны).

        Расхождение → отрицательный результат с перечнем измерений; невалидная
        проекция помечается явно (не используется молча).

        Args:
            artifact: артефакт векторной проекции (:class:`VectorProjectionArtifact`).

        Returns:
            :class:`ValidationResult` с вердиктом и измерениями.

        Raises:
            ValueError: артефакт не векторной проекции — программная ошибка
                вызова (реестр типов направляет сюда только тип ``vector``).
        """
        vector_artifact = require_vector_artifact(artifact)
        dataset = self._dataset_for(artifact.dataset_id)
        checked_dimensions = ("vector_count", "dataset_coverage")
        mismatches: list[str] = []

        actual = self._writer.count(artifact.projection_id)
        if actual != vector_artifact.vector_count:
            mismatches.append(
                f"vector_count: бэкенд {actual} против артефакта "
                f"{vector_artifact.vector_count}"
            )
        if actual < dataset.manifest.row_count:
            mismatches.append(
                f"dataset_coverage: векторов {actual} меньше записей датасета "
                f"{dataset.manifest.row_count}"
            )
        return ValidationResult(
            is_valid=not mismatches,
            checked_dimensions=checked_dimensions,
            mismatches=tuple(mismatches),
        )

    def refresh(
        self, artifact: ProjectionArtifact, delta: DataDelta
    ) -> VectorProjectionArtifact:
        """MVP-инкремент: векторизует строки дельты, идемпотентный upsert.

        Пайплайн запускается в режиме ``incremental`` ТОЛЬКО над строками
        дельты (версия источника = ``delta.source_epoch`` — векторы дельты
        разрешимы к СВОЕМУ моменту источника); upsert идемпотентен по
        ``vector_id`` — повтор refresh той же дельты не удваивает векторы.
        Возвращается НОВЫЙ артефакт следующей версии (кумулятивные счётчики,
        свежий провенанс Lineage Recorder); прежняя версия иммутабельна.
        Семантика дельты — append (паттерн CH-011); пустая дельта — no-op
        refresh (новая версия с теми же счётчиками).

        Удаления стандартный порт НЕ обрабатывает (fix-раунд 1, M3): путь
        удалений (tombstone-первым + чистка chunks) идёт через
        ``RevectorizationService`` CH-015 — непустой ``delta.deleted``
        отвергается явным ``projection.deleted_unsupported``, а не теряется
        молча.

        Args:
            artifact: артефакт прежней версии (:class:`VectorProjectionArtifact`).
            delta: append-набор строк-приращений с ``source_epoch``
                (``deleted`` обязан быть пуст).

        Returns:
            НОВЫЙ :class:`VectorProjectionArtifact` версии ``version + 1``.

        Raises:
            FaultError: ``projection.deleted_unsupported`` — дельта несёт
                удалённые ключи, которые этот порт не обрабатывает (цикл
                удаления — RevectorizationService CH-015).
            ValueError: артефакт не векторной проекции — программная ошибка.
            RuntimeError: пайплайн завершился без провенанса (программная
                ошибка).
        """
        ensure_no_unhandled_deletes(delta)
        vector_artifact = require_vector_artifact(artifact)
        dataset = self._dataset_for(artifact.dataset_id)
        schema = artifact.schema_
        pk_columns = tuple(schema.primary_key)
        rows = tuple(
            DatasetRow(
                values=dict(row), primary_key=_primary_key_of(pk_columns, dict(row))
            )
            for row in delta.rows
        )
        request = VectorizationRequest(
            dataset_id=artifact.dataset_id,
            strategy=vector_artifact.strategy,
            target_backend="pgvector",
            target_collection=artifact.projection_id,
            pin_source_version=delta.source_epoch,
            mode="incremental",
        )
        source = self._vectorization_input(dataset, schema, rows, delta.source_epoch)
        result = self._pipeline.run(
            request, source, self._context, model_id=self._model_id
        )
        if result.provenance is None:  # pragma: no cover — страж контракта
            msg = "пайплайн завершился без провенанса Lineage Recorder"
            raise RuntimeError(msg)
        return VectorProjectionArtifact(
            projection_id=artifact.projection_id,
            dataset_id=artifact.dataset_id,
            projection_type=artifact.projection_type,
            schema=schema,
            row_count=vector_artifact.row_count + len(rows),
            version=artifact.version + 1,
            provenance=result.provenance,
            strategy=vector_artifact.strategy,
            model=vector_artifact.model,
            dimension=vector_artifact.dimension,
            vector_count=vector_artifact.vector_count + len(result.vectors),
        )


__all__ = [
    "VectorProjection",
    "resolve_vector_source_row",
]
