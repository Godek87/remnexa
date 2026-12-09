"""Референсный адаптер проекции: SQL-таблица в PostgreSQL (infrastructure, CH-011).

Реализация порта :class:`~brain_data.application.projection.DataProjection` для
типа ``sql`` (design.md решение 2, MVP). Сигнатуры операций — строго по порту
(``build(spec, dataset)`` / ``validate(artifact)`` / ``refresh(artifact,
delta)``): скоуп арендатора и резолвер датасета-источника приходят в КОНСТРУКТОР
(fix-раунд 1, Important-1) — адаптер структурно удовлетворяет Protocol и
регистрируется в ``ProjectionTypeRegistry`` как есть.

* :meth:`SqlProjection.build` — читает содержимое датасета CH-010 из его
  Parquet-артефакта (драйвер ``pyarrow`` — optional-extra ``datasets``,
  импортируется лениво за guard'ом, как в :mod:`parquet_writer`) и материализует
  таблицу-проекцию в PostgreSQL под RLS-скоупом арендатора (паттерн стора
  CH-002/каталога CH-010: колонка арендатора + FORCE ROW LEVEL SECURITY,
  роль приложения без BYPASSRLS). Каждая строка проекции несёт идентификатор
  исходной записи датасета (``_source_row_id`` — канонический join значений
  ключей discovery из схемы манифеста, design.md решение 5): по нему запись
  проекции разрешима к исходной строке артефакта датасета. Результат —
  :class:`ProjectionArtifact` с ``provenance.inputs = (dataset_id,)``;
* :meth:`SqlProjection.validate` — сверяет проекцию с датасетом-источником
  (разрешается резолвером конструктора по ``artifact.dataset_id``) по трём
  измерениям (счётчики строк, идентичность записей по ключам, схема);
  расхождение → отрицательный :class:`ValidationResult` с перечнем измерений
  (``mismatches``);
* :meth:`SqlProjection.refresh` — применяет :class:`DataDelta` (append-строки) и
  возвращает НОВЫЙ :class:`ProjectionArtifact` следующей версии; прежняя версия
  неизменна.

Форма версионирования (решение адаптера, задокументировано): **version-колонка**
с КУМУЛЯТИВНОЙ семантикой версии. Таблица-проекция одна на (арендатор,
``projection_id``; имя таблицы == ``projection_id`` — восстановимо из артефакта);
строки помечены колонкой ``_projection_version`` = номер версии, ПРИНЁСШЕЙ
строку. Версия N — срез «все строки с ``_projection_version`` ≤ N»: ``refresh``
добавляет ТОЛЬКО строки дельты под номером ``N+1``, не переписывая прежние
(инкрементально, без полного перестроения), а чтение версии N+1 отдаёт
накопительный срез (строки базовой версии + все дельты до N+1 включительно) —
``row_count`` артефакта кумулятивен и сходится с чтением (fix-раунд 1,
Important-2). Прежняя версия иммутабельна: её срез (≤ N) не меняется добавлением
строк под N+1. Альтернатива «таблица-на-версию» отклонена: дороже по DDL при той
же гарантии.

Иммутабельность строк: реальный страж — ТРИГГЕР, отвергающий UPDATE/DELETE
(приём CH-003). ``REVOKE UPDATE, DELETE`` в DDL — вспомогательная гигиена, а не
защита: роль приложения — владелец таблицы-проекции и может вернуть себе права;
триггер же срабатывает независимо от привилегий (fix-раунд 1, Minor-1).

Идентификаторы (имя таблицы-проекции, колонки схемы) приходят из спецификации и
манифеста и подставляются через ``psycopg.sql`` (безопасное экранирование, §15
стандарта) — не конкатенацией строк. Значения — параметрами.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg import sql

from brain_data.application.projection import ensure_no_unhandled_deletes
from brain_data.domain.projection import (
    ProjectionArtifact,
    ValidationResult,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from datetime import datetime

    import psycopg
    from brain_fabric.domain.scope import TenantScope

    from brain_data.domain.dataset import DatasetArtifact
    from brain_data.domain.projection import DataDelta, ProjectionSpec
    from brain_data.domain.schema_artifact import TableSchema

# Служебные колонки проекции: идентичность исходной записи и версия строки.
_SOURCE_ROW_ID = "_source_row_id"
_VERSION_COLUMN = "_projection_version"
_TENANT_COLUMN = "_tenant_id"

# Разделитель компонентов ключа в _source_row_id (US, как в fingerprint селектора).
_KEY_SEP = "\x1f"


def _load_pyarrow_parquet() -> Any:  # noqa: ANN401 — модуль без стабов (как parquet_writer)
    """Лениво импортирует ``pyarrow.parquet`` (extra ``datasets``).

    Returns:
        Модуль ``pyarrow.parquet`` (чтение Parquet-артефакта датасета).

    Raises:
        RuntimeError: extra ``datasets`` не установлен (``pyarrow`` отсутствует)
            — импорт за guard'ом, чтобы ядро жило без тяжёлого драйвера (паттерн
            :mod:`parquet_writer`).
    """
    try:
        import pyarrow.parquet
    except ImportError as exc:  # pragma: no cover — путь без extra
        msg = "SQL-проекция требует optional-extra 'datasets' (pyarrow)"
        raise RuntimeError(msg) from exc
    return pyarrow.parquet


def _source_row_id(pk_columns: Sequence[str], row: dict[str, object]) -> str:
    """Строит канонический идентификатор исходной записи из ключей discovery.

    Идентификатор — детерминированный join значений PK-колонок (порядок ключа) со
    служебным разделителем: по нему запись проекции разрешима к исходной строке
    артефакта датасета (design.md решение 5). Если у таблицы нет PK (пустой
    ``pk_columns``), идентичность выводится из всех значений строки — запись всё
    равно разрешима к источнику (fallback, а не тихий пропуск идентичности).

    Значения приводятся к строке через ``str`` (не ``repr``): идентификатор
    round-trip-стабилен между типизированным содержимым датасета (Parquet: ``1``
    как int) и текстовыми колонками таблицы-проекции (``'1'`` как text) — по нему
    запись проекции разрешается к исходной строке независимо от того, откуда
    прочитано значение ключа.

    Args:
        pk_columns: имена колонок первичного ключа (порядок ключа схемы).
        row: строка как отображение колонка → значение.

    Returns:
        Строка-идентификатор исходной записи (стабильна в рамках схемы).
    """
    if pk_columns:
        parts = [f"{name}={row[name]!s}" for name in pk_columns]
    else:
        parts = [f"{name}={row[name]!s}" for name in sorted(row)]
    return _KEY_SEP.join(parts)


class _SqlProjectionRow:
    """Строка проекции: идентификатор исходной записи и значения колонок."""

    def __init__(self, source_row_id: str, values: dict[str, object]) -> None:
        """Сохраняет идентификатор исходной записи и значения колонок строки."""
        self.source_row_id = source_row_id
        self.values = values


class SqlProjection:
    """Адаптер проекции ``sql``: таблица PostgreSQL из Parquet-артефакта датасета.

    Сигнатуры операций — строго по порту :class:`DataProjection` (build/validate/
    refresh без дополнительных аргументов): скоуп арендатора, часы и резолвер
    датасета-источника — зависимости КОНСТРУКТОРА (fix-раунд 1, Important-1),
    поэтому адаптер структурно удовлетворяет Protocol и регистрируется в
    ``ProjectionTypeRegistry`` как есть. Имя таблицы-проекции всегда равно
    ``projection_id`` артефакта — validate/refresh восстанавливают его из
    артефакта без внешних параметров.
    """

    def __init__(
        self,
        dsn: str,
        scope: TenantScope | None,
        clock_now: Callable[[], datetime],
        dataset_for: Callable[[str], DatasetArtifact],
    ) -> None:
        """Принимает DSN роли приложения, скоуп, часы и резолвер датасета.

        Args:
            dsn: DSN роли приложения PostgreSQL (без BYPASSRLS — RLS-скоуп).
            scope: скоуп арендатора адаптера; операции без скоупа отвергаются
                (``scope.missing_tenant``) — паттерн скоуп-сторов CH-002.
            clock_now: вызываемое ``() -> datetime`` для ``created_at``
                провенанса (момент построения наблюдаем, стандарт §24).
            dataset_for: резолвер ``dataset_id -> DatasetArtifact`` — validate
                сверяет проекцию с датасетом-источником, а по порту получает
                только артефакт проекции; датасет разрешается по
                ``artifact.dataset_id`` (обычно — чтение из каталога CH-010).
        """
        self._scoped = ScopedPostgres(dsn)
        self._scope = scope
        self._now = clock_now
        self._dataset_for = dataset_for

    @staticmethod
    def _projection_id(spec: ProjectionSpec, dataset: DatasetArtifact) -> str:
        """Идентификатор проекции (== имя таблицы): из параметров либо по датасету."""
        return spec.parameters.get("projection_id") or (
            f"prj_{dataset.manifest.dataset_id}_{spec.projection_type}"
        )

    def _create_table_sql(self, table: str, schema: TableSchema) -> sql.Composed:
        """DDL таблицы-проекции: колонки схемы + служебные + RLS под скоупом.

        Все идентификаторы (таблица, колонки) экранируются ``psycopg.sql``.
        Таблица несёт колонку арендатора и FORCE ROW LEVEL SECURITY с политикой
        по ``current_setting('app.tenant_id')`` — чужой арендатор неотличим от
        «не существует» (паттерн каталога CH-010). Иммутабельность строк
        (append-only, прежние версии не меняются) принуждает ТРИГГЕР-страж,
        отвергающий UPDATE/DELETE (приём CH-003): он срабатывает независимо от
        привилегий. ``REVOKE UPDATE, DELETE`` — вспомогательная гигиена, не
        защита: роль приложения — владелец таблицы и может вернуть себе права
        (fix-раунд 1, Minor-1).
        """
        column_defs = [
            sql.SQL("{name} text").format(name=sql.Identifier(column.name))
            for column in schema.columns
        ]
        table_ident = sql.Identifier(table)
        trigger_fn = sql.Identifier(f"{table}_immutable_guard")
        trigger_name = sql.Identifier(f"{table}_immutable")
        policy_name = sql.Identifier(f"{table}_tenant_isolation")
        return sql.SQL(
            "DROP TABLE IF EXISTS {table} CASCADE;"
            "CREATE TABLE {table} ("
            "{source_row_id} text NOT NULL,"
            "{version} integer NOT NULL,"
            "{tenant} text NOT NULL,"
            "{columns});"
            "ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;"
            "ALTER TABLE {table} FORCE ROW LEVEL SECURITY;"
            "DROP POLICY IF EXISTS {policy} ON {table};"
            "CREATE POLICY {policy} ON {table}"
            " USING ({tenant} = current_setting('app.tenant_id', true));"
            "GRANT SELECT, INSERT ON {table} TO brain_app;"
            "REVOKE UPDATE, DELETE ON {table} FROM brain_app;"
            "CREATE OR REPLACE FUNCTION {trigger_fn}() RETURNS trigger"
            " LANGUAGE plpgsql AS $guard$ BEGIN"
            " RAISE EXCEPTION 'projection.immutable_violation: % отвергнут', TG_OP;"
            " END; $guard$;"
            "CREATE TRIGGER {trigger_name}"
            " BEFORE UPDATE OR DELETE ON {table}"
            " FOR EACH ROW EXECUTE FUNCTION {trigger_fn}();"
        ).format(
            table=table_ident,
            source_row_id=sql.Identifier(_SOURCE_ROW_ID),
            version=sql.Identifier(_VERSION_COLUMN),
            tenant=sql.Identifier(_TENANT_COLUMN),
            columns=sql.SQL(", ").join(column_defs),
            policy=policy_name,
            trigger_fn=trigger_fn,
            trigger_name=trigger_name,
        )

    def _insert_rows_sql(self, table: str, schema: TableSchema) -> sql.Composed:
        """INSERT одной строки проекции: служебные колонки + колонки схемы."""
        data_columns = [sql.Identifier(column.name) for column in schema.columns]
        all_columns = [
            sql.Identifier(_SOURCE_ROW_ID),
            sql.Identifier(_VERSION_COLUMN),
            sql.Identifier(_TENANT_COLUMN),
            *data_columns,
        ]
        placeholders = [sql.Placeholder()] * len(all_columns)
        return sql.SQL("INSERT INTO {table} ({columns}) VALUES ({values})").format(
            table=sql.Identifier(table),
            columns=sql.SQL(", ").join(all_columns),
            values=sql.SQL(", ").join(placeholders),
        )

    def _read_dataset_rows(
        self, dataset: DatasetArtifact
    ) -> tuple[list[str], list[dict[str, object]]]:
        """Читает содержимое датасета из Parquet-артефакта (колонки, строки).

        Returns:
            Пара ``(column_names, rows)``: имена колонок в порядке схемы и строки
            как отображения колонка → значение.
        """
        parquet = _load_pyarrow_parquet()
        table = parquet.read_table(dataset.content_path)
        column_names = [column.name for column in dataset.manifest.schema_.columns]
        pydata = table.to_pydict()
        row_count = len(pydata[column_names[0]]) if column_names else 0
        rows = [
            {name: pydata[name][index] for name in column_names}
            for index in range(row_count)
        ]
        return column_names, rows

    def _write_rows(
        self,
        conn: psycopg.Connection[tuple[object, ...]],
        table: str,
        schema: TableSchema,
        tenant_id: str,
        version: int,
        rows: Sequence[_SqlProjectionRow],
    ) -> None:
        """Пишет строки проекции указанной версии в таблицу (append-only)."""
        insert_sql = self._insert_rows_sql(table, schema)
        data_names = [column.name for column in schema.columns]
        for row in rows:
            params: list[object] = [row.source_row_id, version, tenant_id]
            params.extend(row.values.get(name) for name in data_names)
            conn.execute(insert_sql, params)

    def _provenance(self, projection_id: str, dataset_id: str) -> BrainProvenance:
        """Провенанс артефакта проекции: inputs = (dataset_id,), момент — часы."""
        return BrainProvenance(
            source=f"projection:{projection_id}",
            producer="brain-data",
            inputs=(dataset_id,),
            created_at=self._now(),
        )

    def build(
        self, spec: ProjectionSpec, dataset: DatasetArtifact
    ) -> ProjectionArtifact:
        """Строит sql-проекцию: таблица PostgreSQL из Parquet-артефакта датасета.

        Читает содержимое датасета (Parquet CH-010), создаёт таблицу-проекцию
        (имя == ``projection_id``) под RLS-скоупом арендатора конструктора и
        записывает строки версии 1 — каждая несёт ``_source_row_id``
        (идентичность исходной записи по ключам discovery). Результат —
        :class:`ProjectionArtifact` с ``provenance.inputs = (dataset_id,)``
        (construction-time инвариант модели дополнительно принуждает
        разрешимость к датасету — ревью G1).

        Args:
            spec: спецификация проекции (тип ``sql``, параметр ``projection_id``).
            dataset: материализованный датасет-источник (CH-010).

        Returns:
            :class:`ProjectionArtifact` версии 1 с провенансом на ``dataset_id``.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
            RuntimeError: extra ``datasets`` (pyarrow) не установлен.
        """
        checked = require_scope(self._scope)
        manifest = dataset.manifest
        schema = manifest.schema_
        pk_columns = list(schema.primary_key)
        projection_id = self._projection_id(spec, dataset)

        _, source_rows = self._read_dataset_rows(dataset)
        projection_rows = [
            _SqlProjectionRow(_source_row_id(pk_columns, row), row)
            for row in source_rows
        ]

        with self._scoped.connection(checked) as conn:
            conn.execute(self._create_table_sql(projection_id, schema))
            self._write_rows(
                conn, projection_id, schema, checked.tenant_id, 1, projection_rows
            )

        return ProjectionArtifact(
            projection_id=projection_id,
            dataset_id=manifest.dataset_id,
            projection_type=spec.projection_type,
            schema=schema,
            row_count=len(projection_rows),
            version=1,
            provenance=self._provenance(projection_id, manifest.dataset_id),
        )

    def read_rows(self, artifact: ProjectionArtifact) -> tuple[_SqlProjectionRow, ...]:
        """Читает срез версии артефакта под скоупом (кумулятивная семантика).

        Версия N — накопительный срез: ВСЕ строки с ``_projection_version`` ≤ N
        (строки базовой версии + все дельты до N включительно, fix-раунд 1,
        Important-2) — счётчик строк среза сходится с кумулятивным
        ``artifact.row_count``. Чужой арендатор неотличим от «не существует»
        (RLS: пустой результат). Используется потребителем проекции и валидацией.

        Args:
            artifact: артефакт проекции, чей срез версии читаем (таблица —
                ``artifact.projection_id``).

        Returns:
            Строки среза версии как кортеж :class:`_SqlProjectionRow`.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        data_columns = [
            sql.Identifier(column.name) for column in artifact.schema_.columns
        ]
        query = sql.SQL(
            "SELECT {source_row_id}, {data} FROM {table}"
            " WHERE {version} <= %s ORDER BY {source_row_id}"
        ).format(
            source_row_id=sql.Identifier(_SOURCE_ROW_ID),
            data=sql.SQL(", ").join(data_columns),
            table=sql.Identifier(artifact.projection_id),
            version=sql.Identifier(_VERSION_COLUMN),
        )
        data_names = [column.name for column in artifact.schema_.columns]
        with self._scoped.connection(checked) as conn:
            rows = conn.execute(query, (artifact.version,)).fetchall()
        return tuple(
            _SqlProjectionRow(
                cast("str", row[0]),
                dict(zip(data_names, row[1:], strict=True)),
            )
            for row in rows
        )

    def validate(self, artifact: ProjectionArtifact) -> ValidationResult:
        """Сверяет проекцию с датасетом-источником по трём измерениям.

        Датасет-источник разрешается резолвером конструктора по
        ``artifact.dataset_id`` (по порту validate получает только артефакт).
        Проверяемые измерения (перечислены в результате):

        * ``row_count`` — число строк среза версии (кумулятивно, ≤ version)
          против ``artifact.row_count``; для версии 1 он равен
          ``manifest.row_count`` датасета по построению, для последующих —
          кумулятивен (манифест + принятые дельты), поэтому легитимная проекция
          после refresh сходится (fix-раунд 1, Important-2);
        * ``row_identity`` — выборочная идентичность: КАЖДЫЙ идентификатор
          исходной записи датасета (по ключам discovery) обязан присутствовать
          среди ``_source_row_id`` проекции; строки дельты сверх датасета
          легитимны;
        * ``schema`` — имена и порядок колонок проекции против схемы манифеста.

        Расхождение хотя бы по одному измерению → отрицательный
        :class:`ValidationResult` с перечнем измерений в ``mismatches``;
        совпадение всех — положительный. Невалидная проекция помечается явно (не
        используется молча, spec.md «Валидация проекции»).

        Args:
            artifact: артефакт проекции для проверки.

        Returns:
            :class:`ValidationResult` с вердиктом и перечнем измерений.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        dataset = self._dataset_for(artifact.dataset_id)
        manifest = dataset.manifest
        schema = manifest.schema_
        pk_columns = list(schema.primary_key)
        checked_dimensions = ("row_count", "row_identity", "schema")
        mismatches: list[str] = []

        projection_rows = self.read_rows(artifact)
        _, source_rows = self._read_dataset_rows(dataset)

        # Измерение 1: счётчик строк среза против кумулятивного счётчика артефакта
        # (для версии 1 равен манифесту датасета по построению build).
        if len(projection_rows) != artifact.row_count:
            mismatches.append(
                f"row_count: срез проекции {len(projection_rows)} против"
                f" артефакта {artifact.row_count}"
                f" (датасет {manifest.row_count})"
            )

        # Измерение 2: идентичность записей по ключам discovery — все исходные
        # записи датасета присутствуют в проекции (дельты сверх датасета легитимны).
        source_ids = {_source_row_id(pk_columns, row) for row in source_rows}
        projection_ids = {row.source_row_id for row in projection_rows}
        missing_ids = source_ids - projection_ids
        if missing_ids:
            sample = sorted(missing_ids)[:3]
            mismatches.append(
                f"row_identity: {len(missing_ids)} исходных записей нет в"
                f" проекции (например {sample!r})"
            )

        # Измерение 3: соответствие схеме спецификации (имена и порядок колонок).
        source_columns = tuple(column.name for column in schema.columns)
        projection_columns = tuple(column.name for column in artifact.schema_.columns)
        if source_columns != projection_columns:
            mismatches.append(
                f"schema: колонки проекции {projection_columns!r} не совпадают"
                f" со схемой датасета {source_columns!r}"
            )

        return ValidationResult(
            is_valid=not mismatches,
            checked_dimensions=checked_dimensions,
            mismatches=tuple(mismatches),
        )

    def refresh(
        self, artifact: ProjectionArtifact, delta: DataDelta
    ) -> ProjectionArtifact:
        """Применяет дельту (append-строки) и возвращает артефакт следующей версии.

        Инкрементально, без полного перестроения: в таблицу пишутся ТОЛЬКО строки
        дельты под номером ``artifact.version + 1`` — строки прежних версий не
        трогаются, поэтому срез прежней версии (≤ N) неизменен (иммутабельность
        прежней версии; страж — триггер на UPDATE/DELETE). Семантика версии
        кумулятивна (fix-раунд 1, Important-2): срез новой версии = строки
        прежнего среза + строки дельты, а ``row_count`` нового артефакта =
        прежний + число строк дельты — чтение среза сходится со счётчиком.
        Возвращается НОВЫЙ артефакт следующей версии со свежим провенансом на тот
        же ``dataset_id``. Пустая дельта — no-op refresh: новая версия с тем же
        счётчиком строк.

        Удаления стандартный порт НЕ обрабатывает (fix-раунд 1 CH-015, M3):
        непустой ``delta.deleted`` отвергается явным
        ``projection.deleted_unsupported`` — тихая потеря удалений запрещена;
        путь удалений — ``RevectorizationService`` CH-015.

        Args:
            artifact: артефакт прежней версии (иммутабелен).
            delta: append-набор строк-приращений (те же колонки схемы;
                ``deleted`` обязан быть пуст).

        Returns:
            НОВЫЙ :class:`ProjectionArtifact` версии ``version + 1``.

        Raises:
            FaultError: ``projection.deleted_unsupported`` — дельта несёт
                удалённые ключи (реализация их не обрабатывает);
                ``scope.missing_tenant`` — адаптер без скоупа.
        """
        ensure_no_unhandled_deletes(delta)
        checked = require_scope(self._scope)
        schema = artifact.schema_
        pk_columns = list(schema.primary_key)
        next_version = artifact.version + 1

        delta_rows = [
            _SqlProjectionRow(_source_row_id(pk_columns, dict(row)), dict(row))
            for row in delta.rows
        ]

        with self._scoped.connection(checked) as conn:
            self._write_rows(
                conn,
                artifact.projection_id,
                schema,
                checked.tenant_id,
                next_version,
                delta_rows,
            )

        return ProjectionArtifact(
            projection_id=artifact.projection_id,
            dataset_id=artifact.dataset_id,
            projection_type=artifact.projection_type,
            schema=schema,
            row_count=artifact.row_count + len(delta_rows),
            version=next_version,
            provenance=self._provenance(artifact.projection_id, artifact.dataset_id),
        )


def resolve_source_row(
    dataset: DatasetArtifact, source_row_id: str
) -> dict[str, object] | None:
    """Разрешает идентификатор записи проекции к исходной строке артефакта датасета.

    По ``_source_row_id`` записи проекции находит исходную строку в содержимом
    артефакта датасета (Parquet CH-010): доказывает, что идентичность исходной
    записи сохранена (spec.md «Идентичность исходной записи»). Идентификатор
    пересчитывается из каждой строки датасета по тем же ключам discovery —
    совпадение разрешает путь к исходной записи.

    Args:
        dataset: артефакт датасета-источника.
        source_row_id: идентификатор исходной записи из строки проекции.

    Returns:
        Исходная строка датасета (колонка → значение) либо ``None``, если по
        идентификатору строка не найдена (идентичность не разрешима).

    Raises:
        RuntimeError: extra ``datasets`` (pyarrow) не установлен.
    """
    parquet = _load_pyarrow_parquet()
    table = parquet.read_table(dataset.content_path)
    schema = dataset.manifest.schema_
    pk_columns = list(schema.primary_key)
    column_names = [column.name for column in schema.columns]
    pydata = table.to_pydict()
    row_count = len(pydata[column_names[0]]) if column_names else 0
    for index in range(row_count):
        row = {name: pydata[name][index] for name in column_names}
        if _source_row_id(pk_columns, row) == source_row_id:
            return row
    return None


__all__ = [
    "SqlProjection",
    "resolve_source_row",
]
