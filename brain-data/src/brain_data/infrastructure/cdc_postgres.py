"""PostgreSQL snapshot CDC: роли/RLS, bounded read и checkpoint UoW."""

import json
from contextlib import contextmanager
from typing import TYPE_CHECKING

from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import FaultError, new_fault, raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

from brain_data.domain.cdc import CdcBatch, CdcSnapshot, CdcTable

if TYPE_CHECKING:
    from collections.abc import Iterator

    import psycopg
    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.cdc import CdcSession
    from brain_data.application.registry import Clock
    from brain_data.application.secrets import SecretStore
    from brain_data.domain.source import SourceManifest


def _role(conn: psycopg.Connection, schema: str | None = None) -> None:
    """Отвергает обход RLS и владение schema для runtime роли."""
    row = conn.execute(
        "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname=current_user"
    ).fetchone()
    if row is None or row[0]:
        raise_fault("scope.escalation_denied", "CDC роль обходит RLS")
    if schema is not None:
        owner = conn.execute(
            "SELECT 1 FROM pg_namespace WHERE nspname=%s AND "
            "pg_has_role(current_user,nspowner,'MEMBER')",
            (schema,),
        ).fetchone()
        if owner is not None:
            raise_fault("scope.escalation_denied", "CDC runtime владеет control schema")


def _schema_name(schema: str) -> None:
    """Не допускает системную schema, NUL или усечение имени PostgreSQL."""
    if (
        not schema
        or schema in {"public", "information_schema"}
        or schema.startswith("pg_")
        or "\x00" in schema
        or len(schema.encode()) > 63
    ):
        raise_fault("cdc.schema_changed", "нужна отдельная корректная control schema")


class PostgresSnapshotReader:
    """Снимок одной FORCE RLS таблицы в REPEATABLE READ READ ONLY."""

    def __init__(
        self, clock: Clock, *, max_rows: int = 10000, max_bytes: int = 10000000
    ) -> None:
        """Задаёт явные часы и конечные пределы snapshot, без усечения."""
        if not 1 <= max_rows <= 1000000 or not 1 <= max_bytes <= 100000000:
            raise_fault("cdc.snapshot_limit", "некорректные пределы snapshot")
        self._clock = clock
        self._max_rows = max_rows
        self._max_bytes = max_bytes

    def capture(
        self, manifest: SourceManifest, table: CdcTable, secret: str
    ) -> CdcSnapshot:
        """Сверяет PK/RLS и читает JSON rows; DSN не сохраняется.

        Raises:
            FaultError: cdc.unavailable/schema_changed/snapshot_limit либо
                scope.escalation_denied; driver cause сохраняется для оператора.
        """
        try:
            import psycopg
        except ImportError as exc:
            raise FaultError(new_fault("cdc.unavailable", "нужен psycopg")) from exc
        start = self._clock.now()
        try:
            with psycopg.connect(secret, connect_timeout=5) as conn:
                conn.execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
                )
                conn.execute("SET LOCAL statement_timeout='10s'")
                conn.execute("SET LOCAL lock_timeout='5s'")
                conn.execute(
                    "SELECT set_config('app.tenant_id',%s,true)", (manifest.tenant_id,)
                )
                _role(conn)
                self._table(conn, table)
                position = conn.execute(
                    "SELECT pg_current_wal_flush_lsn()::text"
                ).fetchone()
                query = psycopg.sql.SQL(
                    "SELECT to_jsonb(t) FROM {} AS t ORDER BY {} LIMIT %s"
                ).format(
                    psycopg.sql.Identifier(table.namespace, table.name),
                    psycopg.sql.SQL(",").join(
                        psycopg.sql.Identifier(k) for k in table.primary_key
                    ),
                )
                rows: list[dict[str, object]] = []
                size = 0
                # Server cursor ограничивает число одновременно декодированных строк.
                with conn.cursor(name="cdc_snapshot") as cursor:
                    cursor.execute(query, (self._max_rows + 1,))
                    for row in cursor:
                        value = row[0]
                        size += len(
                            json.dumps(
                                value, ensure_ascii=False, allow_nan=False
                            ).encode()
                        )
                        if len(rows) == self._max_rows or size > self._max_bytes:
                            raise_fault(
                                "cdc.snapshot_limit",
                                "snapshot превышает заданный предел",
                            )
                        rows.append(dict(value))
        except psycopg.Error as exc:
            raise FaultError(
                new_fault("cdc.unavailable", "сбой чтения PostgreSQL snapshot")
            ) from exc
        if position is None:
            raise_fault("cdc.unavailable", "LSN источника недоступен")
        return CdcSnapshot(
            rows=tuple(rows),
            lsn=str(position[0]),
            window_start=start,
            window_end=self._clock.now(),
        )

    def _table(self, conn: psycopg.Connection, table: CdcTable) -> None:
        """Требует настоящий PK, FORCE RLS и таблицу обычного/partitioned вида."""
        from psycopg import sql

        name = sql.Identifier(table.namespace, table.name).as_string(conn)
        row = conn.execute(
            "SELECT relrowsecurity, relforcerowsecurity, relkind FROM "
            "pg_class WHERE oid=to_regclass(%s)",
            (name,),
        ).fetchone()
        if row is None or not row[0] or not row[1] or row[2] not in ("r", "p"):
            raise_fault(
                "cdc.schema_changed", "источник должен быть таблицей под FORCE RLS"
            )
        keys = conn.execute(
            "SELECT a.attname FROM pg_index i CROSS JOIN LATERAL "
            "unnest(i.indkey) WITH ORDINALITY AS k(attnum,ord) JOIN "
            "pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum "
            "WHERE i.indrelid=to_regclass(%s) AND i.indisprimary ORDER BY "
            "k.ord",
            (name,),
        ).fetchall()
        if tuple(row[0] for row in keys) != table.primary_key:
            raise_fault(
                "cdc.schema_changed", "PK источника не совпадает с конфигурацией"
            )


class PostgresCdcCheckpointStore:
    """Control-store: один writer tenant/source, epochs/events удерживаются."""

    def __init__(
        self, secrets: SecretStore, credential_ref: str, *, schema: str = "brain_cdc"
    ) -> None:
        """Сохраняет ссылку на секрет; DSN разрешается при каждом обращении."""
        try:
            import psycopg
        except ImportError as exc:
            raise FaultError(new_fault("cdc.unavailable", "нужен psycopg")) from exc
        _schema_name(schema)
        self._pg = psycopg
        self._secrets = secrets
        self._credential_ref = credential_ref
        self._schema = schema

    @contextmanager
    def _connection(self, scope: TenantScope) -> Iterator[psycopg.Connection]:
        """Открывает ограниченную транзакцию control-store с tenant GUC."""
        checked = require_scope(scope)
        try:
            with self._pg.connect(
                self._secrets.get(self._credential_ref), connect_timeout=5
            ) as conn:
                _role(conn, self._schema)
                conn.execute(
                    "SELECT set_config('app.tenant_id',%s,true)", (checked.tenant_id,)
                )
                conn.execute(
                    self._pg.sql.SQL("SET LOCAL search_path TO {},pg_catalog").format(
                        self._pg.sql.Identifier(self._schema)
                    )
                )
                conn.execute("SET LOCAL statement_timeout='10s'")
                conn.execute("SET LOCAL lock_timeout='5s'")
                yield conn
        except self._pg.Error as exc:
            raise FaultError(
                new_fault("cdc.unavailable", "сбой PostgreSQL checkpoint")
            ) from exc

    @contextmanager
    def begin(
        self, scope: TenantScope, source_id: str, table: CdcTable
    ) -> Iterator[CdcSession]:
        """Блокирует поток и проверяет пиннинг таблицы до выдачи session."""
        with self._connection(scope) as conn:
            conn.execute(
                "INSERT INTO streams (tenant_id,source_id,table_spec) VALUES "
                "(%s,%s,%s::jsonb) ON CONFLICT DO NOTHING",
                (scope.tenant_id, source_id, table.model_dump_json()),
            )
            row = conn.execute(
                "SELECT generation,snapshot,table_spec FROM streams WHERE "
                "tenant_id=%s AND source_id=%s FOR UPDATE",
                (scope.tenant_id, source_id),
            ).fetchone()
            if row is None:
                raise_fault("cdc.unavailable", "checkpoint потока отсутствует")
            if CdcTable.model_validate(row[2]) != table:
                raise_fault("cdc.schema_changed", "таблица/PK потока уже закреплены")
            snapshot = (
                CdcSnapshot.model_validate(row[1]) if row[1] is not None else None
            )
            yield _Session(conn, scope, source_id, int(row[0]), snapshot)

    def events(self, scope: TenantScope, source_id: str) -> tuple[BrainEvent, ...]:
        """Читает удерживаемую историю с RLS в capture-порядке."""
        with self._connection(scope) as conn:
            rows = conn.execute(
                "SELECT envelope FROM batches WHERE tenant_id=%s AND "
                "source_id=%s ORDER BY generation",
                (scope.tenant_id, source_id),
            ).fetchall()
        return tuple(BrainEvent.model_validate(row[0]) for row in rows)


class _Session:
    """UoW потока; экземпляр валиден только внутри context manager store.begin."""

    def __init__(
        self,
        connection: psycopg.Connection,
        scope: TenantScope,
        source_id: str,
        generation: int,
        snapshot: CdcSnapshot | None,
    ) -> None:
        """Принимает уже заблокированную строку потока."""
        self._conn = connection
        self._key = (scope.tenant_id, source_id)
        self._generation = generation
        self._snapshot = snapshot

    @property
    def generation(self) -> int:
        """Последний committed capture generation."""
        return self._generation

    def latest(self) -> CdcSnapshot | None:
        """Возвращает текущий baseline."""
        return self._snapshot

    def save(self, snapshot: CdcSnapshot, batch: CdcBatch, event: BrainEvent) -> None:
        """Записывает baseline и immutable envelope в одной транзакции."""
        generation = self._generation + 1
        if (
            batch.source_version != f"{generation:020d}"
            or (batch.epoch.tenant_id, batch.source_id) != self._key
            or event.payload != batch.model_dump(mode="json")
            or event.context.tenant_id != self._key[0]
        ):
            raise_fault(
                "cdc.invalid_event", "batch не соответствует захватываемому потоку"
            )
        self._conn.execute(
            "INSERT INTO batches "
            "(tenant_id,source_id,generation,event_id,envelope) VALUES "
            "(%s,%s,%s,%s,%s::jsonb)",
            (*self._key, generation, event.id, event.model_dump_json()),
        )
        self._conn.execute(
            "UPDATE streams SET generation=%s,snapshot=%s::jsonb WHERE "
            "tenant_id=%s AND source_id=%s",
            (generation, snapshot.model_dump_json(), *self._key),
        )
        self._generation = generation
        self._snapshot = snapshot

    def pending(self) -> BrainEvent | None:
        """Читает ранний pending под удерживаемым source lock."""
        row = self._conn.execute(
            "SELECT envelope FROM batches WHERE tenant_id=%s AND "
            "source_id=%s AND NOT published ORDER BY generation LIMIT 1",
            self._key,
        ).fetchone()
        return BrainEvent.model_validate(row[0]) if row is not None else None

    def mark_published(self, event_id: str) -> None:
        """Отмечает только самую раннюю неопубликованную запись."""
        head = self.pending()
        if head is None or head.id != event_id:
            raise_fault(
                "cdc.invalid_event", "подтверждение не соответствует голове CDC"
            )
        self._conn.execute(
            "UPDATE batches SET published=true WHERE tenant_id=%s AND "
            "source_id=%s AND event_id=%s",
            (*self._key, event_id),
        )
