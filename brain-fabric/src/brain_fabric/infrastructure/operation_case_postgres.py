"""PostgreSQL OperationCaseStore: CAS, immutable receipts и atomic audit/outbox."""

from contextlib import contextmanager
from typing import TYPE_CHECKING

from pydantic import ValidationError

from brain_fabric.application.operation_case_ports import CaseCommand, CaseCommit
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import FaultError, new_fault, raise_fault
from brain_fabric.domain.operation_case import (
    CaseCursor,
    CaseEntry,
    CaseHistoryEntry,
    CaseHistoryPage,
    CasePage,
    OperationCase,
)
from brain_fabric.infrastructure.operation_case_schema import checked_case_schema
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from collections.abc import Iterator

    import psycopg

    from brain_fabric.domain.operation_case import CaseSection
    from brain_fabric.domain.scope import TenantScope


class PostgresOperationCaseStore:
    """Изолированная схема; никакого скрытого DDL при старте runtime."""

    def __init__(self, dsn: str, *, schema: str = "brain_cases") -> None:
        """Проверяет bounded настройки и непривилегированную runtime роль."""
        try:
            import psycopg
        except ImportError as exc:
            raise FaultError(
                new_fault("operation_case.extra_missing", "нужен psycopg")
            ) from exc
        self._pg = psycopg
        self._dsn = dsn
        self._schema = checked_case_schema(schema)
        with self._errors(), psycopg.connect(dsn, connect_timeout=5) as conn:
            row = conn.execute(
                "SELECT rolsuper OR rolbypassrls FROM pg_roles "
                "WHERE rolname=current_user"
            ).fetchone()
            owner = conn.execute(
                "SELECT 1 FROM pg_namespace n LEFT JOIN pg_class c "
                "ON c.relnamespace=n.oid WHERE n.nspname=%s AND "
                "(pg_has_role(current_user,n.nspowner,'MEMBER') OR "
                "pg_has_role(current_user,c.relowner,'MEMBER')) LIMIT 1",
                (schema,),
            ).fetchone()
            if row is None or row[0] or owner is not None:
                raise_fault("scope.escalation_denied", "роль может обходить RLS")

    @property
    def lock_namespace(self) -> str:
        """Изолирует advisory locks разных store schemas в одной PG-базе."""
        return self._schema

    @contextmanager
    def _errors(self) -> Iterator[None]:
        """Переводит ошибки PG и повреждённого persisted payload без DSN."""
        try:
            yield
        except self._pg.errors.UniqueViolation as exc:
            raise FaultError(
                new_fault("operation_case.conflict", "идентификатор уже существует")
            ) from exc
        except (self._pg.Error, ValidationError) as exc:
            raise FaultError(
                new_fault("operation_case.unavailable", "хранилище кейсов недоступно")
            ) from exc

    @contextmanager
    def connection(self, scope: TenantScope | None) -> Iterator[psycopg.Connection]:
        """Даёт короткую scoped транзакцию; служит также seam durable relay."""
        scope = require_scope(scope)
        with self._errors(), self._pg.connect(self._dsn, connect_timeout=5) as conn:
            conn.execute(
                "SELECT set_config('app.tenant_id',%s,true)", (scope.tenant_id,)
            )
            conn.execute(
                self._pg.sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                    self._pg.sql.Identifier(self._schema)
                )
            )
            conn.execute("SET LOCAL statement_timeout = '5s'")
            conn.execute("SET LOCAL lock_timeout = '2s'")
            yield conn

    @contextmanager
    def relay_session(self, scope: TenantScope | None) -> Iterator[psycopg.Connection]:
        """Autocommit сессия: relay не держит SQL-транзакцию через publish.

        Session advisory lock защищает одного case publisher и освобождается
        при закрытии соединения/SIGKILL. Приложение не получает pooled сессию.
        """
        scope = require_scope(scope)
        with (
            self._errors(),
            self._pg.connect(self._dsn, connect_timeout=5, autocommit=True) as conn,
        ):
            conn.execute(
                "SELECT set_config('app.tenant_id',%s,false)", (scope.tenant_id,)
            )
            conn.execute(
                self._pg.sql.SQL("SET search_path TO {}, pg_catalog").format(
                    self._pg.sql.Identifier(self._schema)
                )
            )
            conn.execute("SET statement_timeout = '5s'")
            conn.execute("SET lock_timeout = '2s'")
            yield conn

    def get(self, scope: TenantScope | None, case_id: str) -> OperationCase | None:
        """Возвращает только строку своего tenant, без scope — отказ."""
        with self.connection(scope) as conn:
            row = conn.execute(
                "SELECT body::text FROM cases WHERE id=%s", (case_id,)
            ).fetchone()
            return None if row is None else OperationCase.model_validate_json(row[0])

    def receipt(
        self, scope: TenantScope | None, actor: str, command: CaseCommand
    ) -> OperationCase | None:
        """Идентичный повтор возвращает исторический результат без новой записи."""
        with self.connection(scope) as conn:
            return self._receipt(conn, actor, command)

    def _receipt(
        self, conn: psycopg.Connection, actor: str, command: CaseCommand
    ) -> OperationCase | None:
        """Читает receipt на существующей транзакции."""
        row = conn.execute(
            "SELECT fingerprint,result::text FROM receipts "
            "WHERE actor=%s AND command_id=%s",
            (actor, command.id),
        ).fetchone()
        if row is None:
            return None
        if row[0] != command.fingerprint():
            raise_fault("operation_case.conflict", "command id имеет другой payload")
        return OperationCase.model_validate_json(row[1])

    def commit(self, scope: TenantScope | None, change: CaseCommit) -> OperationCase:
        """Атомарно записывает CAS состояние, entry, audit, outbox и receipt."""
        checked = require_scope(scope)
        change = CaseCommit.model_validate_json(change.model_dump_json())
        case = change.case
        if case.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied", "write set принадлежит другому tenant"
            )
        with self.connection(checked) as conn:
            # Сериализация только повторов команды, hash collision безопасно замедляет.
            key = (
                f"{self._schema}\x1f{checked.tenant_id}\x1f"
                f"{case.context.actor}\x1f{change.command.id}"
            )
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,))
            result = self._receipt(conn, case.context.actor, change.command)
            if result is not None:
                return result
            self._write_case(conn, case, change.command.expected_version)
            if change.command.entry is not None:
                entry = change.command.entry
                conn.execute(
                    "INSERT INTO entries (tenant_id,case_id,version,id,section,body) "
                    "VALUES (%s,%s,%s,%s,%s,%s::jsonb)",
                    (
                        case.tenant_id,
                        case.id,
                        case.version,
                        entry.id,
                        entry.section,
                        entry.model_dump_json(),
                    ),
                )
            self._write_audit(conn, checked.tenant_id, change.audit)
            conn.execute(
                "INSERT INTO outbox (tenant_id,case_id,version,event,created_at) "
                "VALUES (%s,%s,%s,%s::jsonb,%s)",
                (
                    case.tenant_id,
                    case.id,
                    case.version,
                    change.event.model_dump_json(),
                    case.updated_at,
                ),
            )
            conn.execute(
                "INSERT INTO receipts (tenant_id,actor,command_id,fingerprint,result) "
                "VALUES (%s,%s,%s,%s,%s::jsonb)",
                (
                    case.tenant_id,
                    case.context.actor,
                    change.command.id,
                    change.command.fingerprint(),
                    case.model_dump_json(),
                ),
            )
        return case

    @staticmethod
    def _write_case(
        conn: psycopg.Connection, case: OperationCase, expected_version: int
    ) -> None:
        """CAS предотвращает потерянную revision между read и commit."""
        if expected_version == 0:
            row = conn.execute(
                "INSERT INTO cases (tenant_id,id,version,created_at,body) "
                "VALUES (%s,%s,%s,%s,%s::jsonb) ON CONFLICT DO NOTHING RETURNING id",
                (
                    case.tenant_id,
                    case.id,
                    case.version,
                    case.created_at,
                    case.model_dump_json(),
                ),
            ).fetchone()
        else:
            row = conn.execute(
                "UPDATE cases SET version=%s,body=%s::jsonb "
                "WHERE id=%s AND version=%s RETURNING id",
                (case.version, case.model_dump_json(), case.id, expected_version),
            ).fetchone()
        if row is None:
            raise_fault("operation_case.conflict", "revision уже изменена")

    @staticmethod
    def _write_audit(
        conn: psycopg.Connection, tenant: str, record: AuditRecord
    ) -> None:
        """Append-only AuditRecord в той же транзакции."""
        conn.execute(
            "INSERT INTO audit (tenant_id,id,case_id,body) VALUES (%s,%s,%s,%s::jsonb)",
            (tenant, record.id, record.object_id, record.model_dump_json()),
        )

    def denied(self, scope: TenantScope | None, record: AuditRecord) -> None:
        """Фиксирует только safe denied; состояния и outbox не меняет."""
        checked = require_scope(scope)
        if record.context.tenant_id != checked.tenant_id or record.result != "denied":
            raise_fault("scope.escalation_denied", "неверный scope/result denied audit")
        with self.connection(checked) as conn:
            self._write_audit(conn, checked.tenant_id, record)

    def list_cases(
        self, scope: TenantScope | None, cursor: CaseCursor | None, limit: int
    ) -> CasePage:
        """Читает до 100 кейсов; cursor упорядочен по created_at/id."""
        self._limit(limit)
        with self.connection(scope) as conn:
            if cursor is None:
                rows = conn.execute(
                    "SELECT body::text FROM cases ORDER BY created_at,id LIMIT %s",
                    (limit + 1,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT body::text FROM cases WHERE (created_at,id) > (%s,%s) "
                    "ORDER BY created_at,id LIMIT %s",
                    (cursor.created_at, cursor.id, limit + 1),
                ).fetchall()
            items = tuple(
                OperationCase.model_validate_json(row[0]) for row in rows[:limit]
            )
            after = None
            if len(rows) > limit:
                after = CaseCursor(created_at=items[-1].created_at, id=items[-1].id)
            return CasePage(items=items, next_cursor=after)

    def history(
        self,
        scope: TenantScope | None,
        case_id: str,
        section: CaseSection,
        after_version: int,
        limit: int,
    ) -> CaseHistoryPage:
        """Читает одну страницу раздела по revision без OFFSET."""
        self._limit(limit)
        if after_version < 0:
            raise_fault("operation_case.invalid", "отрицательный cursor")
        with self.connection(scope) as conn:
            rows = conn.execute(
                "SELECT version,body::text FROM entries WHERE case_id=%s "
                "AND section=%s AND version>%s ORDER BY version LIMIT %s",
                (case_id, section, after_version, limit + 1),
            ).fetchall()
            items = tuple(
                CaseHistoryEntry(
                    version=row[0], entry=CaseEntry.model_validate_json(row[1])
                )
                for row in rows[:limit]
            )
            return CaseHistoryPage(
                items=items,
                next_version=items[-1].version if len(rows) > limit else None,
            )

    def audit(
        self, scope: TenantScope | None, case_id: str, after_id: str, limit: int
    ) -> tuple[AuditRecord, ...]:
        """Читает safe audit/Workflow своего tenant; чужой кейс даёт пустую страницу."""
        self._limit(limit)
        with self.connection(scope) as conn:
            rows = conn.execute(
                "SELECT body::text FROM audit WHERE case_id=%s AND id>%s "
                "ORDER BY id LIMIT %s",
                (case_id, after_id, limit),
            ).fetchall()
            return tuple(AuditRecord.model_validate_json(row[0]) for row in rows)

    @staticmethod
    def _limit(limit: int) -> None:
        """Проверяет bound на публичном инфраструктурном порту."""
        if isinstance(limit, bool) or not 1 <= limit <= 100:
            raise_fault("operation_case.invalid", "размер страницы вне 1..100")
