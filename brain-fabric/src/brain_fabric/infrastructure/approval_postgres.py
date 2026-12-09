"""PostgreSQL ApprovalStore: actual-before CAS, audit/outbox и финальный Clock guard."""

import json
from contextlib import contextmanager
from typing import TYPE_CHECKING

from pydantic import ValidationError

from brain_fabric.application.approval_ports import ApprovalCommit
from brain_fabric.application.operation_case import utc_now
from brain_fabric.domain.approval import ApprovalCursor, ApprovalPage, ApprovalRequest
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import FaultError, new_fault, raise_fault
from brain_fabric.infrastructure.approval_schema import checked_approval_schema
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from datetime import datetime

    import psycopg

    from brain_fabric.domain.scope import TenantScope


class PostgresApprovalStore:
    """Изолированная схема; никакого скрытого DDL при старте runtime."""

    def __init__(
        self,
        dsn: str,
        *,
        schema: str = "brain_approvals",
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        """Проверяет bounded настройки и непривилегированную runtime роль."""
        try:
            import psycopg
        except ImportError as exc:
            raise FaultError(
                new_fault("approval.extra_missing", "нужен psycopg")
            ) from exc
        self._pg = psycopg
        self._dsn = dsn
        self._clock = clock
        self._schema = checked_approval_schema(schema)
        with self._errors(), psycopg.connect(dsn, connect_timeout=5) as conn:
            conn.execute("SET LOCAL statement_timeout = '5s'")
            conn.execute("SET LOCAL lock_timeout = '2s'")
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
                new_fault("approval.conflict", "идентификатор уже существует")
            ) from exc
        except (self._pg.Error, ValidationError) as exc:
            raise FaultError(
                new_fault("approval.unavailable", "хранилище согласований недоступно")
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

        Session advisory lock защищает одного approval publisher и освобождается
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

    def get(self, scope: TenantScope | None, request_id: str) -> ApprovalRequest | None:
        """Чужой запрос невидим; без scope соединение не выдаётся."""
        with self.connection(scope) as conn:
            row = conn.execute(
                "SELECT body::text FROM requests WHERE id=%s", (request_id,)
            ).fetchone()
            return None if row is None else ApprovalRequest.model_validate_json(row[0])

    def receipt(
        self, scope: TenantScope | None, actor: str, command_id: str, fingerprint: str
    ) -> ApprovalRequest | None:
        """Возвращает исторический результат или conflict другого payload."""
        with self.connection(scope) as conn:
            return self._receipt(conn, actor, command_id, fingerprint)

    @staticmethod
    def _receipt(
        conn: psycopg.Connection, actor: str, command_id: str, fingerprint: str
    ) -> ApprovalRequest | None:
        """Находит receipt на уже открытой транзакции своего tenant."""
        row = conn.execute(
            "SELECT fingerprint,result::text FROM receipts WHERE actor=%s AND "
            "command_id=%s",
            (actor, command_id),
        ).fetchone()
        if row is None:
            return None
        if row[0] != fingerprint:
            raise_fault("approval.conflict", "command id связан с другим payload")
        return ApprovalRequest.model_validate_json(row[1])

    def commit(
        self, scope: TenantScope | None, change: ApprovalCommit
    ) -> ApprovalRequest:
        """Сверяет actual PG before под lock и атомарно сохраняет весь write set.

        Clock должен совпадать с Clock ApprovalQueue; он проверяется после
        row lock и чтения before. Проверка не является разрешением на будущий
        внешний эффект: CH-043P проверяет expiry непосредственно перед ним.
        """
        checked = require_scope(scope)
        change = ApprovalCommit.model_validate(change)
        # Собственный сериализованный снимок не удерживает mutable caller JSON.
        change = ApprovalCommit.model_validate_json(change.model_dump_json())
        request = change.request
        if request.tenant_id != checked.tenant_id:
            raise_fault("scope.escalation_denied", "tenant write set не совпадает")
        with self.connection(checked) as conn:
            key = json.dumps(
                [
                    self._schema,
                    checked.tenant_id,
                    request.context.actor,
                    change.command_id,
                ]
            )
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,))
            previous_result = self._receipt(
                conn, request.context.actor, change.command_id, change.fingerprint
            )
            if previous_result is not None:
                return previous_result
            self._actual_before(conn, change)
            self._time_guard(change)
            self._write_request(conn, change)
            offset = len(change.before.decisions) if change.before else 0
            for decision in request.decisions[offset:]:
                conn.execute(
                    "INSERT INTO decisions (tenant_id,request_id,step,body) VALUES "
                    "(%s,%s,%s,%s::jsonb)",
                    (
                        checked.tenant_id,
                        request.id,
                        decision.step,
                        decision.model_dump_json(),
                    ),
                )
            self._write_audit(conn, checked.tenant_id, change.audit)
            conn.execute(
                "INSERT INTO outbox "
                "(tenant_id,request_id,revision,event,created_at) VALUES "
                "(%s,%s,%s,%s::jsonb,%s)",
                (
                    checked.tenant_id,
                    request.id,
                    request.revision,
                    change.event.model_dump_json(),
                    request.updated_at,
                ),
            )
            conn.execute(
                "INSERT INTO receipts "
                "(tenant_id,actor,command_id,fingerprint,result) VALUES "
                "(%s,%s,%s,%s,%s::jsonb)",
                (
                    checked.tenant_id,
                    request.context.actor,
                    change.command_id,
                    change.fingerprint,
                    request.model_dump_json(),
                ),
            )
        return request

    @staticmethod
    def _actual_before(conn: psycopg.Connection, change: ApprovalCommit) -> None:
        """Не доверяет submitted before: сравнивает полный фактический PG снимок."""
        row = conn.execute(
            "SELECT body::text FROM requests WHERE id=%s FOR UPDATE",
            (change.request.id,),
        ).fetchone()
        if row is None:
            if change.before is not None:
                raise_fault("approval.conflict", "request уже изменён или отсутствует")
            return
        actual = ApprovalRequest.model_validate_json(row[0])
        if change.before is None:
            raise_fault("approval.conflict", "request id уже существует")
        actual_json = json.dumps(actual.model_dump(mode="json"), sort_keys=True)
        expected_json = json.dumps(
            change.before.model_dump(mode="json"), sort_keys=True
        )
        if actual_json != expected_json or actual.revision != change.expected_revision:
            raise_fault("approval.conflict", "actual before/revision не совпадает")

    def _time_guard(self, change: ApprovalCommit) -> None:
        """Перепроверяет trusted Clock после ожидания блокировки, до SQL мутации."""
        now = self._clock()
        if change.event.type == "approval.expired":
            if now < change.request.expires_at:
                raise_fault("approval.conflict", "срок ещё не истёк")
        elif now >= change.request.expires_at:
            raise_fault("approval.expired", "срок истёк до commit write set")

    @staticmethod
    def _write_request(conn: psycopg.Connection, change: ApprovalCommit) -> None:
        """Вставляет либо обновляет revision под ранее взятой блокировкой."""
        request = change.request
        if change.before is None:
            row = conn.execute(
                "INSERT INTO requests (tenant_id,id,revision,created_at,body) "
                "VALUES (%s,%s,%s,%s,%s::jsonb) ON CONFLICT DO NOTHING RETURNING id",
                (
                    request.tenant_id,
                    request.id,
                    request.revision,
                    request.created_at,
                    request.model_dump_json(),
                ),
            ).fetchone()
        else:
            row = conn.execute(
                "UPDATE requests SET revision=%s,body=%s::jsonb WHERE id=%s AND "
                "revision=%s RETURNING id",
                (
                    request.revision,
                    request.model_dump_json(),
                    request.id,
                    change.expected_revision,
                ),
            ).fetchone()
        if row is None:
            raise_fault("approval.conflict", "CAS revision не совпадает")

    @staticmethod
    def _write_audit(conn: psycopg.Connection, tenant: str, audit: AuditRecord) -> None:
        """Записывает append-only canonical audit в той же транзакции."""
        conn.execute(
            "INSERT INTO audit (tenant_id,id,request_id,body) VALUES "
            "(%s,%s,%s,%s::jsonb)",
            (tenant, audit.id, audit.object_id, audit.model_dump_json()),
        )

    def denied(self, scope: TenantScope | None, audit: AuditRecord) -> None:
        """Сохраняет только безопасный denied в scope собственного tenant."""
        scope = require_scope(scope)
        if audit.context.tenant_id != scope.tenant_id or audit.result != "denied":
            raise_fault(
                "scope.escalation_denied", "denied audit не соответствует scope"
            )
        with self.connection(scope) as conn:
            self._write_audit(conn, scope.tenant_id, audit)

    def list_requests(
        self, scope: TenantScope | None, cursor: ApprovalCursor | None, limit: int
    ) -> ApprovalPage:
        """Читает bounded страницу по immutable created_at/id, без OFFSET."""
        self._limit(limit)
        with self.connection(scope) as conn:
            if cursor is None:
                rows = conn.execute(
                    "SELECT body::text FROM requests ORDER BY created_at,id LIMIT %s",
                    (limit + 1,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT body::text FROM requests WHERE (created_at,id) > "
                    "(%s,%s) ORDER BY created_at,id LIMIT %s",
                    (cursor.created_at, cursor.id, limit + 1),
                ).fetchall()
            items = tuple(
                ApprovalRequest.model_validate_json(row[0]) for row in rows[:limit]
            )
            after = (
                ApprovalCursor(created_at=items[-1].created_at, id=items[-1].id)
                if len(rows) > limit
                else None
            )
            return ApprovalPage(items=items, next_cursor=after)

    def audit(
        self, scope: TenantScope | None, request_id: str, after_id: str, limit: int
    ) -> tuple[AuditRecord, ...]:
        """Читает append-only историю только собственного tenant."""
        self._limit(limit)
        with self.connection(scope) as conn:
            rows = conn.execute(
                "SELECT body::text FROM audit WHERE request_id=%s AND id>%s ORDER "
                "BY id LIMIT %s",
                (request_id, after_id, limit),
            ).fetchall()
            return tuple(AuditRecord.model_validate_json(row[0]) for row in rows)

    @staticmethod
    def _limit(limit: int) -> None:
        """Ограничивает размер чтения в инфраструктурном порту."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise_fault("approval.invalid", "limit вне 1..100")
