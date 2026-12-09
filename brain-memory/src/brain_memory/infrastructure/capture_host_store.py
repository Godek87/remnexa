"""Scoped reference host: session, бизнес-транзакция и persistent outbox."""

from __future__ import annotations

import hashlib
import json
import secrets
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.domain.fault import raise_fault
from psycopg import sql

from brain_memory.domain.activity import ActivityData, ActivityInput, ObjectRef
from brain_memory.domain.capture_host import HostMutation, HostSession, HostTask

if TYPE_CHECKING:
    from collections.abc import Iterator

    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.capture_host import TaskChange
    from brain_memory.domain.models import MemoryNamespace

_TABLES = {
    "remnexa_host_sessions_v1": (
        "token_hash text NOT NULL, epoch text NOT NULL, expires_at "
        "timestamptz NOT NULL, body jsonb NOT NULL, PRIMARY "
        "KEY(tenant_id,namespace_key,token_hash)"
    ),
    "remnexa_host_tasks_v1": (
        "identifier text NOT NULL, body jsonb NOT NULL, PRIMARY "
        "KEY(tenant_id,namespace_key,identifier)"
    ),
    "remnexa_host_outbox_v1": (
        "operation_id text NOT NULL, fingerprint text NOT NULL, sequence "
        "bigint NOT NULL, delivered boolean NOT NULL DEFAULT false, body "
        "jsonb NOT NULL, PRIMARY KEY(tenant_id,namespace_key,operation_id)"
    ),
    "remnexa_host_clock_v1": (
        "sequence bigint NOT NULL DEFAULT 0, PRIMARY KEY(tenant_id,namespace_key)"
    ),
}


class PostgresCaptureHost:
    """Хранит host-данные отдельно от Memory; оба используют canonical scope."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Получает доверенную область из конфигурации host."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def initialize(self, tasks: tuple[HostTask, ...]) -> None:
        """Явно создаёт additive reference-host schema; повтор не сбрасывает задачи."""
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute("SELECT pg_advisory_xact_lock(75681394023)")
            for name, fields in _TABLES.items():
                table = sql.Identifier(name)
                conn.execute(
                    sql.SQL(
                        "CREATE TABLE IF NOT EXISTS {} (tenant_id text NOT NULL, "
                        "namespace_key text NOT NULL, {})"
                    ).format(table, sql.SQL(fields))
                )
                conn.execute(
                    sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(table)
                )
                conn.execute(
                    sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(table)
                )
                policy = conn.execute(
                    "SELECT 1 FROM pg_policies WHERE schemaname=current_schema() "
                    "AND tablename=%s AND policyname='host_tenant'",
                    (name,),
                ).fetchone()
                if policy is None:
                    conn.execute(
                        sql.SQL(
                            "CREATE POLICY host_tenant ON {} "
                            "USING(tenant_id=current_setting('app.tenant_id',true"
                            ")) WITH "
                            "CHECK(tenant_id=current_setting('app.tenant_id',true))"
                        ).format(table)
                    )
            conn.execute(
                "INSERT INTO remnexa_host_clock_v1 VALUES(%s,%s,0) ON CONFLICT "
                "DO NOTHING",
                self.scope,
            )
            for task in tasks:
                conn.execute(
                    "INSERT INTO remnexa_host_tasks_v1 "
                    "VALUES(%s,%s,%s,%s::jsonb) ON CONFLICT DO NOTHING",
                    (*self.scope, task.identifier, task.model_dump_json()),
                )

    def open_session(self, member: str) -> tuple[str, HostSession]:
        """Не принимает произвольный member на HTTP: его проверяет host service."""
        token = secrets.token_urlsafe(32)
        session = HostSession(
            epoch=uuid4().hex,
            member=member,
            csrf=secrets.token_hex(32),
            expires_at=datetime.now(UTC) + timedelta(minutes=30),
        )
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "INSERT INTO remnexa_host_sessions_v1 VALUES(%s,%s,%s,%s,%s,%s::jsonb)",
                (
                    *self.scope,
                    hashlib.sha256(token.encode()).hexdigest(),
                    session.epoch,
                    session.expires_at,
                    session.model_dump_json(),
                ),
            )
            conn.execute(
                "DELETE FROM remnexa_host_sessions_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND expires_at<%s",
                (*self.scope, datetime.now(UTC)),
            )
        return token, session

    def session(self, token: str) -> HostSession | None:
        """Клиент не может продлить срок или переименовать серверный member."""
        if not 40 <= len(token) <= 128:
            return None
        with self.scoped.connection(self.ns.scope) as conn:
            row = conn.execute(
                "SELECT body FROM remnexa_host_sessions_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND token_hash=%s AND expires_at>%s",
                (
                    *self.scope,
                    hashlib.sha256(token.encode()).hexdigest(),
                    datetime.now(UTC),
                ),
            ).fetchone()
        return HostSession.model_validate(row[0]) if row else None

    def revoke(self, token: str) -> None:
        """Отзывает только текущую сессию в текущем namespace."""
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "DELETE FROM remnexa_host_sessions_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND token_hash=%s",
                (*self.scope, hashlib.sha256(token.encode()).hexdigest()),
            )

    @contextmanager
    def session_guard(self, session: HostSession) -> Iterator[None]:
        """Shared lock сессии упорядочивает capture относительно revoke."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._current_session(conn, session)
            yield

    def tasks(self) -> tuple[HostTask, ...]:
        """Читает рабочий набор проекта, ограниченный 100 задачами в demo."""
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                "SELECT body FROM remnexa_host_tasks_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s ORDER BY identifier LIMIT 100",
                self.scope,
            ).fetchall()
        return tuple(HostTask.model_validate(row[0]) for row in rows)

    def change(
        self, session: HostSession, account: str, identifier: str, command: TaskChange
    ) -> HostMutation:
        """В одной транзакции: CAS revision, уникальная operation и событие outbox."""
        fingerprint = hashlib.sha256(
            json.dumps(
                [identifier, account, command.model_dump()], sort_keys=True
            ).encode()
        ).hexdigest()
        with self.scoped.connection(self.ns.scope) as conn:
            sequence = conn.execute(
                "SELECT sequence FROM remnexa_host_clock_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s FOR UPDATE",
                self.scope,
            ).fetchone()
            if sequence is None:
                raise_fault("memory.unavailable", "host schema not initialized")
            self._current_session(conn, session)
            old = conn.execute(
                "SELECT fingerprint,body FROM remnexa_host_outbox_v1 WHERE "
                "tenant_id=%s AND namespace_key=%s AND operation_id=%s",
                (*self.scope, command.operation_id),
            ).fetchone()
            if old is not None:
                if old[0] != fingerprint:
                    raise_fault("memory.conflict", "host operation ID conflict")
                return HostMutation.model_validate(old[1]).model_copy(
                    update={"repeated": True}
                )
            row = conn.execute(
                "SELECT body FROM remnexa_host_tasks_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND identifier=%s",
                (*self.scope, identifier),
            ).fetchone()
            if row is None:
                raise_fault("memory.invalid", "task unavailable")
            task = HostTask.model_validate(row[0])
            if task.revision != command.revision:
                raise_fault("memory.conflict", "task revision changed")
            changed = task.model_copy(
                update={"state": command.state, "revision": task.revision + 1}
            )
            event = self._event(
                session,
                account,
                task,
                changed,
                command.operation_id,
                int(sequence[0]) + 1,
            )
            result = HostMutation(task=changed, event=event)
            conn.execute(
                "UPDATE remnexa_host_tasks_v1 SET body=%s::jsonb WHERE "
                "tenant_id=%s AND namespace_key=%s AND identifier=%s",
                (changed.model_dump_json(), *self.scope, identifier),
            )
            conn.execute(
                "INSERT INTO remnexa_host_outbox_v1 "
                "VALUES(%s,%s,%s,%s,%s,false,%s::jsonb)",
                (
                    *self.scope,
                    command.operation_id,
                    fingerprint,
                    event.sequence,
                    result.model_dump_json(),
                ),
            )
            conn.execute(
                "UPDATE remnexa_host_clock_v1 SET sequence=%s WHERE tenant_id=%s "
                "AND namespace_key=%s",
                (event.sequence, *self.scope),
            )
        return result

    def _current_session(self, conn: psycopg.Connection, session: HostSession) -> None:
        row = conn.execute(
            "SELECT 1 FROM remnexa_host_sessions_v1 WHERE tenant_id=%s AND "
            "namespace_key=%s AND epoch=%s AND expires_at>%s FOR SHARE",
            (*self.scope, session.epoch, datetime.now(UTC)),
        ).fetchone()
        if row is None:
            raise_fault("memory.denied", "host session revoked")

    def _event(
        self,
        session: HostSession,
        account: str,
        old: HostTask,
        task: HostTask,
        operation: str,
        sequence: int,
    ) -> ActivityInput:
        return ActivityInput(
            event_id="host-" + operation,
            event_type="business.record_updated",
            occurred_at=datetime.now(UTC),
            account_id=account,
            stream_id="host-commits",
            sequence=sequence,
            session_id=session.epoch,
            operation_id=operation,
            correlation_id=operation,
            objects=(
                ObjectRef(
                    kind="task", identifier=task.identifier, revision=str(task.revision)
                ),
            ),
            data=ActivityData(
                label="Task state saved",
                field="state",
                before=old.state,
                after=task.state,
            ),
        )

    def pending(self) -> tuple[ActivityInput, ...]:
        """Публикация получает сохранённый payload, не пересоздаёт timestamp/ID."""
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                "SELECT body FROM remnexa_host_outbox_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND NOT delivered ORDER BY sequence LIMIT 50",
                self.scope,
            ).fetchall()
        return tuple(HostMutation.model_validate(row[0]).event for row in rows)

    def delivered(self, event_id: str) -> None:
        """Marker после Memory receipt; crash перед marker безопасно повторяется."""
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "UPDATE remnexa_host_outbox_v1 SET delivered=true WHERE "
                "tenant_id=%s AND namespace_key=%s AND operation_id=%s",
                (*self.scope, event_id.removeprefix("host-")),
            )
