"""Durable relay Approval: тот же envelope после unknown publish outcome."""

import json
from typing import TYPE_CHECKING

from pydantic import AwareDatetime, BaseModel, ConfigDict

from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import FaultError, raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    import psycopg

    from brain_fabric.application.event_transport import EventTransport
    from brain_fabric.domain.scope import TenantScope
    from brain_fabric.infrastructure.approval_postgres import (
        PostgresApprovalStore,
    )


class ApprovalOutboxStatus(BaseModel):
    """Диагностика durable pending без tenant payload в сообщениях."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    pending: int
    oldest_pending: AwareDatetime | None
    failed_attempts: int


class ApprovalRelay:
    """Явно вызываемый bounded relay; фоновых потоков и action executor нет."""

    def __init__(self, store: PostgresApprovalStore, transport: EventTransport) -> None:
        """Принимает реальное хранилище и неизменный CH-047 транспорт."""
        self._store = store
        self._transport = transport

    def status(self, scope: TenantScope | None) -> ApprovalOutboxStatus:
        """Возвращает count/oldest/failed-attempts для текущего tenant."""
        with self._store.connection(scope) as conn:
            row = conn.execute(
                "SELECT count(*),min(created_at),coalesce(sum(attempts),0) "
                "FROM outbox WHERE NOT sent"
            ).fetchone()
            if row is None:
                raise_fault("approval.unavailable", "нет результата outbox stats")
            return ApprovalOutboxStatus(
                pending=row[0], oldest_pending=row[1], failed_attempts=row[2]
            )

    def flush(self, scope: TenantScope | None, *, limit: int = 100) -> int:
        """Доставляет до limit revision; отказ оставляет head для повтора.

        Returns:
            Число локально отмеченных sent; повтор publish уже сохранённого
            события тоже учитывается после успешного mark-sent.

        Raises:
            FaultError: транспортный/PG отказ, invalid для неверного limit.
        """
        checked = require_scope(scope)
        if type(limit) is not int or not 1 <= limit <= 100:
            raise_fault("approval.invalid", "relay limit вне 1..100")
        delivered = 0
        with self._store.relay_session(checked) as conn:
            rows = conn.execute(
                "SELECT request_id FROM outbox WHERE NOT sent GROUP BY request_id "
                "ORDER BY min(created_at),request_id LIMIT %s",
                (limit,),
            ).fetchall()
            for row in rows:
                request_id: str = row[0]
                key = json.dumps(
                    [
                        "approval-relay",
                        self._store.lock_namespace,
                        checked.tenant_id,
                        request_id,
                    ],
                    separators=(",", ":"),
                )
                locked = conn.execute(
                    "SELECT pg_try_advisory_lock(hashtextextended(%s,0))", (key,)
                ).fetchone()
                if locked is None or not locked[0]:
                    continue
                try:
                    while delivered < limit and self._publish_head(
                        conn, checked, request_id
                    ):
                        delivered += 1
                finally:
                    conn.execute(
                        "SELECT pg_advisory_unlock(hashtextextended(%s,0))", (key,)
                    )
                if delivered >= limit:
                    break
        return delivered

    def _publish_head(
        self, conn: psycopg.Connection, scope: TenantScope, request_id: str
    ) -> bool:
        """Не удаляет pending и не изменяет envelope при отказе транспорта."""
        row = conn.execute(
            "SELECT revision,event::text FROM outbox WHERE request_id=%s AND NOT sent "
            "ORDER BY revision LIMIT 1",
            (request_id,),
        ).fetchone()
        if row is None:
            return False
        event = BrainEvent.model_validate_json(row[1])
        try:
            self._transport.publish(scope, "approvals", event)
        except FaultError as exc:
            conn.execute(
                "UPDATE outbox SET attempts=attempts+1,last_error=%s "
                "WHERE request_id=%s AND revision=%s",
                (exc.fault.type, request_id, row[0]),
            )
            raise
        conn.execute(
            "UPDATE outbox SET sent=true,last_error=NULL "
            "WHERE request_id=%s AND revision=%s",
            (request_id, row[0]),
        )
        return True
