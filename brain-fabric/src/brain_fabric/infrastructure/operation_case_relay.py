"""Durable relay OperationCase: тот же envelope после unknown publish outcome."""

from typing import TYPE_CHECKING

from pydantic import AwareDatetime, BaseModel, ConfigDict

from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import FaultError, raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    import psycopg

    from brain_fabric.application.event_transport import EventTransport
    from brain_fabric.domain.scope import TenantScope
    from brain_fabric.infrastructure.operation_case_postgres import (
        PostgresOperationCaseStore,
    )


class CaseOutboxStatus(BaseModel):
    """Диагностика durable pending без tenant payload в сообщениях."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    pending: int
    oldest_pending: AwareDatetime | None
    failed_attempts: int


class OperationCaseRelay:
    """Явно вызываемый bounded relay; фоновых потоков и action executor нет."""

    def __init__(
        self, store: PostgresOperationCaseStore, transport: EventTransport
    ) -> None:
        """Принимает реальное хранилище и неизменный CH-047 транспорт."""
        self._store = store
        self._transport = transport

    def status(self, scope: TenantScope | None) -> CaseOutboxStatus:
        """Возвращает count/oldest/failed-attempts для текущего tenant."""
        with self._store.connection(scope) as conn:
            row = conn.execute(
                "SELECT count(*),min(created_at),coalesce(sum(attempts),0) "
                "FROM outbox WHERE NOT sent"
            ).fetchone()
            if row is None:
                raise_fault("operation_case.unavailable", "нет результата outbox stats")
            return CaseOutboxStatus(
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
        if isinstance(limit, bool) or not 1 <= limit <= 100:
            raise_fault("operation_case.invalid", "relay limit вне 1..100")
        delivered = 0
        with self._store.relay_session(checked) as conn:
            rows = conn.execute(
                "SELECT case_id FROM outbox WHERE NOT sent GROUP BY case_id "
                "ORDER BY min(created_at),case_id LIMIT %s",
                (limit,),
            ).fetchall()
            for row in rows:
                case_id: str = row[0]
                key = (
                    f"case-relay\x1f{self._store.lock_namespace}\x1f"
                    f"{checked.tenant_id}\x1f{case_id}"
                )
                locked = conn.execute(
                    "SELECT pg_try_advisory_lock(hashtextextended(%s,0))", (key,)
                ).fetchone()
                if locked is None or not locked[0]:
                    continue
                try:
                    while delivered < limit and self._publish_head(
                        conn, checked, case_id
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
        self, conn: psycopg.Connection, scope: TenantScope, case_id: str
    ) -> bool:
        """Не удаляет pending и не изменяет envelope при отказе транспорта."""
        row = conn.execute(
            "SELECT version,event::text FROM outbox WHERE case_id=%s AND NOT sent "
            "ORDER BY version LIMIT 1",
            (case_id,),
        ).fetchone()
        if row is None:
            return False
        event = BrainEvent.model_validate_json(row[1])
        try:
            self._transport.publish(scope, "operation_cases", event)
        except FaultError as exc:
            conn.execute(
                "UPDATE outbox SET attempts=attempts+1,last_error=%s "
                "WHERE case_id=%s AND version=%s",
                (exc.fault.type, case_id, row[0]),
            )
            raise
        conn.execute(
            "UPDATE outbox SET sent=true,last_error=NULL "
            "WHERE case_id=%s AND version=%s",
            (case_id, row[0]),
        )
        return True
