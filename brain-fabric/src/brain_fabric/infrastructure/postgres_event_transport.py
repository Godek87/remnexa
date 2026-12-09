"""Durable PostgreSQL транспорт CH-047; NOTIFY содержит только сигнал."""

import time
from contextlib import closing, contextmanager
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.application.event_transport import (
    EventDelivery,
    validate_duration,
    validate_transport_name,
)
from brain_fabric.application.validation import BoundaryValidator
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import FaultError, new_fault, raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    import psycopg

    from brain_fabric.application.policy_runtime import PolicyRuntime
    from brain_fabric.application.registry import EventTypeRegistry
    from brain_fabric.domain.scope import TenantScope

_CHANNEL = "brain_event_transport_wakeup"


class PostgresEventTransport:
    """Синхронный durable transport с RLS, lease и SQL inbox.

    DSN принадлежит доверенной runtime роли. Схема устанавливается отдельно.
    Методы не запускают фоновые потоки и не блокируют async loop скрытно:
    async вызывающий должен явно вынести синхронный вызов в worker thread.
    """

    def __init__(
        self,
        dsn: str,
        registry: EventTypeRegistry,
        policy: PolicyRuntime,
        *,
        schema: str = "brain_event_transport",
        lease_seconds: float = 30.0,
        poll_seconds: float = 0.1,
    ) -> None:
        """Проверяет конфигурацию и дисциплину роли до первого publish.

        Raises:
            FaultError: transport.extra_missing/unavailable/invalid или
                scope.escalation_denied для роли, способной обходить RLS.
        """
        try:
            import psycopg
        except ImportError as exc:
            raise FaultError(
                new_fault("transport.extra_missing", "нужен psycopg")
            ) from exc
        validate_duration(lease_seconds, positive=True)
        validate_duration(poll_seconds, positive=True)
        validate_transport_name(schema)
        registry.ensure_known("policy.denied", 1)
        self._pg = psycopg
        self._dsn = dsn
        self._schema = schema
        self._validator = BoundaryValidator(registry)
        self._policy = policy
        self._lease = lease_seconds
        self._poll = poll_seconds
        with self._errors(), psycopg.connect(dsn, connect_timeout=5) as conn:
            row = conn.execute(
                "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = "
                "current_user"
            ).fetchone()
            owns = conn.execute(
                "SELECT 1 FROM pg_namespace WHERE nspname=%s AND "
                "pg_has_role(current_user, nspowner, 'MEMBER')",
                (schema,),
            ).fetchone()
            if row is None or row[0] or owns is not None:
                raise_fault(
                    "scope.escalation_denied",
                    "runtime роль может обходить RLS или владеет schema",
                )

    @contextmanager
    def _errors(self) -> Iterator[None]:
        """Переводит ошибки драйвера без DSN/SQL/payload в публичном fault."""
        try:
            yield
        except self._pg.Error as exc:
            raise FaultError(
                new_fault(
                    "transport.unavailable", "PostgreSQL transport operation failed"
                )
            ) from exc

    @contextmanager
    def _connection(self, scope: TenantScope | None) -> Iterator[psycopg.Connection]:
        """Открывает короткую tenant-транзакцию с ограниченными ожиданиями."""
        checked = require_scope(scope)
        with self._errors(), self._pg.connect(self._dsn, connect_timeout=5) as conn:
            conn.execute(
                "SELECT set_config('app.tenant_id', %s, true)", (checked.tenant_id,)
            )
            conn.execute(
                self._pg.sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                    self._pg.sql.Identifier(self._schema)
                )
            )
            conn.execute("SET LOCAL statement_timeout = '10s'")
            conn.execute("SET LOCAL lock_timeout = '5s'")
            yield conn

    def publish(self, scope: TenantScope | None, topic: str, event: BrainEvent) -> int:
        """Атомарно сохраняет событие и AuditRecord после pre_action.

        Отказ политики коммитит только denied-аудит и policy.denied, затем
        поднимает transport.denied. Повтор после unknown commit безопасен
        только с тем же event id и идентичным envelope.
        """
        checked = require_scope(scope)
        validate_transport_name(topic)
        if topic == "_policy":
            raise_fault("transport.invalid", "топик _policy зарезервирован для отказов")
        if event.context.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied", "tenant события не совпадает со scope"
            )
        event = self._validator.validate_event(event.model_dump(mode="json"))
        decision = self._policy.evaluate(
            "pre_action", checked, f"event:{topic}:{event.type}"
        )
        with self._connection(checked) as conn:
            if decision.decision != "allow":
                outcome = self._policy.denial_outcome(
                    decision,
                    event.context,
                    object_type="event_publication",
                    object_id=event.id,
                )
                self._audit(conn, checked, outcome.audit_record)
                self._insert(conn, checked, "_policy", outcome.event)
                sequence = 0
            else:
                sequence = self._insert(conn, checked, topic, event)
                record = self._policy.audit_for_decision(
                    decision,
                    event.context,
                    object_type="event_publication",
                    object_id=event.id,
                )
                self._audit(conn, checked, record)
        if decision.decision != "allow":
            raise_fault("transport.denied", "политика запретила публикацию")
        return sequence

    def _audit(
        self, conn: psycopg.Connection, scope: TenantScope, record: AuditRecord
    ) -> None:
        """Добавляет canonical AuditRecord в ту же транзакцию, что и outbox."""
        conn.execute(
            "INSERT INTO audit (tenant_id,id,record) VALUES (%s,%s,%s::jsonb)",
            (scope.tenant_id, record.id, record.model_dump_json()),
        )

    def read_audit(self, scope: TenantScope | None) -> tuple[AuditRecord, ...]:
        """Читает аудит публикаций только предъявленного tenant."""
        with self._connection(scope) as conn:
            rows = conn.execute("SELECT record FROM audit ORDER BY id").fetchall()
        return tuple(AuditRecord.model_validate(row[0]) for row in rows)

    def _insert(
        self,
        conn: psycopg.Connection,
        scope: TenantScope,
        topic: str,
        event: BrainEvent,
    ) -> int:
        """Сериализует commit tenant/topic и дедуплицирует identity события."""
        key = (scope.tenant_id, topic)
        conn.execute(
            "INSERT INTO topics (tenant_id, topic) VALUES (%s,%s) ON CONFLICT "
            "DO NOTHING",
            key,
        )
        conn.execute(
            "SELECT sequence FROM topics WHERE tenant_id=%s AND topic=%s FOR UPDATE",
            key,
        )
        existing = conn.execute(
            "SELECT topic, sequence, envelope FROM outbox WHERE tenant_id=%s "
            "AND event_id=%s",
            (scope.tenant_id, event.id),
        ).fetchone()
        if existing is not None:
            if existing[0] != topic or BrainEvent.model_validate(existing[2]) != event:
                raise_fault(
                    "transport.id_conflict",
                    "event id уже связан с другим envelope/topic",
                )
            return int(existing[1])
        row = conn.execute(
            "UPDATE topics SET sequence=sequence+1 WHERE tenant_id=%s AND "
            "topic=%s RETURNING sequence",
            key,
        ).fetchone()
        if row is None:
            raise_fault("transport.unavailable", "не удалось выделить sequence")
        sequence = int(row[0])
        # Конкурирующая публикация того же id в другом topic не теряет исходную запись.
        inserted = conn.execute(
            "INSERT INTO outbox (tenant_id,topic,sequence,event_id,envelope) "
            "VALUES (%s,%s,%s,%s,%s::jsonb) ON CONFLICT (tenant_id,event_id) "
            "DO NOTHING RETURNING sequence",
            (*key, sequence, event.id, event.model_dump_json()),
        ).fetchone()
        if inserted is None:
            raise_fault(
                "transport.id_conflict",
                "event id опубликован конкурентно в другом topic",
            )
        conn.execute("SELECT pg_notify(%s, '')", (_CHANNEL,))
        return sequence

    def receive(
        self,
        scope: TenantScope | None,
        topic: str,
        subscriber: str,
        *,
        timeout_seconds: float = 0.0,
    ) -> EventDelivery | None:
        """Регистрирует LISTEN до чтения таблицы; ждёт не дольше заданного окна.

        Окно ограничивает ожидание сообщений; сетевые/SQL операции дополнительно
        имеют connect/statement/lock timeout и могут продлить время возврата.
        """
        checked = require_scope(scope)
        validate_transport_name(topic)
        validate_transport_name(subscriber)
        validate_duration(timeout_seconds)
        if timeout_seconds == 0:
            return self._claim(checked, topic, subscriber)
        deadline = time.monotonic() + timeout_seconds
        with (
            self._errors(),
            self._pg.connect(self._dsn, autocommit=True, connect_timeout=5) as listener,
        ):
            listener.execute(
                self._pg.sql.SQL("LISTEN {}").format(self._pg.sql.Identifier(_CHANNEL))
            )
            while True:
                delivery = self._claim(checked, topic, subscriber)
                if delivery is not None:
                    return delivery
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                with closing(
                    listener.notifies(timeout=min(remaining, self._poll), stop_after=1)
                ) as notices:
                    next(notices, None)

    def _claim(
        self, scope: TenantScope, topic: str, subscriber: str
    ) -> EventDelivery | None:
        """Выдаёт только первую неподтверждённую позицию под блокировкой подписки."""
        key = (scope.tenant_id, topic, subscriber)
        with self._connection(scope) as conn:
            conn.execute(
                "INSERT INTO subscriptions (tenant_id,topic,subscriber) VALUES "
                "(%s,%s,%s) ON CONFLICT DO NOTHING",
                key,
            )
            row = conn.execute(
                "SELECT acknowledged, issued, deadline > clock_timestamp() FROM "
                "subscriptions WHERE tenant_id=%s AND topic=%s AND subscriber=%s "
                "FOR UPDATE",
                key,
            ).fetchone()
            if row is None:
                raise_fault("transport.unavailable", "подписка недоступна")
            if row[1] > row[0] and row[2]:
                return None
            event_row = conn.execute(
                "SELECT sequence,envelope FROM outbox WHERE tenant_id=%s AND "
                "topic=%s AND sequence>%s ORDER BY sequence LIMIT 1",
                (scope.tenant_id, topic, row[0]),
            ).fetchone()
            if event_row is None:
                return None
            token = uuid4().hex
            conn.execute(
                "UPDATE subscriptions SET issued=%s, token=%s, "
                "deadline=clock_timestamp() + %s * interval '1 second' WHERE "
                "tenant_id=%s AND topic=%s AND subscriber=%s",
                (event_row[0], token, self._lease, *key),
            )
            return EventDelivery(
                topic=topic,
                subscriber=subscriber,
                sequence=event_row[0],
                token=token,
                event=BrainEvent.model_validate(event_row[1]),
            )

    def _check_delivery(
        self, conn: psycopg.Connection, scope: TenantScope, delivery: EventDelivery
    ) -> bool:
        """Блокирует подписку и проверяет token, lease и подлинность envelope."""
        row = conn.execute(
            "SELECT acknowledged,issued,token,deadline > clock_timestamp() "
            "FROM subscriptions WHERE tenant_id=%s AND topic=%s AND "
            "subscriber=%s FOR UPDATE",
            (scope.tenant_id, delivery.topic, delivery.subscriber),
        ).fetchone()
        if row is None or row[1] != delivery.sequence or row[2] != delivery.token:
            raise_fault(
                "transport.stale_delivery", "выдача уже заменена или отсутствует"
            )
        stored = conn.execute(
            "SELECT envelope FROM outbox WHERE tenant_id=%s AND topic=%s AND "
            "sequence=%s",
            (scope.tenant_id, delivery.topic, delivery.sequence),
        ).fetchone()
        if stored is None or BrainEvent.model_validate(stored[0]) != delivery.event:
            raise_fault(
                "transport.stale_delivery", "envelope выдачи не соответствует outbox"
            )
        if row[0] == delivery.sequence:
            return False
        if not row[3]:
            raise_fault("transport.stale_delivery", "lease выдачи истёк")
        return True

    def _ack(
        self, conn: psycopg.Connection, scope: TenantScope, delivery: EventDelivery
    ) -> None:
        """Атомарно сохраняет consumer receipt и сдвигает курсор подписки."""
        conn.execute(
            "INSERT INTO inbox (tenant_id,subscriber,event_id) VALUES "
            "(%s,%s,%s) ON CONFLICT DO NOTHING",
            (scope.tenant_id, delivery.subscriber, delivery.event.id),
        )
        conn.execute(
            "UPDATE subscriptions SET acknowledged=%s WHERE tenant_id=%s AND "
            "topic=%s AND subscriber=%s",
            (delivery.sequence, scope.tenant_id, delivery.topic, delivery.subscriber),
        )

    def acknowledge(self, scope: TenantScope | None, delivery: EventDelivery) -> None:
        """Подтверждает текущую выдачу; повтор того же ack безопасен."""
        checked = self._delivery_scope(scope, delivery)
        with self._connection(checked) as conn:
            if self._check_delivery(conn, checked, delivery):
                self._ack(conn, checked, delivery)

    def process_one(
        self,
        scope: TenantScope | None,
        delivery: EventDelivery,
        handler: Callable[[psycopg.Connection, BrainEvent], None],
    ) -> bool:
        """Выполняет SQL handler, consumer inbox и ack одной транзакцией.

        Handler использует только переданное соединение, без commit/rollback и
        внешних эффектов. Исключение откатывает всю обработку. Возвращает False
        при уже подтверждённой выдаче, True после первого успешного эффекта.
        Сетевые эффекты этим API не защищены от повторов.
        """
        checked = self._delivery_scope(scope, delivery)
        with self._connection(checked) as conn:
            if not self._check_delivery(conn, checked, delivery):
                return False
            seen = conn.execute(
                "SELECT 1 FROM inbox WHERE tenant_id=%s AND subscriber=%s AND "
                "event_id=%s",
                (checked.tenant_id, delivery.subscriber, delivery.event.id),
            ).fetchone()
            if seen is None:
                handler(conn, delivery.event)
            self._ack(conn, checked, delivery)
            return seen is None

    def _delivery_scope(
        self, scope: TenantScope | None, delivery: EventDelivery
    ) -> TenantScope:
        """Не позволяет использовать выдачу другого tenant даже по точному token."""
        checked = require_scope(scope)
        if checked.tenant_id != delivery.event.context.tenant_id:
            raise_fault("scope.escalation_denied", "чужая выдача не принадлежит scope")
        return checked
