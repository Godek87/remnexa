"""Транзакционный PostgreSQL журнал: original + receipt + outbox."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
from brain_fabric import BrainProvenance, new_event
from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.activity import ActivityEntry, ActivityReceipt, IdentityLink
from brain_memory.infrastructure.activity_processing import PostgresActivityQueue
from brain_memory.infrastructure.activity_read import ActivityReader
from brain_memory.infrastructure.activity_schema import install, ready
from brain_memory.infrastructure.object_guards import lock_activity, require_admission
from brain_memory.infrastructure.work_store import enqueue_consolidation_if_installed

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.activity import (
        ActivityCoverage,
        ActivityInput,
        ProducerPolicy,
    )
    from brain_memory.domain.models import MemoryNamespace


class PostgresActivityLedger(ActivityReader):
    """Нормализованный ledger без ограничения числа событий curated snapshot."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Добавляет мутации к scoped reader, не создавая таблицы неявно."""
        super().__init__(scoped, namespace)

    def initialize(self) -> None:
        """Применяет версионированную схему операторской командой."""
        install(self.scoped, self.ns)

    def _lock(self, conn: psycopg.Connection) -> int:
        return lock_activity(conn, self.scope)

    def append(
        self, context: BrainContext, policy: ProducerPolicy, payload: ActivityInput
    ) -> ActivityReceipt:
        """Короткая блокировка часов сериализует commits, не сканируя историю."""
        try:
            return self._append(context, policy, payload)
        except psycopg.Error:
            raise_fault(
                "memory.unavailable", "activity transaction unavailable; retry same ID"
            )

    def _append(
        self, context: BrainContext, policy: ProducerPolicy, payload: ActivityInput
    ) -> ActivityReceipt:
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            ordinal = self._lock(conn) + 1
            require_admission(
                conn,
                self.scope,
                policy.identifier,
                [item.key for item in payload.objects],
            )
            repeated = self._repeated(conn, policy, payload)
            if repeated is not None:
                return repeated
            identity = self._identity(conn, policy, payload)
            entry = ActivityEntry(
                identifier=uuid4().hex,
                ordinal=ordinal,
                producer=policy.identifier,
                policy_version=policy.version,
                authority=(
                    "browser_observation"
                    if policy.origin == "browser"
                    else "cli_report"
                    if policy.origin == "cli"
                    else "desktop_observation"
                    if policy.origin == "desktop"
                    else "backend_report"
                ),
                person_id=identity.person_id if identity else None,
                identity_version=identity.version if identity else None,
                payload=payload,
                context=context,
                observed_at=datetime.now(UTC),
            )
            self._write(conn, entry, policy)
        return ActivityReceipt(
            event_id=payload.event_id,
            status="accepted",
            identifier=entry.identifier,
            ordinal=ordinal,
        )

    def _repeated(
        self, conn: psycopg.Connection, policy: ProducerPolicy, payload: ActivityInput
    ) -> ActivityReceipt | None:
        row = conn.execute(
            "SELECT fingerprint,identifier,ordinal,erased FROM "
            "remnexa_activity_receipts_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s AND producer=%s AND "
            "external_id=%s",
            (*self.scope, policy.identifier, payload.event_id),
        ).fetchone()
        if row:
            if row[3]:
                raise_fault("memory.denied", "event erased")
            if row[0] != payload.fingerprint:
                raise_fault("memory.conflict", "event ID reused with different payload")
            return ActivityReceipt(
                event_id=payload.event_id,
                status="duplicate",
                identifier=row[1],
                ordinal=row[2],
            )
        position = conn.execute(
            "SELECT first_sequence FROM remnexa_activity_receipts_v1 WHERE "
            "tenant_id=%s "
            "AND namespace_key=%s AND producer=%s AND stream=%s "
            "ORDER BY sequence LIMIT 1",
            (*self.scope, policy.identifier, payload.stream_id),
        ).fetchone()
        if position and position[0] != policy.first_sequence:
            raise_fault("memory.conflict", "stream sequence origin changed")
        if conn.execute(
            "SELECT 1 FROM remnexa_activity_receipts_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND producer=%s AND stream=%s AND sequence=%s",
            (*self.scope, policy.identifier, payload.stream_id, payload.sequence),
        ).fetchone():
            raise_fault("memory.conflict", "stream position already used")
        return None

    def _identity(
        self, conn: psycopg.Connection, policy: ProducerPolicy, payload: ActivityInput
    ) -> IdentityLink | None:
        if (
            policy.origin == "browser" and not policy.trusted_host_session
        ) or payload.account_id is None:
            return None
        row = conn.execute(
            "SELECT body FROM remnexa_activity_identities_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND producer=%s AND account_id=%s "
            "AND (body->>'valid_from')::timestamptz<=%s "
            "ORDER BY version DESC LIMIT 1",
            (*self.scope, policy.identifier, payload.account_id, payload.occurred_at),
        ).fetchone()
        if row is None:
            return None
        link = IdentityLink.model_validate(row[0])
        if link.valid_until is not None and payload.occurred_at >= link.valid_until:
            return None
        return link

    def _write(
        self, conn: psycopg.Connection, entry: ActivityEntry, policy: ProducerPolicy
    ) -> None:
        payload = entry.payload
        conn.execute(
            "INSERT INTO remnexa_activity_receipts_v1 "
            "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,false)",
            (
                *self.scope,
                policy.identifier,
                payload.event_id,
                payload.fingerprint,
                entry.identifier,
                entry.ordinal,
                payload.stream_id,
                payload.sequence,
                policy.first_sequence,
            ),
        )
        conn.execute(
            "INSERT INTO remnexa_activity_originals_v1 "
            "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)",
            (
                *self.scope,
                entry.identifier,
                entry.ordinal,
                entry.person_id,
                [item.key for item in payload.objects],
                payload.occurred_at,
                entry.observed_at,
                entry.model_dump_json(),
                entry.evidence.sha256,
            ),
        )
        pointer = new_event(
            context=entry.context,
            type="memory.activity.accepted",
            version=1,
            subject_type="memory_activity",
            subject_id=entry.identifier,
            payload={
                "namespace_key": self.ns.key,
                "source_hash": entry.evidence.sha256,
            },
            provenance=BrainProvenance(
                source="brain-memory",
                producer="activity-v1",
                created_at=entry.observed_at,
            ),
            occurred_at=payload.occurred_at,
            observed_at=entry.observed_at,
        ).model_copy(update={"id": self.ns.key + "-activity-" + entry.identifier})
        conn.execute(
            "INSERT INTO remnexa_activity_intents_v1 "
            "VALUES(%s,%s,%s,%s,false,%s::jsonb)",
            (*self.scope, entry.identifier, entry.ordinal, pointer.model_dump_json()),
        )
        if payload.event_type == "task.completed":
            enqueue_consolidation_if_installed(conn, self.scope, entry.identifier)
        conn.execute(
            "UPDATE remnexa_activity_clock_v1 SET ordinal=%s WHERE tenant_id=%s AND "
            "namespace_key=%s",
            (entry.ordinal, *self.scope),
        )

    def link(self, mapping: IdentityLink) -> IdentityLink:
        """Сериализует версии с приёмом события; предыдущий оригинал не меняется."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            row = conn.execute(
                "SELECT body FROM remnexa_activity_identities_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND producer=%s AND account_id=%s ORDER BY "
                "version DESC LIMIT 1",
                (*self.scope, mapping.producer, mapping.account_id),
            ).fetchone()
            if row:
                previous = IdentityLink.model_validate(row[0])
                if previous == mapping:
                    return previous
                if mapping.version <= previous.version:
                    raise_fault("memory.conflict", "identity revision must increase")
            conn.execute(
                "INSERT INTO remnexa_activity_identities_v1 "
                "VALUES(%s,%s,%s,%s,%s,%s::jsonb)",
                (
                    *self.scope,
                    mapping.producer,
                    mapping.account_id,
                    mapping.version,
                    mapping.model_dump_json(),
                ),
            )
        return mapping

    def erase(self, identifier: str) -> bool:
        """Сохраняет dedup tombstone; offline backups требуют этапа archive v2."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            row = conn.execute(
                "UPDATE remnexa_activity_receipts_v1 SET erased=true WHERE "
                "tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s RETURNING identifier",
                (*self.scope, identifier),
            ).fetchone()
            conn.execute(
                "DELETE FROM remnexa_activity_originals_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND identifier=%s",
                (*self.scope, identifier),
            )
            conn.execute(
                "DELETE FROM remnexa_activity_projections_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND identifier=%s",
                (*self.scope, identifier),
            )
            conn.execute(
                "DELETE FROM remnexa_activity_intents_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND identifier=%s",
                (*self.scope, identifier),
            )
        return row is not None

    def coverage(self, producer: str, stream: str) -> ActivityCoverage:
        """Делегирует scoped агрегат без загрузки всей истории в Python."""
        return PostgresActivityQueue(self.scoped, self.ns).coverage(producer, stream)
