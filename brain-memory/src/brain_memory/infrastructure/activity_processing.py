"""Outbox, детерминированный индекс и измерение пропусков без LLM."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import raise_fault
from psycopg import sql

from brain_memory.domain.activity import ActivityCoverage, ActivityEntry, SequenceGap
from brain_memory.infrastructure.activity_schema import ready
from brain_memory.infrastructure.object_guards import VISIBLE_ORIGINAL, lock_activity

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace


class PostgresActivityQueue:
    """Доставляет указатели; содержимое оригиналов не копируется в transport."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Фиксирует scoped подключение и namespace."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def pending(self) -> tuple[BrainEvent, ...]:
        """Возвращает ограниченную порцию intent для повторяемой публикации."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                sql.SQL(
                    "SELECT i.body FROM remnexa_activity_intents_v1 i JOIN "
                    "remnexa_activity_originals_v1 o "
                    "USING(tenant_id,namespace_key,identifier) "
                    "WHERE i.tenant_id=%s AND i.namespace_key=%s AND NOT i.published "
                    "AND {} ORDER BY i.ordinal LIMIT 100"
                ).format(sql.SQL(VISIBLE_ORIGINAL)),
                self.scope,
            ).fetchall()
        return tuple(BrainEvent.model_validate(row[0]) for row in rows)

    def published(self, identifier: str) -> None:
        """При crash после publish тот же BrainEvent будет опубликован повторно."""
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "UPDATE remnexa_activity_intents_v1 SET published=true WHERE "
                "tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s",
                (*self.scope, identifier),
            )

    def project(self, identifier: str, sha256: str) -> bool:
        """Commit индекса атомарен относительно erasure; никаких внешних effects."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            lock_activity(conn, self.scope)
            return project_original(conn, self.scope, identifier, sha256)

    def coverage(self, producer: str, stream: str) -> ActivityCoverage:
        """SQL агрегирует весь stream; ответ ограничивает только список gaps."""
        args = (*self.scope, producer, stream)
        with self.scoped.connection(self.ns.scope) as conn:
            row = conn.execute(
                "SELECT min(r.first_sequence),max(r.sequence),count(*),"
                "count(*) FILTER(WHERE r.erased),count(p.identifier),"
                "count(i.identifier) FILTER(WHERE NOT i.published) "
                "FROM remnexa_activity_receipts_v1 r "
                "LEFT JOIN remnexa_activity_projections_v1 p "
                "USING(tenant_id,namespace_key,identifier) "
                "LEFT JOIN remnexa_activity_intents_v1 i "
                "USING(tenant_id,namespace_key,identifier) "
                "WHERE r.tenant_id=%s AND r.namespace_key=%s AND r.producer=%s AND "
                "r.stream=%s",
                args,
            ).fetchone()
            gaps = conn.execute(
                "WITH positions AS (SELECT sequence,"
                "lag(sequence,1,first_sequence-1) OVER(ORDER BY sequence) AS previous "
                "FROM remnexa_activity_receipts_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s "
                "AND producer=%s AND stream=%s) "
                "SELECT previous+1,sequence-1 FROM positions WHERE sequence>previous+1 "
                "ORDER BY sequence LIMIT 101",
                args,
            ).fetchall()
        if row is None:
            raise_fault("memory.unavailable", "coverage query failed")
        return ActivityCoverage(
            producer=producer,
            stream_id=stream,
            first_expected=row[0],
            highest_received=row[1],
            receipts=row[2],
            erased=row[3],
            projected=row[4],
            unpublished=row[5],
            gaps=tuple(SequenceGap(first=g[0], last=g[1]) for g in gaps[:100]),
            gaps_truncated=len(gaps) > 100,
        )


def project_original(
    conn: psycopg.Connection,
    scope: tuple[str, str],
    identifier: str,
    sha256: str,
) -> bool:
    """Shared worker/rebuild path; caller MUST hold the namespace clock lock."""
    row = conn.execute(
        sql.SQL(
            "SELECT body,sha256 FROM remnexa_activity_originals_v1 o WHERE "
            "tenant_id=%s AND namespace_key=%s AND identifier=%s AND {}"
        ).format(sql.SQL(VISIBLE_ORIGINAL)),
        (*scope, identifier),
    ).fetchone()
    if row is None:
        return False
    if row[1] != sha256:
        raise_fault("memory.invalid", "projection source hash mismatch")
    original = ActivityEntry.model_validate(row[0])
    if original.evidence.sha256 != sha256:
        raise_fault("memory.invalid", "original integrity failed")
    conn.execute(
        "INSERT INTO remnexa_activity_projections_v1 VALUES(%s,%s,%s,%s,%s,%s) "
        "ON CONFLICT DO NOTHING",
        (*scope, identifier, sha256, original.payload.event_type, datetime.now(UTC)),
    )
    return True
