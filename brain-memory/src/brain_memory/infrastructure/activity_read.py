"""Постраничное чтение оригиналов с текущим ACL и закреплённым watermark."""

from __future__ import annotations

import hashlib
import secrets
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from psycopg import sql

from brain_memory.domain.activity import ActivityCheckpoint, ActivityEntry, ActivityPage
from brain_memory.infrastructure.activity_schema import ready
from brain_memory.infrastructure.object_guards import VISIBLE_ORIGINAL

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.activity import ActivityQuery, ActivityVisibility
    from brain_memory.domain.models import MemoryNamespace


def acl_values(visibility: ActivityVisibility) -> tuple[object, ...]:
    """Готовит параметры, не интерполируя пользовательские данные в SQL."""
    return (
        visibility.all_persons,
        list(visibility.person_ids),
        visibility.all_objects,
        [item.key for item in visibility.objects],
    )


class ActivityReader:
    """Читает только разрешённые rows; курсоры не являются правом доступа."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Фиксирует доверенную область на весь срок адаптера."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def read(
        self, identifier: str, visibility: ActivityVisibility
    ) -> ActivityEntry | None:
        """Возвращает один оригинал после SQL-фильтра по всем объектам."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            row = conn.execute(
                sql.SQL(
                    "SELECT o.body FROM remnexa_activity_originals_v1 o "
                    "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s AND "
                    "(%s OR person_id=ANY(%s)) AND (%s OR object_keys <@ %s::text[]) "
                    "AND {}"
                ).format(sql.SQL(VISIBLE_ORIGINAL)),
                (*self.scope, identifier, *acl_values(visibility)),
            ).fetchone()
        return ActivityEntry.model_validate(row[0]) if row else None

    def page(
        self, actor: str, query: ActivityQuery, visibility: ActivityVisibility
    ) -> ActivityPage:
        """Первые N+1 записей определяют продолжение без загрузки всей истории."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            point = self._checkpoint(conn, actor, query, visibility)
            rows = conn.execute(
                sql.SQL(
                    "SELECT body FROM remnexa_activity_originals_v1 o "
                    "WHERE tenant_id=%s "
                    "AND namespace_key=%s AND ordinal<=%s AND occurred_at>=%s "
                    "AND occurred_at<%s AND observed_at<=%s "
                    "AND (occurred_at,identifier)>(%s,%s) "
                    "AND (%s::text IS NULL OR person_id=%s) "
                    "AND (%s::text IS NULL OR %s=ANY(object_keys)) AND "
                    "(%s OR person_id=ANY(%s)) AND (%s OR object_keys <@ %s::text[])"
                    " AND {} ORDER BY occurred_at,identifier LIMIT %s"
                ).format(sql.SQL(VISIBLE_ORIGINAL)),
                (
                    *self.scope,
                    point.watermark,
                    query.start,
                    query.end,
                    query.known_at,
                    point.after_time,
                    point.after_id,
                    query.person_id,
                    query.person_id,
                    query.object.key if query.object else None,
                    query.object.key if query.object else None,
                    *acl_values(visibility),
                    query.limit + 1,
                ),
            ).fetchall()
            entries = tuple(
                ActivityEntry.model_validate(row[0]) for row in rows[: query.limit]
            )
            token = None
            if len(rows) > query.limit:
                last = entries[-1]
                point = point.model_copy(
                    update={
                        "after_time": last.payload.occurred_at,
                        "after_id": last.identifier,
                    }
                )
                token = secrets.token_hex(32)
                conn.execute(
                    "INSERT INTO remnexa_activity_cursors_v1 "
                    "VALUES(%s,%s,%s,%s,%s::jsonb)",
                    (*self.scope, token, point.expires_at, point.model_dump_json()),
                )
            conn.execute(
                "DELETE FROM remnexa_activity_cursors_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND expires_at<%s",
                (*self.scope, datetime.now(UTC)),
            )
        return ActivityPage(
            entries=entries, watermark=point.watermark, next_cursor=token
        )

    def _checkpoint(
        self,
        conn: psycopg.Connection,
        actor: str,
        query: ActivityQuery,
        visibility: ActivityVisibility,
    ) -> ActivityCheckpoint:
        visibility_hash = hashlib.sha256(
            visibility.model_dump_json().encode()
        ).hexdigest()
        now = datetime.now(UTC)
        if query.cursor is not None:
            row = conn.execute(
                "SELECT body FROM remnexa_activity_cursors_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND token=%s",
                (*self.scope, query.cursor),
            ).fetchone()
            if row is None:
                raise_fault("memory.invalid", "cursor unavailable")
            point = ActivityCheckpoint.model_validate(row[0])
            if (
                point.actor != actor
                or point.query_hash != query.fingerprint
                or point.visibility_hash != visibility_hash
                or point.expires_at <= now
            ):
                raise_fault("memory.denied", "cursor context changed or expired")
            return point
        row = conn.execute(
            "SELECT ordinal FROM remnexa_activity_clock_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s",
            self.scope,
        ).fetchone()
        return ActivityCheckpoint(
            watermark=int(row[0]) if row else 0,
            after_time=query.start,
            after_id="",
            actor=actor,
            query_hash=query.fingerprint,
            visibility_hash=visibility_hash,
            expires_at=now + timedelta(minutes=15),
        )
