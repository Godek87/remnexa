"""Shared SQL predicate and transaction fence for Activity-only source objects."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    import psycopg

# Internal alias `o` always denotes the original table, never caller-provided SQL.
VISIBLE_ORIGINAL = """
 NOT EXISTS (SELECT 1 FROM remnexa_activity_objects_v2 g
 WHERE g.tenant_id=o.tenant_id AND g.namespace_key=o.namespace_key
 AND g.producer=o.body->>'producer' AND g.object_key=ANY(o.object_keys)
 AND g.mode<>'released')
"""


def lock_activity(conn: psycopg.Connection, scope: tuple[str, str]) -> int:
    """Serialize admission, projection, restriction and erasure in one namespace."""
    conn.execute(
        "INSERT INTO remnexa_activity_clock_v1 VALUES(%s,%s,0) ON CONFLICT DO NOTHING",
        scope,
    )
    row = conn.execute(
        "SELECT ordinal FROM remnexa_activity_clock_v1 WHERE tenant_id=%s "
        "AND namespace_key=%s FOR UPDATE",
        scope,
    ).fetchone()
    if row is None:
        raise_fault("memory.unavailable", "activity clock unavailable")
    return int(row[0])


def require_admission(
    conn: psycopg.Connection,
    scope: tuple[str, str],
    producer: str,
    object_keys: list[str],
) -> None:
    """Called under lock before duplicate lookup, independent of policy revision."""
    if conn.execute(
        "SELECT 1 FROM remnexa_activity_objects_v2 WHERE tenant_id=%s "
        "AND namespace_key=%s AND producer=%s AND object_key=ANY(%s) "
        "AND mode<>'released' LIMIT 1",
        (*scope, producer, object_keys),
    ).fetchone():
        raise_fault("memory.denied", "source object is restricted")
