"""Atomic source-object restrictions, operation receipts and bounded online purge."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from psycopg import sql

from brain_memory.domain.object_control import ObjectReceipt, ObjectState
from brain_memory.infrastructure.activity_processing import project_original
from brain_memory.infrastructure.activity_schema import ready
from brain_memory.infrastructure.object_guards import VISIBLE_ORIGINAL, lock_activity

if TYPE_CHECKING:
    from datetime import datetime

    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.domain.object_control import (
        ObjectCommand,
        ObjectMode,
        ObjectTarget,
    )


class PostgresObjectControl:
    """Uses the same clock lock as admission and processing, without external I/O."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Bind trusted namespace, not arbitrary request scope or table names."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def _current(
        self,
        conn: psycopg.Connection,
        target: ObjectTarget,
    ) -> ObjectState | None:
        row = conn.execute(
            "SELECT body,mode,version FROM remnexa_activity_objects_v2 WHERE "
            "tenant_id=%s AND namespace_key=%s AND producer=%s AND object_key=%s",
            (*self.scope, target.producer, target.object.key),
        ).fetchone()
        if row is None:
            return None
        state = ObjectState.model_validate(row[0])
        if state.target != target or state.state != row[1] or state.version != row[2]:
            raise_fault("memory.invalid", "object control integrity mismatch")
        return state

    def status(self, target: ObjectTarget) -> ObjectState | None:
        """Return current metadata after schema/readiness verification."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            return self._current(conn, target)

    def apply(
        self,
        command: ObjectCommand,
        actor: str,
        now: datetime,
    ) -> ObjectReceipt:
        """CAS, durable replay and effects commit together under the clock lock."""
        ready(self.scoped, self.ns)
        fingerprint = hashlib.sha256(
            (actor + "\n" + command.model_dump_json()).encode()
        ).hexdigest()
        with self.scoped.connection(self.ns.scope) as conn:
            lock_activity(conn, self.scope)
            repeated = self._repeated(conn, command.operation_id, fingerprint)
            if repeated is not None:
                return repeated
            current = self._current(conn, command.target)
            if command.expected_version != (current.version if current else 0):
                raise_fault("memory.conflict", "object control version changed")
            mode = _transition(current, command.action)
            removed = 0
            if command.action in ("quarantine", "erase"):
                self._clear_projection(conn, command.target)
            elif command.action == "purge":
                removed = self._purge(conn, command.target)
            remaining = self._remaining(conn, command.target)
            if command.action == "purge" and not remaining:
                mode = "erased"
            state = ObjectState(
                target=command.target,
                version=command.expected_version + 1,
                state=mode,
                actor=actor,
                changed_at=now,
                reason=command.reason,
                hint_hash=command.hint_hash,
            )
            receipt = ObjectReceipt(state=state, removed=removed, remaining=remaining)
            self._write(conn, command, fingerprint, receipt)
        return receipt

    def rebuild(self, target: ObjectTarget) -> int:
        """Repair at most 100 missing indexes; never replay business/Fabric effects."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            lock_activity(conn, self.scope)
            state = self._current(conn, target)
            if state is None or state.state != "released":
                raise_fault("memory.conflict", "object must be released before rebuild")
            rows = conn.execute(
                sql.SQL(
                    "SELECT o.identifier,o.sha256 FROM remnexa_activity_originals_v1 o "
                    "WHERE o.tenant_id=%s AND o.namespace_key=%s "
                    "AND o.body->>'producer'=%s AND %s=ANY(o.object_keys) AND {} "
                    "AND NOT EXISTS(SELECT 1 FROM remnexa_activity_projections_v1 p "
                    "WHERE p.tenant_id=o.tenant_id AND p.namespace_key=o.namespace_key "
                    "AND p.identifier=o.identifier) ORDER BY o.ordinal LIMIT 100"
                ).format(sql.SQL(VISIBLE_ORIGINAL)),
                (*self.scope, target.producer, target.object.key),
            ).fetchall()
            return sum(
                project_original(conn, self.scope, row[0], row[1]) for row in rows
            )

    def _repeated(
        self,
        conn: psycopg.Connection,
        operation: str,
        fingerprint: str,
    ) -> ObjectReceipt | None:
        row = conn.execute(
            "SELECT request_hash,body FROM remnexa_activity_controls_v2 WHERE "
            "tenant_id=%s AND namespace_key=%s AND operation_id=%s",
            (*self.scope, operation),
        ).fetchone()
        if row is None:
            return None
        if row[0] != fingerprint:
            raise_fault("memory.conflict", "operation ID reused with changed request")
        return ObjectReceipt.model_validate(row[1]).model_copy(
            update={"duplicate": True}
        )

    def _clear_projection(
        self,
        conn: psycopg.Connection,
        target: ObjectTarget,
    ) -> None:
        conn.execute(
            "DELETE FROM remnexa_activity_projections_v1 p USING "
            "remnexa_activity_originals_v1 o WHERE p.tenant_id=o.tenant_id AND "
            "p.namespace_key=o.namespace_key AND p.identifier=o.identifier AND "
            "o.tenant_id=%s AND o.namespace_key=%s AND o.body->>'producer'=%s "
            "AND %s=ANY(o.object_keys)",
            (*self.scope, target.producer, target.object.key),
        )

    def _remaining(self, conn: psycopg.Connection, target: ObjectTarget) -> bool:
        return (
            conn.execute(
                "SELECT 1 FROM remnexa_activity_originals_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND body->>'producer'=%s "
                "AND %s=ANY(object_keys) LIMIT 1",
                (*self.scope, target.producer, target.object.key),
            ).fetchone()
            is not None
        )

    def _purge(self, conn: psycopg.Connection, target: ObjectTarget) -> int:
        rows = conn.execute(
            "SELECT identifier FROM remnexa_activity_originals_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND body->>'producer'=%s AND %s=ANY(object_keys) "
            "ORDER BY ordinal,identifier LIMIT 100",
            (*self.scope, target.producer, target.object.key),
        ).fetchall()
        identifiers = [row[0] for row in rows]
        args = (*self.scope, identifiers)
        conn.execute(
            "UPDATE remnexa_activity_receipts_v1 SET erased=true WHERE tenant_id=%s "
            "AND namespace_key=%s AND identifier=ANY(%s)",
            args,
        )
        conn.execute(
            "DELETE FROM remnexa_activity_originals_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND identifier=ANY(%s)",
            args,
        )
        conn.execute(
            "DELETE FROM remnexa_activity_projections_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND identifier=ANY(%s)",
            args,
        )
        conn.execute(
            "DELETE FROM remnexa_activity_intents_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND identifier=ANY(%s)",
            args,
        )
        return len(identifiers)

    def _write(
        self,
        conn: psycopg.Connection,
        command: ObjectCommand,
        fingerprint: str,
        receipt: ObjectReceipt,
    ) -> None:
        state = receipt.state
        conn.execute(
            "INSERT INTO remnexa_activity_objects_v2 "
            "VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb) "
            "ON CONFLICT(tenant_id,namespace_key,producer,object_key) DO UPDATE SET "
            "mode=excluded.mode,version=excluded.version,body=excluded.body",
            (
                *self.scope,
                state.target.producer,
                state.target.object.key,
                state.state,
                state.version,
                state.model_dump_json(),
            ),
        )
        conn.execute(
            "INSERT INTO remnexa_activity_controls_v2 VALUES(%s,%s,%s,%s,%s::jsonb)",
            (*self.scope, command.operation_id, fingerprint, receipt.model_dump_json()),
        )


def _transition(current: ObjectState | None, action: str) -> ObjectMode:
    mode = current.state if current else None
    if action == "quarantine" and mode in (None, "released", "quarantined"):
        return "quarantined"
    if action == "release" and mode == "quarantined":
        return "released"
    if action == "erase" and mode in (None, "released", "quarantined"):
        return "erasing"
    if action == "purge" and mode == "erasing":
        return "erasing"
    raise_fault("memory.conflict", "object control transition is not permitted")
