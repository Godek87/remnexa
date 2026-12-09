"""Scoped PostgreSQL cursor, bounded leases and configuration fencing."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from psycopg.types.json import Jsonb

from brain_memory.domain.connectors import (
    ConnectorCheckpoint,
    ConnectorError,
    ConnectorLease,
    ConnectorPage,
    GitHubSource,
)
from brain_memory.infrastructure.connector_schema import ready

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace


class PostgresConnectorProgress:
    """Checkpoint contains no provider token, raw event or person information."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Bind the trusted tenant and exact namespace at composition time."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def read(self, source: GitHubSource) -> ConnectorCheckpoint:
        """Return only a matching configured source in this namespace."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            return self._read(conn, source.identifier, source.fingerprint)

    def _read(
        self, conn: psycopg.Connection, identifier: str, fingerprint: str
    ) -> ConnectorCheckpoint:
        row = conn.execute(
            "SELECT config_hash,body FROM remnexa_connector_progress_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s FOR UPDATE",
            (*self.scope, identifier),
        ).fetchone()
        if row is None:
            return ConnectorCheckpoint()
        if row[0] != fingerprint:
            raise ConnectorError("conflict")
        return ConnectorCheckpoint.model_validate(row[1])

    def _write(
        self, conn: psycopg.Connection, identifier: str, state: ConnectorCheckpoint
    ) -> None:
        conn.execute(
            "UPDATE remnexa_connector_progress_v1 SET body=%s "
            "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s",
            (Jsonb(state.model_dump(mode="json")), *self.scope, identifier),
        )

    def claim(self, source: GitHubSource, now: datetime) -> ConnectorLease:
        """Serialize one connector claim; no transaction is held during network IO."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
                ("connector:" + self.ns.key,),
            )
            count = conn.execute(
                "SELECT count(*) FROM remnexa_connector_progress_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s",
                self.scope,
            ).fetchone()
            existing = conn.execute(
                "SELECT 1 FROM remnexa_connector_progress_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s",
                (*self.scope, source.identifier),
            ).fetchone()
            if existing is None and count is not None and count[0] >= 100:
                raise ConnectorError("unavailable")
            conn.execute(
                "INSERT INTO remnexa_connector_progress_v1 VALUES(%s,%s,%s,%s,%s) "
                "ON CONFLICT DO NOTHING",
                (
                    *self.scope,
                    source.identifier,
                    source.fingerprint,
                    Jsonb(ConnectorCheckpoint().model_dump(mode="json")),
                ),
            )
            state = self._read(conn, source.identifier, source.fingerprint)
            if (state.lease_until and state.lease_until > now) or (
                state.retry_at and state.retry_at > now
            ):
                raise ConnectorError("busy")
            lease = ConnectorLease(
                identifier=source.identifier,
                fingerprint=source.fingerprint,
                token=uuid4().hex,
                page=state.page,
            )
            state = ConnectorCheckpoint.model_validate(
                {
                    **state.model_dump(),
                    "lease": lease.token,
                    "lease_until": now + timedelta(seconds=120),
                    "heartbeat": now,
                }
            )
            self._write(conn, source.identifier, state)
            return lease

    def _current(
        self, conn: psycopg.Connection, lease: ConnectorLease, now: datetime
    ) -> ConnectorCheckpoint:
        state = self._read(conn, lease.identifier, lease.fingerprint)
        if (
            state.lease != lease.token
            or not state.lease_until
            or state.lease_until <= now
        ):
            raise ConnectorError("conflict")
        return state

    def complete(
        self,
        lease: ConnectorLease,
        page: ConnectorPage,
        accepted: int,
        duplicates: int,
        now: datetime,
    ) -> ConnectorCheckpoint:
        """Stale leases cannot move the durable cursor after another claim."""
        with self.scoped.connection(self.ns.scope) as conn:
            state = self._current(conn, lease, now)
            updated = ConnectorCheckpoint.model_validate(
                {
                    **state.model_dump(),
                    "page": page.next_page or 1,
                    "passes": state.passes + int(page.next_page is None),
                    "accepted": state.accepted + accepted,
                    "duplicates": state.duplicates + duplicates,
                    "lease": None,
                    "lease_until": None,
                    "retry_at": now + timedelta(seconds=60)
                    if page.next_page is None
                    else None,
                    "heartbeat": now,
                    "error": None,
                    "scan_limited": page.scan_limited,
                }
            )
            self._write(conn, lease.identifier, updated)
            return updated

    def fail(
        self, lease: ConnectorLease, error: ConnectorError, now: datetime
    ) -> ConnectorCheckpoint:
        """Keep a failed page; failure does not acknowledge rejected originals."""
        with self.scoped.connection(self.ns.scope) as conn:
            state = self._current(conn, lease, now)
            updated = ConnectorCheckpoint.model_validate(
                {
                    **state.model_dump(),
                    "lease": None,
                    "lease_until": None,
                    "heartbeat": now,
                    "error": error.code,
                    "retry_at": now + timedelta(seconds=error.retry_seconds),
                }
            )
            self._write(conn, lease.identifier, updated)
            return updated
