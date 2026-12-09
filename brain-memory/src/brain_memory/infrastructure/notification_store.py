"""Durable scoped hint/delivery deduplication; no activity mutation or erasure."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_memory.domain.connectors import ConnectorError
from brain_memory.domain.notifications import (
    HintReceipt,
    InboxStatus,
    ReconciliationHint,
)
from brain_memory.infrastructure.notification_schema import ready

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.connectors import GitHubSource
    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.domain.notifications import WebhookConfig

MAX_DELIVERIES = 10_000


class PostgresNotificationInbox:
    """At most 10,000 durable delivery IDs per namespace; never evict replay hashes."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Bind immutable namespace through the existing scoped connection port."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def _bind(
        self,
        conn: psycopg.Connection,
        source: GitHubSource,
        config: WebhookConfig,
    ) -> None:
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
            ("notification:" + self.ns.key,),
        )
        fingerprint = hashlib.sha256(
            (source.fingerprint + ":" + config.secret_ref).encode()
        ).hexdigest()
        row = conn.execute(
            "SELECT config_hash FROM remnexa_notification_bindings_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s",
            (*self.scope, source.identifier),
        ).fetchone()
        if row and row[0] != fingerprint:
            raise ConnectorError("conflict")
        if row is None:
            count = conn.execute(
                "SELECT count(*) FROM remnexa_notification_bindings_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s",
                self.scope,
            ).fetchone()
            if count is None or count[0] >= 100:
                raise ConnectorError("unavailable")
            conn.execute(
                "INSERT INTO remnexa_notification_bindings_v1 VALUES(%s,%s,%s,%s)",
                (*self.scope, source.identifier, fingerprint),
            )

    def append(
        self,
        source: GitHubSource,
        config: WebhookConfig,
        delivery: str,
        hint: ReconciliationHint,
    ) -> HintReceipt:
        """One transaction binds config, delivery headers and minimal hint."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            self._bind(conn, source, config)
            self._delivery(conn, source.identifier, delivery, hint.body_hash)
            row = conn.execute(
                "SELECT body FROM remnexa_notification_hints_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s AND body_hash=%s",
                (*self.scope, source.identifier, hint.body_hash),
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO remnexa_notification_hints_v1 "
                    "VALUES(%s,%s,%s,%s,%s::jsonb)",
                    (
                        *self.scope,
                        source.identifier,
                        hint.body_hash,
                        hint.model_dump_json(),
                    ),
                )
            else:
                hint = ReconciliationHint.model_validate(row[0])
        return HintReceipt(
            hint=hint,
            duplicate=row is not None,
            status=(
                "deletion_review_required"
                if hint.action == "deleted"
                else "pending_reconciliation"
            ),
        )

    def _delivery(
        self,
        conn: psycopg.Connection,
        identifier: str,
        delivery: str,
        digest: str,
    ) -> None:
        row = conn.execute(
            "SELECT body_hash FROM remnexa_notification_deliveries_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s "
            "AND delivery_id=%s",
            (*self.scope, identifier, delivery),
        ).fetchone()
        if row is not None:
            if row[0] != digest:
                raise ConnectorError("conflict")
            return
        count = conn.execute(
            "SELECT count(*) FROM remnexa_notification_deliveries_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s",
            self.scope,
        ).fetchone()
        if count is None or count[0] >= MAX_DELIVERIES:
            raise ConnectorError("unavailable")
        conn.execute(
            "INSERT INTO remnexa_notification_deliveries_v1 VALUES(%s,%s,%s,%s,%s)",
            (*self.scope, identifier, delivery, digest),
        )

    def status(self, source: GitHubSource, config: WebhookConfig) -> InboxStatus:
        """Count retained hints; intake never reports reconciliation complete."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            self._bind(conn, source, config)
            counts = conn.execute(
                "SELECT count(*) FILTER(WHERE body->>'action' != 'deleted'), "
                "count(*) FILTER(WHERE body->>'action' = 'deleted') FROM "
                "remnexa_notification_hints_v1 WHERE tenant_id=%s AND namespace_key=%s "
                "AND identifier=%s",
                (*self.scope, source.identifier),
            ).fetchone()
            deliveries = conn.execute(
                "SELECT count(*) FROM remnexa_notification_deliveries_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s",
                (*self.scope, source.identifier),
            ).fetchone()
        if counts is None or deliveries is None:
            raise ConnectorError("unavailable")
        return InboxStatus(
            pending_reconciliation=counts[0],
            deletion_review_required=counts[1],
            delivery_headers=deliveries[0],
        )
