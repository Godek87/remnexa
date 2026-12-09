"""Optional notification schema, independent of installed activity/checkpoint v1."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from psycopg import sql

from brain_memory.domain.connectors import ConnectorError

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

TABLES = (
    "remnexa_notification_schema_v1",
    "remnexa_notification_bindings_v1",
    "remnexa_notification_hints_v1",
    "remnexa_notification_deliveries_v1",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_notification_schema_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 version integer NOT NULL, checksum text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,version)
);
CREATE TABLE IF NOT EXISTS remnexa_notification_bindings_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 config_hash text NOT NULL, PRIMARY KEY(tenant_id,namespace_key,identifier)
);
CREATE TABLE IF NOT EXISTS remnexa_notification_hints_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 body_hash text NOT NULL, body jsonb NOT NULL CHECK(octet_length(body::text)<2048),
 PRIMARY KEY(tenant_id,namespace_key,identifier,body_hash)
);
CREATE TABLE IF NOT EXISTS remnexa_notification_deliveries_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 delivery_id text NOT NULL, body_hash text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,identifier,delivery_id)
);
"""
CHECKSUM = hashlib.sha256((SCHEMA + repr(TABLES)).encode()).hexdigest()


def install(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Explicit operator migration enables and forces tenant RLS on all tables."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(75681394026)")
        conn.execute(SCHEMA)
        for table in TABLES:
            ident = sql.Identifier(table)
            conn.execute(
                sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(ident)
            )
            conn.execute(
                sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(ident)
            )
            found = conn.execute(
                "SELECT 1 FROM pg_policies WHERE schemaname=current_schema() "
                "AND tablename=%s AND policyname='notification_tenant'",
                (table,),
            ).fetchone()
            if found is None:
                conn.execute(
                    sql.SQL(
                        "CREATE POLICY notification_tenant ON {} USING "
                        "(tenant_id=current_setting('app.tenant_id',true)) WITH CHECK "
                        "(tenant_id=current_setting('app.tenant_id',true))"
                    ).format(ident)
                )
        conn.execute(
            "INSERT INTO remnexa_notification_schema_v1 VALUES(%s,%s,1,%s) "
            "ON CONFLICT DO NOTHING",
            (namespace.scope.tenant_id, namespace.key, CHECKSUM),
        )
    ready(scoped, namespace)


def ready(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Fail closed on uninitialized namespace, schema drift or weakened RLS."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        rows = conn.execute(
            "SELECT version,checksum FROM remnexa_notification_schema_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s ORDER BY version",
            (namespace.scope.tenant_id, namespace.key),
        ).fetchall()
        flags = conn.execute(
            "SELECT relrowsecurity,relforcerowsecurity FROM pg_class "
            "WHERE relnamespace=current_schema()::regnamespace AND relname=ANY(%s)",
            (list(TABLES),),
        ).fetchall()
    if (
        rows != [(1, CHECKSUM)]
        or len(flags) != 4
        or any(not row[0] or not row[1] for row in flags)
    ):
        raise ConnectorError("unavailable")
