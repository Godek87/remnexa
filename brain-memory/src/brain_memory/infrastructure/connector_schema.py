"""Optional additive connector checkpoints, explicitly initialized with FORCE RLS."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from psycopg import sql

from brain_memory.domain.connectors import ConnectorError

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

TABLES = ("remnexa_connector_schema_v1", "remnexa_connector_progress_v1")
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_connector_schema_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 version integer NOT NULL, checksum text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,version)
);
CREATE TABLE IF NOT EXISTS remnexa_connector_progress_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 config_hash text NOT NULL, body jsonb NOT NULL CHECK(octet_length(body::text)<8192),
 PRIMARY KEY(tenant_id,namespace_key,identifier)
);
"""
CHECKSUM = hashlib.sha256((SCHEMA + repr(TABLES)).encode()).hexdigest()


def install(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Only an explicit operator command installs the optional checkpoint schema."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(75681394025)")
        conn.execute(SCHEMA)
        for table in TABLES:
            ident = sql.Identifier(table)
            conn.execute(
                sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(ident)
            )
            conn.execute(
                sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(ident)
            )
            policy = conn.execute(
                "SELECT 1 FROM pg_policies WHERE schemaname=current_schema() "
                "AND tablename=%s AND policyname='connector_tenant'",
                (table,),
            ).fetchone()
            if policy is None:
                conn.execute(
                    sql.SQL(
                        "CREATE POLICY connector_tenant ON {} USING "
                        "(tenant_id=current_setting('app.tenant_id',true)) WITH CHECK "
                        "(tenant_id=current_setting('app.tenant_id',true))"
                    ).format(ident)
                )
        conn.execute(
            "INSERT INTO remnexa_connector_schema_v1 VALUES(%s,%s,1,%s) "
            "ON CONFLICT DO NOTHING",
            (namespace.scope.tenant_id, namespace.key, CHECKSUM),
        )
    ready(scoped, namespace)


def ready(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Schema and tenant protection must be current before checkpoint access."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        rows = conn.execute(
            "SELECT version,checksum FROM remnexa_connector_schema_v1 "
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
        or len(flags) != 2
        or any(not row[0] or not row[1] for row in flags)
    ):
        raise ConnectorError("unavailable")
