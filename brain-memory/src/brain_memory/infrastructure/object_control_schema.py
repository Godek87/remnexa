"""Activity migration 2: add object restrictions without changing v1 identity."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from psycopg import sql

if TYPE_CHECKING:
    import psycopg

TABLES = ("remnexa_activity_objects_v2", "remnexa_activity_controls_v2")
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_activity_objects_v2 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, producer text NOT NULL,
 object_key text NOT NULL, mode text NOT NULL
 CHECK(mode IN ('quarantined','released','erasing','erased')),
 version bigint NOT NULL CHECK(version>0),
 body jsonb NOT NULL CHECK(octet_length(body::text)<4096),
 PRIMARY KEY(tenant_id,namespace_key,producer,object_key)
);
CREATE TABLE IF NOT EXISTS remnexa_activity_controls_v2 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, operation_id text NOT NULL,
 request_hash text NOT NULL,
 body jsonb NOT NULL CHECK(octet_length(body::text)<8192),
 PRIMARY KEY(tenant_id,namespace_key,operation_id)
);
"""
CHECKSUM = hashlib.sha256((SCHEMA + repr(TABLES)).encode()).hexdigest()


def install(conn: psycopg.Connection, scope: tuple[str, str]) -> None:
    """Install inside the existing explicit activity DDL transaction and lock."""
    conn.execute(SCHEMA)
    for table in TABLES:
        ident = sql.Identifier(table)
        conn.execute(sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(ident))
        conn.execute(sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(ident))
        if (
            conn.execute(
                "SELECT 1 FROM pg_policies WHERE schemaname=current_schema() AND "
                "tablename=%s AND policyname='activity_tenant'",
                (table,),
            ).fetchone()
            is None
        ):
            conn.execute(
                sql.SQL(
                    "CREATE POLICY activity_tenant ON {} USING "
                    "(tenant_id=current_setting('app.tenant_id',true)) WITH CHECK "
                    "(tenant_id=current_setting('app.tenant_id',true))"
                ).format(ident)
            )
    conn.execute(
        "INSERT INTO remnexa_activity_migrations_v1 VALUES(%s,%s,2,%s) "
        "ON CONFLICT DO NOTHING",
        (*scope, CHECKSUM),
    )
