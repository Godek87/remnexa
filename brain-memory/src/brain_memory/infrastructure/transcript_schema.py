"""Additive speech schema; original-content schema/checksum remains unchanged."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from psycopg import sql

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

TABLES = (
    "remnexa_speech_schema_v1",
    "remnexa_speech_jobs_v1",
    "remnexa_transcripts_v1",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_speech_schema_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, version integer NOT NULL,
 checksum text NOT NULL, PRIMARY KEY(tenant_id,namespace_key,version));
CREATE TABLE IF NOT EXISTS remnexa_speech_jobs_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 asset_id text NOT NULL, producer text NOT NULL, body jsonb NOT NULL,
 status text NOT NULL, attempts integer NOT NULL DEFAULT 0,
 lease text, lease_until timestamptz,
 PRIMARY KEY(tenant_id,namespace_key,identifier));
CREATE INDEX IF NOT EXISTS remnexa_speech_pending_v1 ON remnexa_speech_jobs_v1
 (tenant_id,namespace_key,status,lease_until);
CREATE TABLE IF NOT EXISTS remnexa_transcripts_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, asset_id text NOT NULL,
 revision integer NOT NULL, request_id text NOT NULL, edit_fingerprint text,
 body jsonb NOT NULL, byte_count integer NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,asset_id,revision),
 UNIQUE(tenant_id,namespace_key,request_id));
"""
CHECKSUM = hashlib.sha256((SCHEMA + repr(TABLES)).encode()).hexdigest()


def install(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Install under a DDL lock with explicit tenant FORCE RLS."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(75681394024)")
        conn.execute(SCHEMA)
        for table in TABLES:
            ident = sql.Identifier(table)
            conn.execute(
                sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(ident)
            )
            conn.execute(
                sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(ident)
            )
            if (
                conn.execute(
                    "SELECT 1 FROM pg_policies WHERE schemaname=current_schema() "
                    "AND tablename=%s AND policyname='speech_tenant'",
                    (table,),
                ).fetchone()
                is None
            ):
                conn.execute(
                    sql.SQL(
                        "CREATE POLICY speech_tenant ON {} USING "
                        "(tenant_id=current_setting('app.tenant_id',true)) WITH CHECK "
                        "(tenant_id=current_setting('app.tenant_id',true))"
                    ).format(ident)
                )
        conn.execute(
            "INSERT INTO remnexa_speech_schema_v1 VALUES(%s,%s,1,%s) "
            "ON CONFLICT DO NOTHING",
            (namespace.scope.tenant_id, namespace.key, CHECKSUM),
        )
    ready(scoped, namespace)


def ready(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Fail closed on schema drift or missing tenant protection."""
    with scoped.connection(namespace.scope) as conn:
        rows = conn.execute(
            "SELECT version,checksum FROM remnexa_speech_schema_v1 "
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
        or len(flags) != len(TABLES)
        or any(not r[0] or not r[1] for r in flags)
    ):
        raise_fault("memory.unavailable", "speech schema or RLS unavailable")


def erase(conn: psycopg.Connection, scope: tuple[str, str], asset_id: str) -> int:
    """Erase all speech derivatives within the original asset's erasure transaction."""
    installed = conn.execute("SELECT to_regclass('remnexa_transcripts_v1')").fetchone()
    if installed is None or installed[0] is None:
        return 0
    count = conn.execute(
        "SELECT coalesce(sum(byte_count),0) FROM remnexa_transcripts_v1 "
        "WHERE tenant_id=%s AND namespace_key=%s AND asset_id=%s",
        (*scope, asset_id),
    ).fetchone()
    for table in ("remnexa_transcripts_v1", "remnexa_speech_jobs_v1"):
        conn.execute(
            sql.SQL(
                "DELETE FROM {} WHERE tenant_id=%s AND namespace_key=%s AND asset_id=%s"
            ).format(sql.Identifier(table)),
            (*scope, asset_id),
        )
    conn.execute(
        "DELETE FROM remnexa_content_intents_v1 WHERE tenant_id=%s "
        "AND namespace_key=%s AND kind='transcript' AND identifier=%s",
        (*scope, asset_id),
    )
    return int(count[0]) if count else 0
