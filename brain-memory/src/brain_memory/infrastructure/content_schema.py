"""Additive original-content migration; existing journal/activity schemas survive."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from psycopg import sql

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

TABLES = (
    "remnexa_content_schema_v1",
    "remnexa_content_budget_v1",
    "remnexa_assets_v1",
    "remnexa_asset_chunks_v1",
    "remnexa_text_parts_v1",
    "remnexa_messages_v1",
    "remnexa_message_revisions_v1",
    "remnexa_message_assets_v1",
    "remnexa_content_intents_v1",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_content_schema_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, version integer NOT NULL,
 checksum text NOT NULL, PRIMARY KEY(tenant_id,namespace_key,version));
CREATE TABLE IF NOT EXISTS remnexa_content_budget_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, reserved bigint NOT NULL
DEFAULT 0 CHECK(reserved>=0),
 PRIMARY KEY(tenant_id,namespace_key));
CREATE TABLE IF NOT EXISTS remnexa_assets_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 producer text NOT NULL, fingerprint text NOT NULL, object_keys text[] NOT NULL,
 manifest jsonb, state text NOT NULL CHECK(state IN ('uploading','ready','erased')),
 recorded_at timestamptz NOT NULL, PRIMARY KEY(tenant_id,namespace_key,identifier));
CREATE TABLE IF NOT EXISTS remnexa_asset_chunks_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 part_index integer NOT NULL CHECK(part_index>=0 AND part_index<4096),
 data bytea NOT NULL CHECK(octet_length(data)>0 AND octet_length(data)<=65536),
 sha256 text NOT NULL, PRIMARY KEY(tenant_id,namespace_key,identifier,part_index));
CREATE TABLE IF NOT EXISTS remnexa_text_parts_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 part_index integer NOT NULL, start_offset bigint NOT NULL, end_offset bigint NOT NULL,
 body jsonb NOT NULL, PRIMARY KEY(tenant_id,namespace_key,identifier,part_index));
CREATE INDEX IF NOT EXISTS remnexa_text_interval_v1 ON remnexa_text_parts_v1
 (tenant_id,namespace_key,identifier,start_offset);
CREATE TABLE IF NOT EXISTS remnexa_messages_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 producer text NOT NULL, object_keys text[] NOT NULL, latest integer NOT NULL,
 erased boolean NOT NULL DEFAULT false, PRIMARY
KEY(tenant_id,namespace_key,identifier));
CREATE TABLE IF NOT EXISTS remnexa_message_revisions_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 revision integer NOT NULL, fingerprint text NOT NULL, body jsonb NOT NULL, byte_count
 integer NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,identifier,revision));
CREATE TABLE IF NOT EXISTS remnexa_message_assets_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 asset_id text NOT NULL, PRIMARY KEY(tenant_id,namespace_key,identifier,asset_id));
CREATE INDEX IF NOT EXISTS remnexa_message_asset_dependency_v1 ON
remnexa_message_assets_v1
 (tenant_id,namespace_key,asset_id);
CREATE TABLE IF NOT EXISTS remnexa_content_intents_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, event_id text NOT NULL,
 kind text NOT NULL, identifier text NOT NULL, published boolean NOT NULL DEFAULT false,
 body jsonb NOT NULL, PRIMARY KEY(tenant_id,namespace_key,event_id));
CREATE INDEX IF NOT EXISTS remnexa_content_pending_v1 ON remnexa_content_intents_v1
 (tenant_id,namespace_key,event_id) WHERE NOT published;
"""
CHECKSUM = hashlib.sha256((SCHEMA + repr(TABLES)).encode()).hexdigest()


def install(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Apply the explicit migration once under an advisory DDL lock."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(75681394023)")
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
                    (
                        "SELECT 1 FROM pg_policies WHERE "
                        "schemaname=current_schema() AND tablename=%s AND "
                        "policyname='content_tenant'"
                    ),
                    (table,),
                ).fetchone()
                is None
            ):
                conn.execute(
                    sql.SQL(
                        "CREATE POLICY content_tenant ON {} USING "
                        "(tenant_id=current_setting('app.tenant_id',true)) "
                        "WITH CHECK "
                        "(tenant_id=current_setting('app.tenant_id',true))"
                    ).format(ident)
                )
        conn.execute(
            (
                "INSERT INTO remnexa_content_schema_v1 VALUES(%s,%s,1,%s) ON "
                "CONFLICT DO NOTHING"
            ),
            (namespace.scope.tenant_id, namespace.key, CHECKSUM),
        )
    ready(scoped, namespace)


def ready(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Fail closed on migration checksum/version or missing FORCE RLS."""
    with scoped.connection(namespace.scope) as conn:
        versions = conn.execute(
            (
                "SELECT version,checksum FROM remnexa_content_schema_v1 WHERE "
                "tenant_id=%s AND namespace_key=%s ORDER BY version"
            ),
            (namespace.scope.tenant_id, namespace.key),
        ).fetchall()
        flags = conn.execute(
            (
                "SELECT relrowsecurity,relforcerowsecurity FROM pg_class "
                "WHERE relnamespace=current_schema()::regnamespace AND "
                "relname=ANY(%s)"
            ),
            (list(TABLES),),
        ).fetchall()
    if (
        versions != [(1, CHECKSUM)]
        or len(flags) != len(TABLES)
        or any(not r[0] or not r[1] for r in flags)
    ):
        raise_fault("memory.unavailable", "content schema or RLS unavailable")
