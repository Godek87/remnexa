"""Аддитивная миграция activity v1, явная версия и FORCE RLS."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from psycopg import sql

from brain_memory.infrastructure import object_control_schema

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

TABLES = (
    "remnexa_activity_migrations_v1",
    "remnexa_activity_clock_v1",
    "remnexa_activity_originals_v1",
    "remnexa_activity_receipts_v1",
    "remnexa_activity_intents_v1",
    "remnexa_activity_projections_v1",
    "remnexa_activity_identities_v1",
    "remnexa_activity_cursors_v1",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_activity_migrations_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 version integer NOT NULL, checksum text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,version)
);
CREATE TABLE IF NOT EXISTS remnexa_activity_clock_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, ordinal bigint NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key)
);
CREATE TABLE IF NOT EXISTS remnexa_activity_receipts_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 producer text NOT NULL, external_id text NOT NULL, fingerprint text NOT NULL,
 identifier text NOT NULL, ordinal bigint NOT NULL, stream text NOT NULL,
 sequence bigint NOT NULL, first_sequence bigint NOT NULL,
 erased boolean NOT NULL DEFAULT false,
 PRIMARY KEY(tenant_id,namespace_key,producer,external_id),
 UNIQUE(tenant_id,namespace_key,identifier),
 UNIQUE(tenant_id,namespace_key,producer,stream,sequence)
);
CREATE TABLE IF NOT EXISTS remnexa_activity_originals_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 ordinal bigint NOT NULL, person_id text, object_keys text[] NOT NULL,
 occurred_at timestamptz NOT NULL, observed_at timestamptz NOT NULL,
 body jsonb NOT NULL CHECK(octet_length(body::text)<=32768), sha256 text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,identifier)
);
CREATE INDEX IF NOT EXISTS remnexa_activity_timeline_v1
 ON remnexa_activity_originals_v1(tenant_id,namespace_key,occurred_at,identifier);
CREATE INDEX IF NOT EXISTS remnexa_activity_person_v1
 ON remnexa_activity_originals_v1
 (tenant_id,namespace_key,person_id,occurred_at,identifier);
CREATE INDEX IF NOT EXISTS remnexa_activity_objects_v1
 ON remnexa_activity_originals_v1 USING gin(object_keys);
CREATE TABLE IF NOT EXISTS remnexa_activity_intents_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 ordinal bigint NOT NULL, published boolean NOT NULL DEFAULT false, body jsonb NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,identifier)
);
CREATE INDEX IF NOT EXISTS remnexa_activity_outbox_v1
 ON remnexa_activity_intents_v1(tenant_id,namespace_key,ordinal) WHERE NOT published;
CREATE TABLE IF NOT EXISTS remnexa_activity_projections_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, identifier text NOT NULL,
 source_hash text NOT NULL, event_type text NOT NULL, projected_at timestamptz NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,identifier)
);
CREATE TABLE IF NOT EXISTS remnexa_activity_identities_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, producer text NOT NULL,
 account_id text NOT NULL, version integer NOT NULL, body jsonb NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,producer,account_id,version)
);
CREATE TABLE IF NOT EXISTS remnexa_activity_cursors_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, token text NOT NULL,
 expires_at timestamptz NOT NULL, body jsonb NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,token)
);
CREATE INDEX IF NOT EXISTS remnexa_activity_cursor_expiry_v1
 ON remnexa_activity_cursors_v1(tenant_id,namespace_key,expires_at);
"""
CHECKSUM = hashlib.sha256((SCHEMA + repr(TABLES)).encode()).hexdigest()
ALL_TABLES = TABLES + object_control_schema.TABLES


def install(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Выполняет DDL явно; несовместимая версия не открывает listener."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(75681394022)")
        conn.execute(SCHEMA)
        versions = conn.execute(
            "SELECT version,checksum FROM remnexa_activity_migrations_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s ORDER BY version",
            (namespace.scope.tenant_id, namespace.key),
        ).fetchall()
        if versions not in (
            [],
            [(1, CHECKSUM)],
            [(1, CHECKSUM), (2, object_control_schema.CHECKSUM)],
        ):
            raise_fault("memory.unavailable", "activity migration mismatch")
        for table in TABLES:
            ident = sql.Identifier(table)
            conn.execute(
                sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(ident)
            )
            conn.execute(
                sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(ident)
            )
            existing = conn.execute(
                "SELECT 1 FROM pg_policies WHERE schemaname=current_schema() "
                "AND tablename=%s AND policyname='activity_tenant'",
                (table,),
            ).fetchone()
            if existing is None:
                conn.execute(
                    sql.SQL(
                        "CREATE POLICY activity_tenant ON {} USING "
                        "(tenant_id=current_setting('app.tenant_id',true)) WITH CHECK "
                        "(tenant_id=current_setting('app.tenant_id',true))"
                    ).format(ident)
                )
        conn.execute(
            "INSERT INTO remnexa_activity_migrations_v1 VALUES(%s,%s,1,%s) "
            "ON CONFLICT DO NOTHING",
            (namespace.scope.tenant_id, namespace.key, CHECKSUM),
        )
        object_control_schema.install(conn, (namespace.scope.tenant_id, namespace.key))
    ready(scoped, namespace)


def ready(scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
    """Проверяет версию и RLS всех таблиц перед доступом к activity."""
    scoped.verify_role_discipline()
    with scoped.connection(namespace.scope) as conn:
        versions = conn.execute(
            "SELECT version,checksum FROM remnexa_activity_migrations_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s ORDER BY version",
            (namespace.scope.tenant_id, namespace.key),
        ).fetchall()
        if versions != [(1, CHECKSUM), (2, object_control_schema.CHECKSUM)]:
            raise_fault("memory.unavailable", "activity migration mismatch")
        flags = conn.execute(
            "SELECT relrowsecurity,relforcerowsecurity FROM pg_class "
            "WHERE relnamespace=current_schema()::regnamespace AND relname=ANY(%s)",
            (list(ALL_TABLES),),
        ).fetchall()
        if len(flags) != len(ALL_TABLES) or any(
            not row[0] or not row[1] for row in flags
        ):
            raise_fault("memory.unavailable", "activity RLS unavailable")
