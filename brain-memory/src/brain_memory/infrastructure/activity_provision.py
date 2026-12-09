"""DML-only namespace activation after explicit installation of activity schemas."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_memory.infrastructure import activity_schema, object_control_schema

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

_VERSIONS = [(1, activity_schema.CHECKSUM), (2, object_control_schema.CHECKSUM)]


def verify_runtime(scoped: ScopedPostgres, template: MemoryNamespace) -> None:
    """Require exact installed tables and a runtime unable to alter their schema."""
    activity_schema.ready(scoped, template)
    with scoped.connection(template.scope) as conn:
        _verify_tables(conn)


def _verify_tables(conn: psycopg.Connection) -> None:
    rows = conn.execute(
        "SELECT c.relname, c.relrowsecurity AND c.relforcerowsecurity, "
        "pg_has_role(current_user,c.relowner,'MEMBER') "
        "OR pg_has_role(current_user,n.nspowner,'MEMBER') "
        "OR has_schema_privilege(current_user,n.oid,'CREATE') "
        "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=current_schema() AND c.relkind='r'"
    ).fetchall()
    if {row[0] for row in rows} != set(activity_schema.ALL_TABLES) or any(
        not row[1] or row[2] for row in rows
    ):
        raise_fault("memory.unavailable", "activity requires isolated non-owner schema")


def provision_namespace(
    scoped: ScopedPostgres, template: MemoryNamespace, namespace: MemoryNamespace
) -> None:
    """Copy exact installed migration markers for the same trusted full scope."""
    if template.scope != namespace.scope:
        raise_fault("memory.denied", "namespace provisioning scope mismatch")
    verify_runtime(scoped, template)
    with scoped.connection(namespace.scope) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(75681394022)")
        _verify_tables(conn)
        installed = conn.execute(
            "SELECT version,checksum FROM remnexa_activity_migrations_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s ORDER BY version",
            (template.scope.tenant_id, template.key),
        ).fetchall()
        versions = conn.execute(
            "SELECT version,checksum FROM remnexa_activity_migrations_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s ORDER BY version",
            (namespace.scope.tenant_id, namespace.key),
        ).fetchall()
        if installed != _VERSIONS or versions not in ([], _VERSIONS):
            raise_fault("memory.unavailable", "activity provisioning version mismatch")
        for version, checksum in _VERSIONS:
            conn.execute(
                "INSERT INTO remnexa_activity_migrations_v1 VALUES(%s,%s,%s,%s) "
                "ON CONFLICT DO NOTHING",
                (namespace.scope.tenant_id, namespace.key, version, checksum),
            )
    activity_schema.ready(scoped, namespace)
