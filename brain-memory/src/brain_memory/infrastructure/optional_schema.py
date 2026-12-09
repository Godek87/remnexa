"""Shared installer for optional additive schemas with FORCE RLS and a checksum."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from psycopg import sql

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace


class SchemaUnavailableError(Exception):
    """Optional schema is missing, outdated or not tenant-protected."""


class OptionalSchema:
    """Tables whose first entry is the per-namespace version/checksum table."""

    def __init__(
        self, *, name: str, ddl: str, tables: tuple[str, ...], lock: int
    ) -> None:
        """Describe the schema; ``tables[0]`` must hold (version, checksum)."""
        self.name, self.ddl, self.tables, self.lock = name, ddl, tables, lock
        self.checksum = hashlib.sha256((ddl + repr(tables)).encode()).hexdigest()

    def install(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Only an explicit operator command installs an optional schema."""
        scoped.verify_role_discipline()
        policy_name = f"{self.name}_tenant"
        with scoped.connection(namespace.scope) as conn:
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (self.lock,))
            conn.execute(self.ddl)
            for table in self.tables:
                ident = sql.Identifier(table)
                conn.execute(
                    sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(ident)
                )
                conn.execute(
                    sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(ident)
                )
                exists = conn.execute(
                    "SELECT 1 FROM pg_policies WHERE schemaname=current_schema() "
                    "AND tablename=%s AND policyname=%s",
                    (table, policy_name),
                ).fetchone()
                if exists is None:
                    conn.execute(
                        sql.SQL(
                            "CREATE POLICY {} ON {} USING "
                            "(tenant_id=current_setting('app.tenant_id',true)) "
                            "WITH CHECK "
                            "(tenant_id=current_setting('app.tenant_id',true))"
                        ).format(sql.Identifier(policy_name), ident)
                    )
            conn.execute(
                sql.SQL(
                    "INSERT INTO {} VALUES(%s,%s,1,%s) ON CONFLICT DO NOTHING"
                ).format(sql.Identifier(self.tables[0])),
                (namespace.scope.tenant_id, namespace.key, self.checksum),
            )
        self.ready(scoped, namespace)

    def ready(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Schema and tenant protection must be current before any access."""
        scoped.verify_role_discipline()
        with scoped.connection(namespace.scope) as conn:
            rows = conn.execute(
                sql.SQL(
                    "SELECT version,checksum FROM {} "
                    "WHERE tenant_id=%s AND namespace_key=%s ORDER BY version"
                ).format(sql.Identifier(self.tables[0])),
                (namespace.scope.tenant_id, namespace.key),
            ).fetchall()
            flags = conn.execute(
                "SELECT relrowsecurity,relforcerowsecurity FROM pg_class "
                "WHERE relnamespace=current_schema()::regnamespace "
                "AND relname=ANY(%s)",
                (list(self.tables),),
            ).fetchall()
        if (
            rows != [(1, self.checksum)]
            or len(flags) != len(self.tables)
            or any(not row[0] or not row[1] for row in flags)
        ):
            msg = f"{self.name} storage unavailable"
            raise SchemaUnavailableError(msg)
