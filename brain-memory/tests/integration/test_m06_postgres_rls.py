from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

from brain_memory.domain.models import MemoryNamespace
from tests.support import Harness

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.infrastructure.postgres import PostgresMemoryStore

pytestmark = pytest.mark.integration


def test_m06_postgres_rls(tmp_path: Path, pg_store: PostgresMemoryStore) -> None:
    a = Harness(tmp_path / "a", pg_store, tenant=f"memory-it-{uuid4().hex}")
    b = Harness(tmp_path / "b", pg_store, tenant=f"memory-it-{uuid4().hex}")
    pg_store.initialize(a.namespace)
    scoped = ScopedPostgres("postgresql://brain_app@localhost:5432/fabric")
    try:
        a.capture(a.draft("same-id"))
        b.capture(b.draft("same-id", content="private other tenant"))
        with scoped.connection(a.namespace.scope) as conn:
            rows = conn.execute(
                "SELECT tenant_id FROM brain_memory_state_v1"
            ).fetchall()
            assert {row[0] for row in rows} == {a.namespace.scope.tenant_id}
            flags = conn.execute(
                "SELECT relrowsecurity,relforcerowsecurity FROM pg_class "
                "WHERE oid='brain_memory_state_v1'::regclass"
            ).fetchone()
            assert flags == (True, True)
        with (
            pytest.raises(psycopg.errors.InsufficientPrivilege),
            scoped.connection(a.namespace.scope) as conn,
        ):
            conn.execute(
                "INSERT INTO brain_memory_state_v1 VALUES (%s,%s,0,'{}')",
                (b.namespace.scope.tenant_id, "attempt"),
            )
        other = MemoryNamespace(
            scope=TenantScope(tenant_id=a.namespace.scope.tenant_id, domain_id="other"),
            owner="alice",
            workspace="work",
        )
        assert not pg_store.load(other).records
        assert a.recall() == ("same-id",)
        assert pg_store.load(a.namespace).records[0].draft.content == "Location A"
    finally:
        for h in (a, b):
            with scoped.connection(h.namespace.scope) as conn:
                conn.execute(
                    "DELETE FROM brain_memory_state_v1 WHERE namespace_key=%s",
                    (h.namespace.key,),
                )
