from uuid import uuid4

import psycopg
import pytest
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from psycopg import sql

from brain_memory.application.claim_extraction import ClaimExtractor, extract_document
from brain_memory.domain.models import MemoryNamespace
from brain_memory.infrastructure.claim_schema import TABLES, install
from brain_memory.infrastructure.claim_store import PostgresClaimStore
from tests.unit.test_claim_extraction import FakeModel, doc

pytestmark = pytest.mark.integration
DSN = "postgresql://brain_app@localhost:5432/fabric"


def namespace() -> MemoryNamespace:
    scope = TenantScope(tenant_id=f"claims-it-{uuid4().hex}", domain_id="memory")
    return MemoryNamespace(scope=scope, owner="alice", workspace="work")


def wipe(*spaces: MemoryNamespace) -> None:
    with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
        for ns in spaces:
            for table in reversed(TABLES):
                admin.execute(
                    sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                        sql.Identifier(table)
                    ),
                    (ns.scope.tenant_id,),
                )


def test_claims_persist_reuse_isolate_and_forget() -> None:
    with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
        admin.execute("GRANT USAGE, CREATE ON SCHEMA public TO brain_app")
    scoped = ScopedPostgres(DSN)
    a, b = namespace(), namespace()
    install(scoped, a)
    install(scoped, b)
    store_a, store_b = PostgresClaimStore(scoped, a), PostgresClaimStore(scoped, b)
    try:
        first = FakeModel()
        report, claims = extract_document(
            ClaimExtractor(first),
            store_a,
            "contract",
            doc("Payment is due in 30 days."),
        )
        assert report.model_calls == 6
        assert [c.text for c in store_a.claims("contract")] == [c.text for c in claims]
        assert claims[1].text == "Payment is due in 30 days."

        edited = FakeModel()
        report, claims = extract_document(
            ClaimExtractor(edited),
            store_a,
            "contract",
            doc("Payment is due in 45 days."),
        )
        assert edited.calls == ["select:Payment is d", "claimify:Payment is d"]
        assert report.reused_chunks == len(report.chunks) - 1
        markdown = doc("Payment is due in 45 days.")
        start, end = claims[1].spans[0]
        assert markdown[start:end] == "Payment is due in 45 days"

        other = FakeModel()
        extract_document(
            ClaimExtractor(other),
            store_b,
            "contract",
            doc("Payment is due in 45 days."),
        )
        assert len(other.calls) == 6  # tenant B never sees tenant A's cache
        assert not PostgresClaimStore(scoped, a).claims("missing")

        assert store_a.forget("contract") == 3
        assert not store_a.claims("contract")
        assert not store_a.lookup(ClaimExtractor(FakeModel()).input_hashes(markdown))
        assert len(store_b.claims("contract")) == 3
    finally:
        wipe(a, b)
