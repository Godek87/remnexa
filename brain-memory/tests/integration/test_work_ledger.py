from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from psycopg import sql

from brain_memory.application.claim_extraction import ClaimExtractor
from brain_memory.application.work import ClaimExtractionWork, run_once
from brain_memory.domain.models import MemoryNamespace
from brain_memory.domain.work import (
    CLAIM_WORK,
    WorkError,
    WorkItem,
    WorkLease,
    WorkPolicy,
)
from brain_memory.infrastructure import claim_schema, work_store
from brain_memory.infrastructure.asset_text import PostgresAssetText
from brain_memory.infrastructure.claim_store import PostgresClaimStore
from brain_memory.infrastructure.work_store import PostgresWorkLedger
from tests.content_support import ContentCustomer, complete
from tests.unit.test_claim_extraction import FakeModel, doc

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

pytestmark = pytest.mark.integration
ADMIN = "postgresql://localhost:5432/fabric"
FAST = WorkPolicy(max_attempts=2, base_backoff_seconds=0)
type Space = tuple[ScopedPostgres, MemoryNamespace]


def got(item: WorkItem | None) -> WorkItem:
    assert item is not None
    return item


@pytest.fixture
def ns() -> Iterator[Space]:
    with psycopg.connect(ADMIN) as admin:
        admin.execute("GRANT USAGE, CREATE ON SCHEMA public TO brain_app")
    scoped = ScopedPostgres("postgresql://brain_app@localhost:5432/fabric")
    scope = TenantScope(tenant_id=f"work-it-{uuid4().hex}", domain_id="memory")
    space = MemoryNamespace(scope=scope, owner="alice", workspace="work")
    work_store.install(scoped, space)
    claim_schema.install(scoped, space)
    yield scoped, space
    with psycopg.connect(ADMIN) as admin:
        for table in (*reversed(claim_schema.TABLES), *work_store.TABLES):
            admin.execute(
                sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                    sql.Identifier(table)
                ),
                (scope.tenant_id,),
            )


class Texts:
    def __init__(self) -> None:
        self.versions: dict[str, str] = {}

    def text(self, subject: str, version: str) -> str:
        del subject
        if version not in self.versions:
            raise WorkError("source_gone", retryable=False)
        return self.versions[version]


def test_retry_backoff_dead_letter_and_replay(ns: Space) -> None:
    ledger = PostgresWorkLedger(ns[0], ns[1], FAST)
    ledger.enqueue("demo", "doc-1", "v1")

    def boom(lease: WorkLease) -> None:
        raise WorkError("model_down")

    assert got(run_once(ledger, {"demo": boom})).status == "queued"
    assert got(run_once(ledger, {"demo": boom})).status == "dead"
    assert run_once(ledger, {"demo": boom}) is None
    (dead,) = ledger.dead()
    assert (dead.subject, dead.attempts, dead.last_error) == ("doc-1", 2, "model_down")
    assert ledger.replay("demo", "doc-1")
    assert got(run_once(ledger, {"demo": lambda lease: None})).subject == "doc-1"
    assert got(ledger.item("demo", "doc-1")).status == "done"
    ledger.enqueue("demo", "doc-1", "v1")  # same version: no rework
    assert ledger.counts() == {"done": 1}

    slow = PostgresWorkLedger(ns[0], ns[1], WorkPolicy(base_backoff_seconds=600))
    slow.enqueue("demo", "doc-2", "v1")
    assert got(run_once(slow, {"demo": boom})).status == "queued"
    assert slow.claim(("demo",)) is None  # backing off


def test_new_version_fences_out_stale_worker(ns: Space) -> None:
    scoped, space = ns
    ledger = PostgresWorkLedger(scoped, space, FAST)
    store = PostgresClaimStore(scoped, space)
    texts = Texts()
    v1, v2, v3 = ("1" * 64, "2" * 64, "3" * 64)
    texts.versions = {v1: doc("Payment is due in 30 days."), v2: doc("Pay 45.")}
    ledger.enqueue(CLAIM_WORK, "contract", v1)
    stale = ledger.claim((CLAIM_WORK,))
    assert stale is not None
    ledger.enqueue(CLAIM_WORK, "contract", v2)  # edit while v1 is running

    work = ClaimExtractionWork(ClaimExtractor(FakeModel()), store, texts)
    with pytest.raises(WorkError, match="lease_lost"):
        work(stale)
    assert not store.claims("contract")  # stale effect rolled back
    assert not ledger.renew(stale)

    assert got(run_once(ledger, {CLAIM_WORK: work})).version == v2
    assert [c.text for c in store.claims("contract")][1] == "Pay 45."
    assert got(ledger.item(CLAIM_WORK, "contract")).status == "done"

    texts.versions.clear()
    ledger.enqueue(CLAIM_WORK, "contract", v3)
    assert got(run_once(ledger, {CLAIM_WORK: work})).status == "dead"  # not retried


def test_parallel_workers_never_share_an_item(ns: Space) -> None:
    scoped, space = ns
    ledger = PostgresWorkLedger(scoped, space)
    for index in range(20):
        ledger.enqueue("demo", f"doc-{index}", "v1")
    with ThreadPoolExecutor(8) as pool:
        leases = list(pool.map(lambda _: ledger.claim(("demo",)), range(24)))
    subjects = [lease.item.subject for lease in leases if lease]
    assert len(subjects) == len(set(subjects)) == 20

    outsider = MemoryNamespace(
        scope=TenantScope(tenant_id=f"work-it-{uuid4().hex}", domain_id="memory"),
        owner="alice",
        workspace="work",
    )
    work_store.install(scoped, outsider)
    try:
        assert PostgresWorkLedger(scoped, outsider).counts() == {}
    finally:
        with psycopg.connect(ADMIN) as admin:
            admin.execute(
                "DELETE FROM remnexa_work_schema_v1 WHERE tenant_id=%s",
                (outsider.scope.tenant_id,),
            )


def test_finalize_queues_extraction_and_erase_removes_claims(tmp_path: Path) -> None:
    customer = ContentCustomer(tmp_path / "content")
    scoped, space = customer.runtime.scoped, customer.config.namespaces["work"]
    work_store.install(scoped, space)
    claim_schema.install(scoped, space)
    try:
        text = doc("Payment is due in 30 days.").encode()
        complete(customer, "contract", text)
        ledger = PostgresWorkLedger(scoped, space, FAST)
        assert ledger.counts() == {"queued": 1}
        store = PostgresClaimStore(scoped, space)
        work = ClaimExtractionWork(
            ClaimExtractor(FakeModel()), store, PostgresAssetText(scoped, space)
        )
        assert got(run_once(ledger, {CLAIM_WORK: work})).subject == "contract"
        assert ledger.counts() == {"done": 1}
        assert len(store.claims("contract")) == 3
        customer.memory.erase("asset", "contract")
        assert not store.claims("contract")
        assert not store.lookup(ClaimExtractor(FakeModel()).input_hashes(text.decode()))
    finally:
        with psycopg.connect(ADMIN) as admin:
            for table in (*reversed(claim_schema.TABLES), *work_store.TABLES):
                admin.execute(
                    sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                        sql.Identifier(table)
                    ),
                    (space.scope.tenant_id,),
                )
        customer.cleanup()
