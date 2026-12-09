import math
from typing import TYPE_CHECKING

import psycopg
import pytest
from psycopg import sql

from brain_memory.application.claim_extraction import ClaimExtractor
from brain_memory.application.claim_search import search_claims
from brain_memory.application.work import (
    ClaimEmbeddingWork,
    ClaimExtractionWork,
    WorkHandler,
    run_once,
)
from brain_memory.domain.claim_search import ClaimQuery
from brain_memory.domain.retrieval import tokens
from brain_memory.domain.work import CLAIM_EMBED, CLAIM_WORK, WorkPolicy
from brain_memory.infrastructure import claim_schema, work_store
from brain_memory.infrastructure.asset_text import PostgresAssetText
from brain_memory.infrastructure.claim_reader import PostgresClaimReader
from brain_memory.infrastructure.claim_store import PostgresClaimStore
from brain_memory.infrastructure.claim_vectors import PostgresClaimVectors
from brain_memory.infrastructure.work_store import PostgresWorkLedger
from tests.content_support import ContentCustomer, complete
from tests.unit.test_claim_extraction import FakeModel, doc

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence
    from pathlib import Path

pytestmark = pytest.mark.integration
ADMIN = "postgresql://localhost:5432/fabric"
CONCEPTS = {"payment": 0, "money": 0, "due": 0, "dana": 1, "budget": 2, "acme": 3}


class ConceptEmbedder:
    """Synonyms share a dimension, so 'money' finds 'payment' with no lexical hit."""

    model_id = "concept-test-1"

    def __init__(self) -> None:
        self.calls = 0

    def embed(self, texts: Sequence[str]) -> tuple[tuple[float, ...], ...]:
        self.calls += 1
        found = []
        for text in texts:
            vector = [0.01] * 6
            for token in tokens(text):
                if token in CONCEPTS:
                    vector[CONCEPTS[token]] += 1
            norm = math.sqrt(sum(value * value for value in vector))
            found.append(tuple(value / norm for value in vector))
        return tuple(found)


@pytest.fixture
def setup(tmp_path: Path) -> Iterator[tuple[ContentCustomer, PostgresClaimVectors]]:
    customer = ContentCustomer(tmp_path / "content")
    scoped, space = customer.runtime.scoped, customer.config.namespaces["work"]
    work_store.install(scoped, space)
    claim_schema.install(scoped, space)
    vectors = PostgresClaimVectors(
        scoped, space, scoped.vector_backend(space.scope), ConceptEmbedder()
    )
    yield customer, vectors
    with psycopg.connect(ADMIN) as admin:
        for table in (*reversed(claim_schema.TABLES), *work_store.TABLES):
            admin.execute(
                sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                    sql.Identifier(table)
                ),
                (space.scope.tenant_id,),
            )
        if admin.execute("SELECT to_regclass(%s)", (vectors.collection,)).fetchone():
            admin.execute(
                sql.SQL("DELETE FROM {} WHERE _tenant_id=%s").format(
                    sql.Identifier(vectors.collection)
                ),
                (space.scope.tenant_id,),
            )
    customer.cleanup()


def drain(customer: ContentCustomer, vectors: PostgresClaimVectors) -> None:
    scoped, space = customer.runtime.scoped, customer.config.namespaces["work"]
    ledger = PostgresWorkLedger(scoped, space, WorkPolicy(base_backoff_seconds=0))
    handlers: dict[str, WorkHandler] = {
        CLAIM_WORK: ClaimExtractionWork(
            ClaimExtractor(FakeModel()),
            PostgresClaimStore(scoped, space, follow_up=(CLAIM_EMBED,)),
            PostgresAssetText(scoped, space),
        ),
        CLAIM_EMBED: ClaimEmbeddingWork(vectors),
    }
    while run_once(ledger, handlers):
        pass
    assert ledger.counts() == {"done": 4}


def test_vectors_find_synonyms_and_erasure_sweeps_them(
    setup: tuple[ContentCustomer, PostgresClaimVectors],
) -> None:
    customer, vectors = setup
    complete(customer, "contract", doc("Payment is due in 30 days.").encode())
    complete(customer, "memo", doc("Dana approves the budget.").encode())
    drain(customer, vectors)
    assert vectors.backend.count(vectors.collection) == 6

    reader = PostgresClaimReader(customer.runtime.scoped, vectors.ns)
    lexical_only = search_claims(ClaimQuery(text="money"), reader)
    assert lexical_only.outcome == "known_empty"
    answer = search_claims(ClaimQuery(text="money"), reader, {"vector": vectors})
    assert answer.outcome == "found"
    top = answer.hits[0]
    assert (top.document_id, top.text) == ("contract", "Payment is due in 30 days.")
    assert top.signals == {"vector": 1}

    customer.memory.erase("asset", "contract")
    assert vectors.sweep(grace_seconds=0) == 3
    assert vectors.backend.count(vectors.collection) == 3
    gone = search_claims(ClaimQuery(text="money"), reader, {"vector": vectors})
    assert "contract" not in {hit.document_id for hit in gone.hits}
    assert vectors.sweep(grace_seconds=0) == 0


def test_reextraction_retires_old_vectors(
    setup: tuple[ContentCustomer, PostgresClaimVectors],
) -> None:
    customer, vectors = setup
    complete(customer, "contract", doc("Payment is due in 30 days.").encode())
    complete(customer, "memo", doc("Dana approves the budget.").encode())
    drain(customer, vectors)
    store = PostgresClaimStore(customer.runtime.scoped, vectors.ns)
    report = ClaimExtractor(FakeModel()).extract(doc("Money moves."))
    store.save("memo", report, version="f" * 64)  # claims replaced: vectors retire
    assert vectors.sweep(grace_seconds=0) == 3
    assert vectors.sweep() == 0  # fresh outbox rows wait for the grace period
