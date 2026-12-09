import hashlib
import os
from pathlib import Path
from typing import TYPE_CHECKING, cast
from uuid import uuid4

import psycopg
import pytest
from brain_fabric.domain.scope import TenantScope
from psycopg import sql

from brain_memory.application.claim_extraction import ClaimExtractor
from brain_memory.application.claim_search import search_claims
from brain_memory.application.work import ClaimExtractionWork, run_once
from brain_memory.domain.claim_search import ClaimKey, ClaimQuery
from brain_memory.domain.models import MemoryNamespace
from brain_memory.domain.work import CLAIM_WORK, WorkPolicy
from brain_memory.evaluation.relevance_floor import floor_table, reader_search, write
from brain_memory.infrastructure import claim_schema, work_store
from brain_memory.infrastructure.asset_text import PostgresAssetText
from brain_memory.infrastructure.claim_reader import PostgresClaimReader
from brain_memory.infrastructure.claim_store import PostgresClaimStore
from brain_memory.infrastructure.work_store import PostgresWorkLedger
from tests.content_support import CONVERSATION as TEAM
from tests.content_support import ContentCustomer, complete
from tests.unit.test_claim_extraction import FakeModel, doc

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

pytestmark = pytest.mark.integration
ADMIN = "postgresql://localhost:5432/fabric"
CONTRACT = doc("Payment is due in 30 days.")


class Hints:
    def __init__(self, keys: Sequence[ClaimKey]) -> None:
        self.keys = tuple(keys)

    def nominate(self, query: ClaimQuery, limit: int) -> Sequence[ClaimKey]:
        del query
        return self.keys[:limit]


@pytest.fixture
def customer(tmp_path: Path) -> Iterator[ContentCustomer]:
    customer = ContentCustomer(tmp_path / "content")
    scoped, space = customer.runtime.scoped, customer.config.namespaces["work"]
    work_store.install(scoped, space)
    claim_schema.install(scoped, space)
    complete(customer, "contract", CONTRACT.encode())
    complete(customer, "memo", doc("Dana approves the budget.").encode())
    extract(customer)
    yield customer
    with psycopg.connect(ADMIN) as admin:
        for table in (*reversed(claim_schema.TABLES), *work_store.TABLES):
            admin.execute(
                sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                    sql.Identifier(table)
                ),
                (space.scope.tenant_id,),
            )
    customer.cleanup()


def extract(customer: ContentCustomer) -> None:
    scoped, space = customer.runtime.scoped, customer.config.namespaces["work"]
    ledger = PostgresWorkLedger(scoped, space, WorkPolicy(base_backoff_seconds=0))
    work = ClaimExtractionWork(
        ClaimExtractor(FakeModel()),
        PostgresClaimStore(scoped, space),
        PostgresAssetText(scoped, space),
    )
    while run_once(ledger, {CLAIM_WORK: work}):
        pass


def reader(customer: ContentCustomer) -> PostgresClaimReader:
    return PostgresClaimReader(
        customer.runtime.scoped, customer.config.namespaces["work"]
    )


def test_lexical_hits_carry_exact_citations(customer: ContentCustomer) -> None:
    answer = search_claims(ClaimQuery(text="when is payment due?"), reader(customer))
    assert answer.outcome == "found"
    top = answer.hits[0]
    assert (top.document_id, top.text) == ("contract", "Payment is due in 30 days.")
    assert (
        top.citation.document_version == hashlib.sha256(CONTRACT.encode()).hexdigest()
    )
    ((start, end),) = top.citation.spans
    assert CONTRACT[start:end] in top.text  # exact quote inside the claim
    assert top.signals == {"lexical": 1}

    scoped = search_claims(
        ClaimQuery(text="Dana", documents=("memo",)), reader(customer)
    )
    assert {hit.document_id for hit in scoped.hits} == {"memo"}
    budget = search_claims(ClaimQuery(text="Dana", limit=1), reader(customer))
    assert len(budget.hits) == 1
    assert budget.truncated


def test_outside_hints_fuse_but_never_bypass_confirmation(
    customer: ContentCustomer,
) -> None:
    hints = Hints([("memo", 1), ("memo", 99), ("ghost", 0), ("contract", 1)])
    answer = search_claims(
        ClaimQuery(text="payment"), reader(customer), {"vector": hints}
    )
    assert answer.channels == ("lexical", "vector")
    assert answer.dropped_by_hydration == 1  # ("memo", 99) is not a claim
    assert answer.nominated == 3  # "ghost" is no visible document: hint vanishes
    assert answer.hits[0].signals == {"lexical": 1, "vector": 3}
    assert ("ghost", 0) not in {(hit.document_id, hit.ordinal) for hit in answer.hits}


def test_negative_outcomes_and_stale_versions(customer: ContentCustomer) -> None:
    search = reader(customer)
    assert search_claims(ClaimQuery(text="zebra"), search).outcome == "known_empty"
    unknown = ClaimQuery(text="payment", documents=("nope",))
    assert search_claims(unknown, search).outcome == "unknown_entity"

    scoped, space = customer.runtime.scoped, customer.config.namespaces["work"]
    store = PostgresClaimStore(scoped, space)
    report = ClaimExtractor(FakeModel()).extract(CONTRACT)
    store.save("contract", report, version="f" * 64)  # not the ready original
    stale = search_claims(ClaimQuery(text="payment due"), search)
    assert stale.outcome == "boundary"
    assert stale.dropped_by_hydration == stale.nominated > 0

    outsider = MemoryNamespace(
        scope=TenantScope(tenant_id=f"search-it-{uuid4().hex}", domain_id="memory"),
        owner="alice",
        workspace="work",
    )
    claim_schema.install(scoped, outsider)
    try:
        foreign = search_claims(
            ClaimQuery(text="Dana"),
            PostgresClaimReader(scoped, outsider),
            {"vector": Hints([("memo", 0)])},
        )
        assert (foreign.outcome, foreign.hits) == ("boundary", ())
    finally:
        with psycopg.connect(ADMIN) as admin:
            admin.execute(
                "DELETE FROM remnexa_claim_schema_v1 WHERE tenant_id=%s",
                (outsider.scope.tenant_id,),
            )


def test_object_binding_hides_claims_hints_and_counts(
    customer: ContentCustomer,
) -> None:
    complete(customer, "secret", doc("Dana hides the payment.").encode(), (TEAM,))
    extract(customer)
    space = customer.config.namespaces["work"]
    limited = PostgresClaimReader(
        customer.runtime.scoped, space, customer.config.keys["limited"].content["work"]
    )
    owner = search_claims(ClaimQuery(text="hides"), reader(customer))
    assert {hit.document_id for hit in owner.hits} == {"secret"}
    hidden = search_claims(
        ClaimQuery(text="hides"), limited, {"vector": Hints([("secret", 0)])}
    )
    assert (hidden.outcome, hidden.nominated, hidden.hits) == ("known_empty", 0, ())
    named = search_claims(ClaimQuery(text="Dana", documents=("secret",)), limited)
    assert named.outcome == "unknown_entity"  # existence is not leaked either
    seen = search_claims(ClaimQuery(text="Dana"), limited)
    ids = {hit.document_id for hit in seen.hits}
    assert "memo" in ids
    assert "secret" not in ids


def test_http_search_and_error_envelope(customer: ContentCustomer) -> None:
    found = customer.call("POST", "/content/claims/search", {"text": "payment due"})
    assert found.status_code == 200
    assert found.json()["hits"][0]["document_id"] == "contract"
    invalid = customer.call("POST", "/content/claims/search", {"text": ""})
    assert invalid.status_code == 422
    assert invalid.json() == {
        "error": "invalid_request",
        "retryable": False,
        "agent_action": "fix_request",
        "detail": "See /openapi.json",
    }
    denied = customer.call("POST", "/content/claims/search", {"text": "x"}, "other")
    assert (denied.status_code, denied.json()["agent_action"]) == (403, "ask_operator")
    anonymous = customer.client.post(
        "/v1/namespaces/work/content/claims/search", json={"text": "x"}
    )
    assert anonymous.status_code == 401
    assert anonymous.json()["agent_action"] == "reauthenticate"
    assert anonymous.headers["WWW-Authenticate"] == "Bearer"


def test_relevance_floor_on_live_postgres(customer: ContentCustomer) -> None:
    search = reader(customer)
    plain = search_claims(ClaimQuery(text="payment due"), search)
    assert (plain.outcome, plain.dropped_by_threshold) == ("found", 0)
    high = search_claims(ClaimQuery(text="payment due", min_score=0.5), search)
    assert (high.outcome, high.hits) == ("below_threshold", ())
    assert high.dropped_by_threshold == len(plain.hits) > 0
    top = search_claims(ClaimQuery(text="payment due", min_score=1 / 61), search)
    assert [h.ordinal for h in top.hits] == [plain.hits[0].ordinal]
    assert top.dropped_by_threshold == len(plain.hits) - 1
    nothing = search_claims(ClaimQuery(text="zebra", min_score=0.5), search)
    assert (nothing.outcome, nothing.dropped_by_threshold) == ("known_empty", 0)


def test_floor_never_counts_hidden_documents(customer: ContentCustomer) -> None:
    complete(customer, "secret", doc("Dana hides the payment.").encode(), (TEAM,))
    extract(customer)
    limited = PostgresClaimReader(
        customer.runtime.scoped,
        customer.config.namespaces["work"],
        customer.config.keys["limited"].content["work"],
    )
    hints = {"vector": Hints([("secret", 0), ("secret", 1)])}
    hidden = search_claims(ClaimQuery(text="hides", min_score=0.5), limited, hints)
    assert (hidden.outcome, hidden.hits) == ("known_empty", ())
    assert (hidden.nominated, hidden.dropped_by_threshold) == (0, 0)
    owner = search_claims(ClaimQuery(text="hides", min_score=0.5), reader(customer))
    assert (owner.outcome, owner.dropped_by_threshold) == ("below_threshold", 1)


def test_http_min_score_is_optional(customer: ContentCustomer) -> None:
    old = customer.call("POST", "/content/claims/search", {"text": "payment due"})
    body = old.json()
    assert body["dropped_by_threshold"] == 0
    assert body["outcome"] == "found"
    floored = customer.call(
        "POST", "/content/claims/search", {"text": "payment due", "min_score": 0.5}
    )
    assert floored.status_code == 200
    assert floored.json()["outcome"] == "below_threshold"
    assert floored.json()["dropped_by_threshold"] == len(body["hits"])
    bad = customer.call(
        "POST", "/content/claims/search", {"text": "payment", "min_score": 2}
    )
    assert (bad.status_code, bad.json()["agent_action"]) == (422, "fix_request")


def test_floor_table_over_fixtures(customer: ContentCustomer) -> None:
    hints = {"vector": Hints([("contract", 1), ("memo", 0), ("memo", 1)])}
    lexical = floor_table(reader_search(reader(customer)))
    fused = floor_table(reader_search(reader(customer), hints))
    for table in (lexical, fused):
        rows = cast("list[dict[str, int]]", table["rows"])
        totals = {row["hits"] + row["dropped_by_threshold"] for row in rows}
        assert len(totals) == 1  # the floor moves results, it never loses them
        cuts = [row["dropped_by_threshold"] for row in rows]
        assert cuts == sorted(cuts)
    target = os.environ.get("REMNEXA_FLOOR_REPORT")
    if target:
        write({"lexical_only": lexical, "lexical_plus_hints": fused}, Path(target))
