from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import psycopg
import pytest
from psycopg import sql

from brain_memory.application.consolidation import ConsolidationWork
from brain_memory.application.work import run_once
from brain_memory.domain.consolidation import Proposal
from brain_memory.domain.learning import ModelUsage
from brain_memory.domain.work import (
    CONSOLIDATE_SUBJECT,
    CONSOLIDATE_WORK,
    LeaseLostError,
    WorkPolicy,
)
from brain_memory.infrastructure import consolidation_store, work_store
from brain_memory.infrastructure.consolidation_store import PostgresConsolidationStore
from brain_memory.infrastructure.work_store import PostgresWorkLedger
from tests.activity_support import ActivityCustomer, event
from tests.customer_support import Customer

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from brain_memory.domain.models import MemoryNamespace

pytestmark = pytest.mark.integration
ADMIN = "postgresql://localhost:5432/fabric"
ALL_TABLES = (*reversed(consolidation_store.TABLES), *work_store.TABLES)


def purge(*tenants: str) -> None:
    with psycopg.connect(ADMIN) as admin:
        admin.execute("SET session_replication_role = replica")  # log trigger
        for table in ALL_TABLES:
            admin.execute(
                sql.SQL("DELETE FROM {} WHERE tenant_id=ANY(%s)").format(
                    sql.Identifier(table)
                ),
                (list(tenants),),
            )


@pytest.fixture
def customer(tmp_path: Path) -> Iterator[Customer]:
    current = Customer(tmp_path / "customer")
    for space in (current.access.namespace, current.config.namespaces["other"]):
        work_store.install(current.runtime.scoped, space)
        consolidation_store.install(current.runtime.scoped, space)
    try:
        yield current
    finally:
        current.client.close()
        purge(
            current.scope.tenant_id,
            current.config.namespaces["other"].scope.tenant_id,
        )
        current.cleanup()


class Proposer:
    version = "fake-proposer-1"

    def __init__(self, proposal: Proposal) -> None:
        self.proposal = proposal
        self.calls = 0

    def propose(self, text: str) -> tuple[Proposal, ModelUsage]:
        del text
        self.calls += 1
        return self.proposal, ModelUsage(model="fake")


def store(
    c: Customer, space: MemoryNamespace | None = None
) -> PostgresConsolidationStore:
    return PostgresConsolidationStore(c.runtime.scoped, space or c.access.namespace)


def ledger(c: Customer) -> PostgresWorkLedger:
    return PostgresWorkLedger(
        c.runtime.scoped, c.access.namespace, WorkPolicy(base_backoff_seconds=0)
    )


def capture(
    c: Customer,
    ident: str,
    source: str,
    text: str = "Alice|location|Berlin",
    **extra: object,
) -> None:
    entry = c.source(source, text)
    body = {
        "id": ident,
        "topic": "location",
        "kind": "episode",
        "content": text,
        "sources": [entry.evidence.model_dump()],
        "valid_from": entry.payload.event_time.isoformat(),
        **extra,
    }
    response = c.call("POST", "/records", body)
    assert response.status_code == 200, response.text


def consolidate(c: Customer, proposer: Proposer | None = None) -> None:
    queue = ledger(c)
    queue.enqueue(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT, datetime.now(UTC).isoformat())
    item = run_once(queue, {CONSOLIDATE_WORK: ConsolidationWork(store(c), proposer)})
    assert item is not None
    assert queue.item(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT).status == "done"  # type: ignore[union-attr]


def now() -> datetime:
    return datetime.now(UTC)


def test_duplicate_from_two_sources_is_one_record(customer: Customer) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    consolidate(customer)
    (record,) = store(customer).readout(now(), now()).records
    assert [link.record_id for link in record.evidence] == ["a", "b"]
    assert (record.kind, record.evidence_kind) == ("fact", "reported")
    assert record.valid_from == datetime(2020, 1, 1, tzinfo=UTC)  # source time
    log = [(d.record_id, d.decision, d.reason) for d in store(customer).decisions()]
    assert log == [
        ("a", "promote", "repeated_across_sources"),
        ("b", "merge", "same_statement"),
    ]


def test_unverifiable_quote_is_not_promoted(customer: Customer) -> None:
    capture(customer, "a", "s1", "Dana approved the budget on Monday.")
    bad = Proposer(Proposal(statement="Dana approved it in 2031.", quotes=("2031",)))
    consolidate(customer, bad)
    assert store(customer).readout(now(), now()).records == ()
    (entry,) = store(customer).decisions()
    assert (entry.decision, entry.reason, entry.model_version) == (
        "keep",
        "ungrounded_quote",
        "fake-proposer-1",
    )
    consolidate(customer, bad)  # rejected once: the model is not asked again
    assert bad.calls == 1
    assert len(store(customer).decisions()) == 1


def test_conflict_keeps_both_versions_visible(customer: Customer) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    consolidate(customer)
    capture(customer, "c", "s3", "Alice|location|Lisbon")
    consolidate(customer)
    readout = store(customer).readout(now(), now())
    assert [r.statement for r in readout.records] == ["Alice|location|Berlin"]
    (mark,) = readout.conflicts
    assert (mark.record_id, mark.statement) == ("c", "Alice|location|Lisbon")
    assert mark.longterm_id == readout.records[0].id
    recall = customer.call("POST", "/recall", customer.query()).json()
    assert "c" in {entry["draft"]["id"] for entry in recall["entries"]}


def test_repeat_run_adds_nothing(customer: Customer) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    capture(customer, "single", "s3", "Bob|role|editor", topic="role")
    consolidate(customer)
    before = store(customer).counts()
    consolidate(customer)
    consolidate(customer)
    assert store(customer).counts() == before
    assert before == {
        "remnexa_longterm_v1": 1,
        "remnexa_longterm_evidence_v1": 2,
        "remnexa_consolidation_log_v1": 3,
    }


def test_forgotten_source_hides_record_even_historically(customer: Customer) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    consolidate(customer)
    seen = now()
    assert store(customer).readout(seen, seen).records
    assert customer.call("POST", "/records/a/forget").status_code in {200, 204}
    assert store(customer).readout(now(), now()).records == ()
    assert store(customer).readout(seen, seen).records == ()


def test_erasure_removes_records_without_other_evidence(customer: Customer) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    consolidate(customer)
    assert customer.call("DELETE", "/sources/s1").status_code in {200, 204}
    (record,) = store(customer).readout(now(), now()).records
    assert [link.record_id for link in record.evidence] == ["b"]
    assert store(customer).counts()["remnexa_longterm_evidence_v1"] == 1
    assert customer.call("DELETE", "/sources/s2").status_code in {200, 204}
    counts = store(customer).counts()
    assert (counts["remnexa_longterm_v1"], counts["remnexa_longterm_evidence_v1"]) == (
        0,
        0,
    )
    assert counts["remnexa_consolidation_log_v1"] == 2  # identifiers only, kept


def test_knowledge_time_is_the_consolidation_commit(customer: Customer) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    before = now()
    consolidate(customer)
    assert store(customer).readout(now(), before).records == ()
    (record,) = store(customer).readout(now(), now()).records
    assert record.known_from is not None and record.known_from > before
    old = datetime(2019, 12, 31, tzinfo=UTC)  # before the source's valid_from
    assert store(customer).readout(old, now()).records == ()


def test_inferred_stays_inferred(customer: Customer) -> None:
    capture(customer, "base", "s0", "Alice|team|Atlas", topic="team")
    for ident, source in (("i1", "s1"), ("i2", "s2")):
        capture(
            customer,
            ident,
            source,
            "Alice|location|Berlin",
            evidence_kind="inferred",
            supporting_ids=["base"],
        )
    consolidate(customer)
    (record,) = store(customer).readout(now(), now()).records
    assert record.evidence_kind == "inferred"


def test_crash_mid_pass_leaves_no_partial_effects(
    customer: Customer, monkeypatch: pytest.MonkeyPatch
) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    queue = ledger(customer)
    queue.enqueue(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT, "pass-1")

    def crash(*args: object) -> bool:
        raise RuntimeError("worker died before commit")

    monkeypatch.setattr(consolidation_store, "complete_in", crash)
    work = ConsolidationWork(store(customer))
    failed = run_once(queue, {CONSOLIDATE_WORK: work})
    assert failed is not None and failed.status == "queued"
    assert set(store(customer).counts().values()) == {0}
    monkeypatch.undo()  # restart: a fresh worker picks the retried item up
    restarted = run_once(
        ledger(customer), {CONSOLIDATE_WORK: ConsolidationWork(store(customer))}
    )
    assert restarted is not None
    assert store(customer).counts()["remnexa_longterm_v1"] == 1

    stale = queue.claim((CONSOLIDATE_WORK,))
    assert stale is None  # done; a stale lease from a superseded pass:
    queue.enqueue(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT, "pass-2")
    lease = queue.claim((CONSOLIDATE_WORK,))
    assert lease is not None
    queue.enqueue(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT, "pass-3")
    capture(customer, "c", "s3", "Bob|role|editor", topic="role")
    before = store(customer).counts()
    with pytest.raises(LeaseLostError):
        store(customer).consolidate(lease)
    assert store(customer).counts() == before


def test_other_namespace_sees_nothing(customer: Customer) -> None:
    capture(customer, "a", "s1")
    capture(customer, "b", "s2")
    consolidate(customer)
    other = customer.config.namespaces["other"]
    foreign = store(customer, other)
    assert foreign.readout(now(), now()).records == ()
    assert foreign.decisions() == ()
    with customer.runtime.scoped.connection(other.scope) as conn:
        for table in consolidation_store.TABLES[1:]:
            row = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
            ).fetchone()
            assert row == (0,)  # FORCE RLS: no tenant filter in the query


def test_log_is_append_only(customer: Customer) -> None:
    capture(customer, "a", "s1")
    consolidate(customer)
    space = customer.access.namespace
    with (
        pytest.raises(psycopg.errors.RaiseException, match="append-only"),
        customer.runtime.scoped.connection(space.scope) as conn,
    ):
        conn.execute("DELETE FROM remnexa_consolidation_log_v1")


def test_rest_decisions_are_read_only(customer: Customer) -> None:
    capture(customer, "a", "s1")
    consolidate(customer)
    got = customer.call("GET", "/consolidation/decisions")
    assert got.status_code == 200
    assert [d["reason"] for d in got.json()] == ["single_source"]
    assert customer.call("POST", "/consolidation/decisions").status_code == 405
    last = got.json()[-1]["seq"]
    page = customer.call("GET", f"/consolidation/decisions?after={last}").json()
    assert page == []


def test_task_completed_enqueues_consolidation(tmp_path: Path) -> None:
    activity = ActivityCustomer(tmp_path / "activity")
    space = activity.access.namespace
    try:
        work_store.install(activity.runtime.scoped, space)
        consolidation_store.install(activity.runtime.scoped, space)
        queue = PostgresWorkLedger(activity.runtime.scoped, space)
        activity.send(event(1))
        assert queue.item(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT) is None
        done = event(2).model_copy(update={"event_type": "task.completed"})
        receipt = activity.send(done)
        item = queue.item(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT)
        assert item is not None
        assert (item.status, item.version) == ("queued", receipt["identifier"])
    finally:
        activity.client.close()
        purge(
            activity.scope.tenant_id,
            activity.config.namespaces["other"].scope.tenant_id,
        )
        activity.cleanup()


def test_operator_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from brain_memory.interfaces import work_cli
    from tests.content_support import ContentCustomer

    c = ContentCustomer(tmp_path / "content")
    try:
        capture(c, "a", "s1")
        capture(c, "b", "s2")
        base = ["remnexa-work", "--directory", str(c.directory), "--namespace", "work"]
        base += ["--key-file", str(c.directory / "owner.token")]
        for command in ("init", "consolidate", "decisions", "longterm"):
            monkeypatch.setattr("sys.argv", [*base[:1], command, *base[1:]])
            work_cli.main()
        lines = capsys.readouterr().out.splitlines()
        assert '"remnexa_longterm_v1": 1' in "\n".join(lines)
        assert sum('"reason":"repeated_across_sources"' in x for x in lines) == 1
        assert '"statement":"Alice|location|Berlin"' in lines[-1]
    finally:
        c.client.close()
        purge(c.scope.tenant_id, c.config.namespaces["other"].scope.tenant_id)
        c.cleanup()
