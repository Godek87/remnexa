from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from brain_fabric.domain.fault import FaultError
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from psycopg import sql

from brain_memory.application.journal_reader import JournalReader
from brain_memory.application.learning import ExperienceMemory
from brain_memory.domain.learning import (
    Claim,
    Extraction,
    Fact,
    Job,
    JournalQuery,
    Method,
    ModelUsage,
    Outcome,
    QueryTerms,
    Resolution,
)
from brain_memory.domain.source_ledger import SourceEntry, SourceInput
from brain_memory.infrastructure.archive import restore_archive, validate_archive
from brain_memory.infrastructure.postgres import PostgresMemoryStore
from brain_memory.infrastructure.projection_store import PostgresProjectionStore
from brain_memory.infrastructure.source_ledger import PostgresSourceLedger

if TYPE_CHECKING:
    from pathlib import Path

    from brain_fabric.application.event_transport import EventTransport

    from brain_memory.application.learning_ports import (
        JournalSources,
        ProjectionStore,
        SemanticMemory,
    )
    from tests.customer_support import Customer

pytestmark = pytest.mark.integration


def project(c: Customer, source_id: str, text: str, revision: int = 1) -> Job:
    c.runtime.model = c.model
    source = SourceInput(
        revision=revision, text=text, event_time=datetime(2020, 1, 1, tzinfo=UTC)
    )
    journal = c.runtime.journal(c.access)
    job = journal.ingest(c.access.context, c.access.namespace, source_id, source)
    result = journal.process_once(c.access.context, c.access.namespace)
    assert result is not None and result.state == "completed", result
    assert job.identifier == result.identifier
    return result


def query(text: str, **changes: object) -> JournalQuery:
    values: dict[str, object] = {
        "text": text,
        "valid_at": datetime.now(UTC),
        "known_at": datetime.now(UTC),
    }
    values.update(changes)
    return JournalQuery.model_validate(values)


def test_j01_journal(customer: Customer) -> None:
    c = customer
    ledger: JournalSources = c.access.ledger
    store: ProjectionStore = c.store
    events: EventTransport = c.runtime.events
    assert ledger and store and events
    # Simulated crash after original commit, before queue publication.
    source = c.source("first", "Alice|location|Berlin")
    c.runtime.model = c.model
    journal = c.runtime.journal(c.access)
    pending = journal.ingest(
        c.access.context, c.access.namespace, "first", source.payload
    )
    assert pending.state == "pending"
    c.runtime = c.restart()
    c.runtime.model = c.model
    done = c.runtime.journal(c.access).process_once(
        c.access.context, c.access.namespace
    )
    assert done and done.state == "completed"
    again = c.runtime.journal(c.access).ingest(
        c.access.context, c.access.namespace, "first", source.payload
    )
    assert again == done and len(c.store.page("fact")) == 1
    assert len(c.access.ledger.export(c.access.context).sources) == 1

    # A late worker cannot commit after a newer processing lease replaced it.
    evidence = c.source("fenced", "A|relation|B")
    old_lease, new_lease = uuid4().hex, uuid4().hex
    old_job = Job(
        identifier="job-fenced",
        source=evidence.evidence,
        state="running",
        lease_token=old_lease,
        updated_at=datetime.now(UTC),
    )
    c.store.put(old_job)
    c.store.put(old_job.model_copy(update={"lease_token": new_lease}), replace=True)
    with pytest.raises(FaultError):
        c.store.complete(old_job.model_copy(update={"state": "completed"}), ())
    active = c.store.get(old_job.identifier)
    assert isinstance(active, Job) and active.lease_token == new_lease


def test_j02_extract(customer: Customer) -> None:
    c = customer
    assert c.runtime.model is not None
    model: SemanticMemory = c.runtime.model
    result, usage = model.extract(
        "Mira is the owner of Project Orion. The recovery code is cobalt-731."
    )
    assert result.claims and all(
        claim.quote
        in "Mira is the owner of Project Orion. The recovery code is cobalt-731."
        for claim in result.claims
    )
    assert any("cobalt-731" in claim.value for claim in result.claims)
    assert usage.input_tokens > 0 and usage.output_tokens > 0
    assert usage.model_digest
    (c.directory / "semantic-result.json").write_text(result.model_dump_json())
    (c.directory / "semantic-usage.json").write_text(usage.model_dump_json())
    payload = SourceInput(
        revision=1,
        text="Mira is the owner of Project Orion.",
        event_time=datetime(2021, 1, 1, tzinfo=UTC),
    )
    journal = c.runtime.journal(c.access)
    journal.ingest(c.access.context, c.access.namespace, "semantic-real", payload)
    done = journal.process_once(c.access.context, c.access.namespace)
    assert (
        done
        and done.state == "completed"
        and done.usage
        and done.usage.model.startswith("qwen")
    )

    class Invalid:
        @property
        def version(self) -> str:
            return "invalid-test"

        def extract(self, text: str) -> tuple[Extraction, ModelUsage]:
            return Extraction(
                claims=(
                    Claim(subject="x", predicate="y", value="z", quote="not present"),
                )
            ), usage

        def expand(self, text: str) -> tuple[QueryTerms, ModelUsage]:
            return model.expand(text)

    c.runtime.model = Invalid()
    journal = c.runtime.journal(c.access)
    journal.ingest(c.access.context, c.access.namespace, "malformed", payload)
    failed = journal.process_once(c.access.context, c.access.namespace)
    assert failed and failed.state == "failed" and not failed.fact_ids
    original = c.access.ledger.read(c.access.context, "malformed")
    assert original is not None and original.payload == payload


def test_j03_temporal(customer: Customer) -> None:
    c = customer
    first = project(c, "location", "Mira|office|Berlin")
    cut = datetime.now(UTC)
    project(c, "location", "Mira|office|Oslo", revision=2)
    reader = JournalReader(c.store)
    past = reader.search(query("Mira", known_at=cut))
    assert {f.claim.value for f in past.facts} == {"Berlin"}
    assert {f.claim.value for f in reader.search(query("Mira")).facts} == {"Oslo"}
    project(c, "competing", "Mira|office|Rome")
    current = reader.search(query("Mira"))
    assert current.conflicts == ("mira:office",)
    selected = next(f for f in current.facts if f.claim.value == "Oslo")
    rejected = next(f for f in current.facts if f.claim.value == "Rome")
    evidence = c.source("resolution", "Operator checked: Oslo is correct.")
    c.store.put(
        Resolution(
            identifier="resolve-1",
            source=evidence.evidence,
            selected=selected.identifier,
            rejected=(rejected.identifier,),
            reason="Operator checked original record",
            effective_at=datetime(2020, 1, 1, tzinfo=UTC),
            recorded_at=datetime.now(UTC),
        )
    )
    assert {f.claim.value for f in reader.search(query("Mira")).facts} == {"Oslo"}
    assert c.store.get(first.fact_ids[0]) is not None


def test_j04_reuse(customer: Customer) -> None:
    c = customer
    source = c.source(
        "procedure",
        "Use Decimal for currency. Test passed: exact 0.3. "
        "Float failed: rounding error.",
    )
    memory = ExperienceMemory(c.store, c.access.ledger, c.access.context)
    method = Method(
        identifier="currency-v1",
        source=source.evidence,
        task="Add money",
        plan="Use Decimal strings",
        conditions=("Python", "currency"),
    )
    memory.propose(method)
    assert not memory.choose(("Python", "currency")).eligible
    outcome = Outcome(
        identifier="run-1",
        source=source.evidence,
        method_id=method.identifier,
        task="Add EUR",
        actions=("Execute Decimal addition and assert exact value",),
        conditions=method.conditions,
        result="passed",
        quote="Test passed: exact 0.3.",
    )
    memory.outcome(outcome)
    selected = memory.choose(("Python", "currency", "EUR"))
    assert selected.eligible == (method,)
    from decimal import Decimal

    assert Decimal("0.1") + Decimal("0.2") == Decimal("0.3")
    assert not memory.choose(("Java", "currency")).eligible
    memory.outcome(
        outcome.model_copy(
            update={
                "identifier": "run-2",
                "result": "failed",
                "quote": "Float failed: rounding error.",
            }
        )
    )
    blocked = memory.choose(method.conditions)
    assert not blocked.eligible and blocked.blocked_ids == ("currency-v1",)
    memory.propose(
        method.model_copy(
            update={
                "identifier": "currency-v2",
                "previous": "currency-v1",
                "plan": "Use exact decimal context with fixed scale",
            }
        )
    )
    assert not memory.choose(method.conditions).eligible


def test_j05_erasure(customer: Customer) -> None:
    c = customer
    done = project(c, "private", "Alice|secret|cobalt-731")
    assert (
        c.call(
            "POST", "/search", query("cobalt").model_dump(mode="json"), key="other"
        ).status_code
        == 403
    )
    assert c.call("POST", "/search", query("cobalt").model_dump(mode="json")).json()[
        "facts"
    ]
    root_source = c.access.ledger.read(c.access.context, "private")
    assert root_source is not None
    method = Method(
        identifier="private-method",
        source=root_source.evidence,
        task="Remember private event",
        plan="Read source",
        conditions=("test",),
    )
    experience = ExperienceMemory(c.store, c.access.ledger, c.access.context)
    experience.propose(method)
    independent = c.source("independent", "A revised method preserves its ancestry.")
    child = method.model_copy(
        update={
            "identifier": "child-method",
            "source": independent.evidence,
            "previous": method.identifier,
        }
    )
    experience.propose(child)
    assert c.call("DELETE", "/sources/private", key="reader").status_code == 403
    assert c.call("DELETE", "/sources/private").status_code == 200
    assert not c.call(
        "POST", "/search", query("cobalt").model_dump(mode="json")
    ).json()["facts"]
    assert c.store.get(done.identifier) is None
    assert c.store.get(child.identifier) is None
    assert c.access.ledger.read(c.access.context, "independent") is not None
    validate_archive(c.access.ledger.export(c.access.context), c.access.namespace)
    with pytest.raises(FaultError):
        c.source("private", "Alice|secret|cobalt-731")
    archive = c.access.ledger.export(c.access.context)
    assert "cobalt-731" not in archive.model_dump_json()
    assert any(a.kind == "erasure" for a in archive.artifacts)
    # Another owner/workspace in the same tenant must also be isolated.
    alternate = c.access.namespace.model_copy(
        update={"owner": "another-owner", "workspace": "another-project"}
    )
    scoped_store = PostgresProjectionStore(c.runtime.scoped, alternate)
    assert not JournalReader(scoped_store).search(query("cobalt")).facts


def test_j06_restore(customer: Customer) -> None:
    c = customer
    project(c, "source", "Alice|location|Berlin")
    archive = c.access.ledger.export(c.access.context)
    saved_job = next(a for a in archive.artifacts if isinstance(a, Job))
    invalid = archive.model_copy(
        update={
            "artifacts": tuple(
                a.model_copy(update={"fact_ids": ("missing-fact",)})
                if a == saved_job
                else a
                for a in archive.artifacts
            )
        }
    )
    with pytest.raises(FaultError):
        validate_archive(invalid, c.access.namespace)
    duplicate = archive.model_copy(
        update={"artifacts": (*archive.artifacts, saved_job)}
    )
    with pytest.raises(FaultError):
        validate_archive(duplicate, c.access.namespace)
    schema = "memory_restore_" + uuid4().hex
    with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
        admin.execute(
            sql.SQL("CREATE SCHEMA {} AUTHORIZATION brain_app").format(
                sql.Identifier(schema)
            )
        )
    scoped = ScopedPostgres(
        f"postgresql://brain_app@localhost:5432/fabric?options=-csearch_path%3D{schema}"
    )
    store = PostgresMemoryStore(scoped)
    store.initialize(c.access.namespace)
    ledger = PostgresSourceLedger(scoped, c.access.namespace, c.runtime.permissions)
    ledger.initialize()
    try:
        restore_archive(scoped, c.access.namespace, archive)
        rebuilt = ledger.export(c.access.context)
        assert (
            rebuilt.memory == archive.memory
            and rebuilt.sources == archive.sources
            and rebuilt.artifacts == archive.artifacts
        )
        assert (
            JournalReader(PostgresProjectionStore(scoped, c.access.namespace))
            .search(query("Berlin"))
            .facts
        )
        # A journal-only backup has generation 0; first curated write must still work.
        from brain_memory.application.service import MemoryService
        from brain_memory.domain.models import MemoryDraft

        memory = MemoryService(store, c.runtime.permissions, ledger, c.runtime.clock)
        original = archive.sources[0]
        memory.capture(
            c.access.context,
            c.access.namespace,
            MemoryDraft(
                id="restored-curated",
                topic="restored",
                content=original.payload.text,
                sources=(original.evidence,),
                valid_from=original.payload.event_time,
            ),
        )
        with pytest.raises(FaultError):
            restore_archive(scoped, c.access.namespace, archive)
        forged = archive.model_copy(
            update={
                "sources": (archive.sources[0].model_copy(update={"sha256": "f" * 64}),)
            }
        )
        with pytest.raises(FaultError):
            restore_archive(scoped, c.access.namespace, forged)
        foreign = c.runtime.access("other", "other")
        with pytest.raises(FaultError):
            ledger.export(foreign.context)
    finally:
        with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
            admin.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def test_j07_volume(customer: Customer) -> None:
    c = customer
    # Storage/retrieval benchmark fixture, NOT semantic quality evidence.
    projected = datetime.now(UTC)
    ns = c.access.namespace
    with c.runtime.scoped.connection(ns.scope) as conn:
        for index in range(1201):
            identifier = f"archive-{index:05}"
            text = (
                f"Routine session {index} completed."
                if index
                else "Orion recovery code is cobalt-731."
            )
            original = SourceEntry(
                identifier=identifier,
                payload=SourceInput(
                    revision=1,
                    text=text,
                    event_time=projected - timedelta(days=1825 - index),
                ),
                sha256=hashlib.sha256(text.encode()).hexdigest(),
                observed_at=projected,
                actor=c.access.context.actor,
            )
            conn.execute(
                "INSERT INTO remnexa_sources_v1 VALUES(%s,%s,%s,1,%s::jsonb)",
                (ns.scope.tenant_id, ns.key, identifier, original.model_dump_json()),
            )
            fact = Fact(
                identifier="fact-" + identifier,
                source=original.evidence,
                claim=Claim(
                    subject="Orion" if not index else f"Session {index}",
                    predicate="recovery code" if not index else "status",
                    value="cobalt-731" if not index else "completed",
                    quote=text,
                ),
                event_at=original.payload.event_time,
                observed_at=projected,
                projected_at=projected,
                extractor="synthetic-storage-fixture",
            )
            c.store.write(conn, fact)
    result = JournalReader(c.store).search(query("Orion recovery", max_items=3))
    assert result.facts[0].claim.value == "cobalt-731"
    assert len(c.access.ledger.export(c.access.context).sources) == 1201
    assert sum(len(f.model_dump_json()) for f in result.facts) <= 12000
    assert result.facts[0].source.ref == "archive-00000"


def test_j08_replay(customer: Customer, tmp_path: Path) -> None:
    from brain_memory.evaluation.replay import run_replay

    result = run_replay(customer.runtime, customer.access, tmp_path / "results.json")
    assert result["synthetic_history"] is True
    full = result["full"]
    assert isinstance(full, dict)
    assert full["citation_precision"] == 1.0
    assert result["competitors_run"] == []
    assert full["queries"] == 3
    assert (tmp_path / "results.json").is_file()
