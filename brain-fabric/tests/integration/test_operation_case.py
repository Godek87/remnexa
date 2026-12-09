"""CH-034: восемь Scenario, восемь живых PG-тестов, без skip."""

import os
import selectors
import signal
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from threading import Barrier
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from operation_case_support import (
    ADMIN,
    CaseDatabase,
    context,
    details,
    identity_dsn,
    identity_id,
    seed_identity,
    service,
    transport,
)
from psycopg import sql
from pydantic import ValidationError

from brain_fabric.application.operation_case_ports import (
    CaseCommand,
    OperationCaseStore,
)
from brain_fabric.domain.fault import FaultError
from brain_fabric.domain.operation_case import (
    CaseDetails,
    CaseEntity,
    CaseEntry,
    CaseOwner,
    CaseSection,
)
from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.event_transport_schema import install_event_transport
from brain_fabric.infrastructure.operation_case_relay import OperationCaseRelay
from brain_fabric.infrastructure.operation_case_schema import migrate_operation_cases
from brain_fabric.infrastructure.postgres_identity import (
    IDENTITY_SCHEMA_SQL,
    PostgresIdentityStore,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration
RUNNER = Path(__file__).with_name("operation_case_runner.py")


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> Iterator[CaseDatabase]:
    schema = f"ch034_{uuid4().hex}"
    event_schema = f"ch034_events_{uuid4().hex}"
    identity_schema = f"ch034_identity_{uuid4().hex}"
    monkeypatch.setenv("CH034_IDENTITY_SCHEMA", identity_schema)
    with psycopg.connect(ADMIN) as conn:
        assert 170000 <= conn.info.server_version < 180000
        conn.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(identity_schema))
        )
        conn.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO brain_app").format(
                sql.Identifier(identity_schema)
            )
        )
        conn.execute(
            sql.SQL("SET LOCAL search_path TO {},pg_catalog").format(
                sql.Identifier(identity_schema)
            )
        )
        conn.execute(IDENTITY_SCHEMA_SQL)
        install_event_transport(conn, schema=event_schema, app_role="brain_app")
    migrate_operation_cases(ADMIN, schema=schema)
    migrate_operation_cases(ADMIN, schema=schema)
    seed_identity()
    yield CaseDatabase(schema, event_schema)
    with psycopg.connect(ADMIN) as conn:
        for own_schema in (schema, event_schema, identity_schema):
            conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(own_schema))
            )


@contextmanager
def killed_worker(db: CaseDatabase, mode: str) -> Iterator[None]:
    env = os.environ.copy() | {
        "CH034_SCHEMA": db.schema,
        "CH034_EVENT_SCHEMA": db.event_schema,
        "CH034_MODE": mode,
    }
    with subprocess.Popen(  # noqa: S603 — свой фиксированный runner, shell=False
        [sys.executable, str(RUNNER)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as child:
        try:
            assert child.stdout is not None
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=20), "worker не достиг commit окна"
                line = child.stdout.readline().strip()
                if line != "CH034_READY":
                    assert child.stderr is not None
                    pytest.fail(f"worker failed: {line} {child.stderr.read()}")
            child.send_signal(signal.SIGKILL)
            assert child.wait(timeout=10) == -signal.SIGKILL
            yield
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)


def test_case_roundtrip_after_restart(db: CaseDatabase) -> None:
    command = db.create()
    sections: tuple[CaseSection, ...] = (
        "Documents",
        "Messages",
        "Decisions",
        "Outcome",
    )
    provenance = BrainProvenance(
        source="restart_fixture", producer="operator", created_at=datetime.now(UTC)
    )
    for revision, section in enumerate(sections, start=1):
        db.service.execute(
            context(),
            CaseCommand(
                id=f"restart_entry_{revision}",
                case_id="case1",
                expected_version=revision,
                entry=CaseEntry(
                    id=f"restart_entry_{revision}",
                    section=section,
                    reference=CaseEntity(type="artifact", id=f"ref_{revision}"),
                    provenance=provenance,
                ),
            ),
        )
    expected = db.service.get(context(), "case1")
    assert expected is not None
    with killed_worker(CaseDatabase(db.schema, db.event_schema), "commit"):
        restored = service(db.schema).get(context(), "case1")
    assert restored == expected
    assert restored.details == command.details
    for section in sections:
        history = service(db.schema).history(context(), "case1", section)
        assert len(history.items) == 1
        assert history.items[0].entry.provenance == provenance
    invalid = details().model_dump()
    invalid["financials"] = {
        "expected_cost": "NaN",
        "actual_cost": "0",
        "currency": "TRY",
    }
    with pytest.raises(ValidationError):
        CaseDetails.model_validate(invalid)
    invalid = details().model_dump()
    invalid["deadlines"] = [{"name": "wrong", "at": datetime(2026, 9, 1)}]
    with pytest.raises(ValidationError):
        CaseDetails.model_validate(invalid)
    assert db.count("cases") == 1


def test_case_force_rls(db: CaseDatabase) -> None:
    db.create()
    other = context("tenant_b")
    assert db.service.get(other, "case1") is None
    assert db.service.audit(other, "case1") == ()
    assert db.service.history(other, "case1", "Messages").items == ()
    with pytest.raises(FaultError, match="not_found"):
        db.service.execute(
            other,
            CaseCommand(
                id="wrong", case_id="case1", expected_version=1, next_state="ACTIVE"
            ),
        )
    store: OperationCaseStore = db.store
    with pytest.raises(FaultError, match=r"scope\.missing_tenant"):
        store.get(None, "case1")
    with db.store.connection(TenantScope.from_context(context("tenant_b"))) as conn:
        for table in ("cases", "entries", "audit", "receipts", "outbox"):
            row = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
            ).fetchone()
            assert row == (0,)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                "INSERT INTO cases (tenant_id,id,version,created_at,body) "
                "VALUES (%s,'foreign',1,now(),'{}')",
                (db.scope.tenant_id,),
            )
    assert db.service.get(context(), "case1") is not None


def test_case_lifecycle_concurrency(db: CaseDatabase) -> None:
    db.create()
    barrier = Barrier(2)

    def transition(index: int) -> str:
        app = db.service
        barrier.wait(timeout=10)
        try:
            app.execute(
                context(),
                CaseCommand(
                    id=f"activate_{index}",
                    case_id="case1",
                    expected_version=1,
                    next_state="ACTIVE",
                ),
            )
            return "committed"
        except FaultError as exc:
            return exc.fault.type

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = tuple(pool.map(transition, (1, 2)))
    assert sorted(outcomes) == ["committed", "operation_case.conflict"]
    for next_state in ("OPEN", "ACTIVE"):
        with pytest.raises(FaultError, match="conflict"):
            db.service.execute(
                context(),
                CaseCommand(
                    id=f"invalid_{next_state}",
                    case_id="case1",
                    expected_version=2,
                    next_state=next_state,
                ),
            )
    result = db.service.execute(
        context(),
        CaseCommand(
            id="complete", case_id="case1", expected_version=2, next_state="COMPLETED"
        ),
    )
    assert result.version == 3
    with pytest.raises(FaultError, match="terminal"):
        db.service.execute(
            context(),
            CaseCommand(
                id="edit_terminal",
                case_id="case1",
                expected_version=3,
                details=details(),
            ),
        )


def test_case_current_permissions(db: CaseDatabase) -> None:
    db.create()
    with pytest.raises(FaultError, match="owner"):
        db.service.execute(
            context(),
            CaseCommand(
                id="bad_owner",
                case_id="case1",
                expected_version=1,
                details=details().model_copy(
                    update={"owner": CaseOwner(kind="principal", id="missing")}
                ),
            ),
        )
    PostgresIdentityStore(identity_dsn()).delete_binding(
        db.scope, identity_id("binding")
    )
    forged = context().model_copy(update={"permissions": ("operation_case.write",)})
    with pytest.raises(FaultError, match="denied"):
        db.service.execute(
            forged,
            CaseCommand(
                id="denied", case_id="case1", expected_version=1, next_state="ACTIVE"
            ),
        )
    stored = db.store.get(db.scope, "case1")
    assert stored is not None and stored.version == 1
    audits = db.store.audit(db.scope, "case1", "", 100)
    assert len(audits) == 2 and audits[-1].result == "denied"


def test_case_idempotency_sigkill(db: CaseDatabase) -> None:
    with killed_worker(db, "commit"):
        replay = db.service.execute(
            context(),
            CaseCommand(
                id="create_case1",
                case_id="case1",
                expected_version=0,
                details=details(),
            ),
        )
    assert replay.version == 1
    assert (
        db.count("cases")
        == db.count("audit")
        == db.count("outbox")
        == db.count("receipts")
        == 1
    )
    with pytest.raises(FaultError, match="conflict"):
        db.service.execute(
            context(),
            CaseCommand(
                id="create_case1",
                case_id="case1",
                expected_version=0,
                details=details().model_copy(update={"priority": "LOW"}),
            ),
        )


def test_case_atomic_audit(db: CaseDatabase) -> None:
    db.create()
    command = CaseCommand(
        id="activate", case_id="case1", expected_version=1, next_state="ACTIVE"
    )
    with psycopg.connect(ADMIN) as conn:
        conn.execute(
            sql.SQL(
                "CREATE TRIGGER fail_insert BEFORE INSERT ON {} "
                "FOR EACH ROW EXECUTE FUNCTION {}()"
            ).format(
                sql.Identifier(db.schema, "audit"),
                sql.Identifier(db.schema, "immutable_record"),
            )
        )
    with pytest.raises(FaultError, match="unavailable"):
        db.service.execute(context(), command)
    stored = db.store.get(db.scope, "case1")
    assert stored is not None and stored.version == 1
    assert db.count("audit") == db.count("outbox") == db.count("receipts") == 1
    with psycopg.connect(ADMIN) as conn:
        conn.execute(
            sql.SQL("DROP TRIGGER fail_insert ON {}").format(
                sql.Identifier(db.schema, "audit")
            )
        )
    result = db.service.execute(context(), command)
    assert result.version == 2
    audit = db.service.audit(context(), "case1")[-1]
    assert audit.context.trace_id == result.context.trace_id
    assert audit.after is not None and "provenance" in audit.after
    for statement in ("UPDATE {} SET body='{{}}'", "DELETE FROM {}"):
        with (
            psycopg.connect(ADMIN) as conn,
            pytest.raises(psycopg.Error, match="append-only"),
        ):
            conn.execute(sql.SQL(statement).format(sql.Identifier(db.schema, "audit")))


def test_case_outbox_restart(db: CaseDatabase) -> None:
    db.create()
    db.service.execute(
        context(),
        CaseCommand(
            id="activate", case_id="case1", expected_version=1, next_state="ACTIVE"
        ),
    )
    actual = transport(db.event_schema)
    relay = OperationCaseRelay(db.store, actual)
    with psycopg.connect(ADMIN) as conn:
        conn.execute(
            sql.SQL("REVOKE INSERT ON {} FROM brain_app").format(
                sql.Identifier(db.event_schema, "outbox")
            )
        )
    with pytest.raises(FaultError, match=r"transport\.unavailable"):
        relay.flush(db.scope)
    assert relay.status(db.scope).pending == 2
    assert relay.status(db.scope).failed_attempts == 1
    with psycopg.connect(ADMIN) as conn:
        conn.execute(
            sql.SQL("GRANT INSERT ON {} TO brain_app").format(
                sql.Identifier(db.event_schema, "outbox")
            )
        )
    with killed_worker(db, "relay"):
        assert OperationCaseRelay(db.store, actual).flush(db.scope) == 2
    assert relay.status(db.scope).pending == 0
    revisions = []
    for _ in range(2):
        delivery = actual.receive(
            db.scope, "operation_cases", "case_test", timeout_seconds=0.1
        )
        assert delivery is not None
        revisions.append(delivery.event.payload["revision"])
        assert delivery.event.provenance.producer == "brain_fabric.operation_case"
        actual.acknowledge(db.scope, delivery)
    assert revisions == [1, 2]
    assert actual.receive(db.scope, "operation_cases", "case_test") is None


def test_case_sections_pagination(db: CaseDatabase) -> None:
    db.create()
    db.create("case2")
    db.create("case3")
    first = db.service.list_cases(context(), limit=2)
    assert first.next_cursor is not None
    second = db.service.list_cases(context(), cursor=first.next_cursor, limit=2)
    assert [case.id for case in first.items + second.items] == [
        "case1",
        "case2",
        "case3",
    ]
    assert second.next_cursor is None
    provenance = BrainProvenance(
        source="manual_report", producer="operator", created_at=datetime.now(UTC)
    )
    sections: tuple[CaseSection, ...] = (
        "Messages",
        "Messages",
        "Documents",
        "Decisions",
        "Outcome",
    )
    for version, section in enumerate(sections, start=1):
        entry = CaseEntry(
            id=f"entry{version}",
            section=section,
            text="Факт от источника",
            reference=CaseEntity(type="artifact", id=f"ref{version}"),
            provenance=provenance,
        )
        db.service.execute(
            context(),
            CaseCommand(
                id=f"append{version}",
                case_id="case1",
                expected_version=version,
                entry=entry,
            ),
        )
    messages = db.service.history(context(), "case1", "Messages", limit=1)
    assert messages.next_version is not None
    tail = db.service.history(
        context(), "case1", "Messages", after_version=messages.next_version, limit=1
    )
    assert [item.entry.id for item in messages.items + tail.items] == [
        "entry1",
        "entry2",
    ]
    for section in sections[2:]:
        assert len(db.service.history(context(), "case1", section).items) == 1
    with pytest.raises(ValidationError):
        CaseEntry(id="big", section="Messages", text="x" * 16001, provenance=provenance)
    assert db.count("entries") == 5
    stored = db.store.get(db.scope, "case1")
    assert stored is not None and stored.state == "OPEN"
