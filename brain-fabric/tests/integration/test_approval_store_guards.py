"""Живые регрессии final Clock guard и actual-before CAS для CH-035."""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from brain_fabric import FaultError, TenantScope, create_root_context
from brain_fabric.application.approval_ports import (
    ApprovalCommand,
    ApprovalCommit,
    ApprovalStore,
    ApprovalSubmission,
)
from brain_fabric.application.approval_records import (
    approval_commit,
    approval_provenance,
)
from brain_fabric.domain.action import ActionDefinition, input_digest
from brain_fabric.domain.approval import ApprovalDecision, ApprovalRequest
from brain_fabric.domain.approval_policy import ApprovalPolicy, ApprovalStep
from brain_fabric.infrastructure.approval_postgres import PostgresApprovalStore
from brain_fabric.infrastructure.approval_schema import migrate_approvals

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_APPROVAL_GUARDS_ADMIN_DSN",
    os.environ.get("BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"),
)
APP_DSN = os.environ.get(
    "BRAIN_APPROVAL_GUARDS_APP_DSN",
    os.environ.get(
        "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
    ),
)


@dataclass
class Clock:
    value: datetime
    lock: Lock = field(default_factory=Lock)

    def __call__(self) -> datetime:
        with self.lock:
            return self.value

    def set(self, value: datetime) -> None:
        with self.lock:
            self.value = value


@dataclass(frozen=True)
class Database:
    schema: str
    scope: TenantScope
    clock: Clock
    store: PostgresApprovalStore

    def counts(self) -> tuple[int, ...]:
        with self.store.connection(self.scope) as connection:
            counts = []
            for table in ("requests", "decisions", "audit", "outbox", "receipts"):
                row = connection.execute(
                    sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
                ).fetchone()
                assert row is not None
                counts.append(int(row[0]))
            return tuple(counts)


@pytest.fixture
def database() -> Iterator[Database]:
    schema = f"ch035_guard_{uuid4().hex}"
    clock = Clock(datetime(2026, 9, 10, 12, tzinfo=UTC))
    scope = TenantScope.for_tenant(f"tenant_{uuid4().hex}")
    migrate_approvals(ADMIN_DSN, schema=schema)
    try:
        store = PostgresApprovalStore(
            make_conninfo(APP_DSN, application_name=schema), schema=schema, clock=clock
        )
        yield Database(schema, scope, clock, store)
    finally:
        with psycopg.connect(ADMIN_DSN, connect_timeout=5) as connection:
            connection.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def create_request(database: Database) -> ApprovalRequest:
    now = database.clock()
    context = create_root_context(tenant_id=database.scope.tenant_id, actor="requester")
    context = context.model_copy(update={"case_id": "case"})
    request = ApprovalRequest(
        id="request",
        tenant_id=database.scope.tenant_id,
        case_id="case",
        requester="requester",
        definition=ActionDefinition(
            id="orders.approve",
            version=1,
            tenant_id=database.scope.tenant_id,
            label="Approve",
            input_schema={"type": "object"},
            required_permission="orders.approve",
            requires_approval=True,
        ),
        canonical_input="{}",
        input_digest=input_digest("{}"),
        policy=ApprovalPolicy(
            id="guard_policy",
            version=1,
            autonomy="APPROVAL",
            ttl_seconds=60,
            steps=(ApprovalStep(principal_id="reviewer", permission="orders.review"),),
        ),
        revision=1,
        created_at=now,
        updated_at=now,
        expires_at=now + timedelta(seconds=60),
        context=context,
        provenance=approval_provenance("request", "create", now),
    )
    submission = ApprovalSubmission(
        id="create",
        request_id=request.id,
        case_id=request.case_id,
        action=request.definition.reference,
        input={},
    )
    port: ApprovalStore = database.store
    return port.commit(
        database.scope,
        approval_commit(
            request,
            None,
            command_id="create",
            fingerprint=submission.fingerprint(),
            reason="Создание для проверки границы store",
            event_type="approval.requested",
        ),
    )


def approve_change(before: ApprovalRequest, now: datetime) -> ApprovalCommit:
    decision = ApprovalDecision(
        step=0,
        actor="reviewer",
        choice="APPROVE",
        reason="Подтверждаю",
        decided_at=now,
    )
    after = ApprovalRequest.model_validate(
        before.model_dump()
        | {
            "state": "APPROVED",
            "revision": before.revision + 1,
            "decisions": (decision,),
            "updated_at": now,
            "context": before.context.model_copy(update={"actor": "reviewer"}),
            "provenance": approval_provenance(before.id, "approve", now),
        }
    )
    command = ApprovalCommand(
        id="approve",
        request_id=before.id,
        expected_revision=before.revision,
        operation="APPROVE",
        reason="Подтверждаю",
    )
    return approval_commit(
        after,
        before,
        command_id="approve",
        fingerprint=command.fingerprint(),
        reason="Подтверждаю",
        event_type="approval.decided",
    )


def wait_for_row_lock(
    observer: psycopg.Connection,
    application: str,
    blocker_pid: int,
) -> None:
    deadline = time.monotonic() + 1.5
    while time.monotonic() < deadline:
        row = observer.execute(
            "SELECT 1 FROM pg_stat_activity WHERE application_name=%s "
            "AND wait_event_type='Lock' AND %s=ANY(pg_blocking_pids(pid))",
            (application, blocker_pid),
        ).fetchone()
        if row is not None:
            return
        time.sleep(0.01)
    pytest.fail("worker не дошёл до реальной блокировки PG до lock_timeout")


def test_approval_commit_rechecks_clock_after_row_lock(database: Database) -> None:
    before = create_request(database)
    database.clock.set(before.created_at + timedelta(seconds=1))
    change = approve_change(before, database.clock())
    baseline = database.counts()
    assert baseline == (1, 0, 1, 1, 1)
    port: ApprovalStore = database.store
    with (
        psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=5) as observer,
        ThreadPoolExecutor(max_workers=1) as workers,
    ):
        with database.store.connection(database.scope) as blocker:
            blocker.execute(
                "SELECT id FROM requests WHERE id=%s FOR UPDATE", (before.id,)
            )
            pid_row = blocker.execute("SELECT pg_backend_pid()").fetchone()
            assert pid_row is not None
            future = workers.submit(port.commit, database.scope, change)
            wait_for_row_lock(observer, database.schema, int(pid_row[0]))
            assert not future.done()
            # Clock меняется только после доказанного ожидания row lock в PG.
            database.clock.set(before.expires_at)
        with pytest.raises(FaultError) as expired:
            future.result(timeout=5)
    assert expired.value.fault.type == "approval.expired"
    assert port.get(database.scope, before.id) == before
    assert database.counts() == baseline
    assert (
        port.receipt(database.scope, "reviewer", "approve", change.fingerprint) is None
    )


def test_approval_commit_rejects_forged_before_at_same_revision(
    database: Database,
) -> None:
    before = create_request(database)
    database.clock.set(before.created_at + timedelta(seconds=1))
    forged_definition = ActionDefinition.model_validate(
        before.definition.model_dump()
        | {
            "label": "Подложное определение той же версии",
        }
    )
    forged_before = ApprovalRequest.model_validate(
        before.model_dump()
        | {
            "definition": forged_definition,
        }
    )
    assert forged_before.revision == before.revision
    change = approve_change(forged_before, database.clock())
    # Envelope полностью согласован с подложным before; выявить подмену может PG.
    assert ApprovalCommit.model_validate(change) == change
    baseline = database.counts()
    port: ApprovalStore = database.store
    with pytest.raises(FaultError) as conflict:
        port.commit(database.scope, change)
    assert conflict.value.fault.type == "approval.conflict"
    assert port.get(database.scope, before.id) == before
    assert database.counts() == baseline
    assert (
        port.receipt(database.scope, "reviewer", "approve", change.fingerprint) is None
    )
