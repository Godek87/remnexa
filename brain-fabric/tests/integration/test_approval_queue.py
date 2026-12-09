"""CH-035: десять Scenario с живыми PG, RBAC, transport и настоящим SIGKILL."""

import selectors
import signal
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg
import pytest
from approval_support import ADMIN, APP, ApprovalDatabase
from psycopg import sql
from pydantic import ValidationError

from brain_fabric import EventTypeRegistry, PolicyRuntime
from brain_fabric.application.approval_ports import ApprovalSubmission
from brain_fabric.application.operation_case_ports import CaseCommand
from brain_fabric.domain.action import ActionReference, input_digest
from brain_fabric.domain.approval import ApprovalBinding
from brain_fabric.domain.approval_policy import ApprovalPolicy, ApprovalStep
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import FaultError
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.approval_relay import ApprovalRelay
from brain_fabric.infrastructure.postgres_event_transport import PostgresEventTransport

if TYPE_CHECKING:
    from collections.abc import Iterator

    from brain_fabric.application.approval_policy import ApprovalPolicyProvider
    from brain_fabric.application.approval_ports import ApprovalCommand
    from brain_fabric.domain.action import ActionDefinition
    from brain_fabric.domain.approval import ApprovalRequest
    from brain_fabric.domain.operation_case import OperationCase

pytestmark = pytest.mark.integration
RUNNER = Path(__file__).with_name("approval_runner.py")


@pytest.fixture
def db() -> Iterator[ApprovalDatabase]:
    database = ApprovalDatabase.create()
    try:
        yield database
    finally:
        database.destroy()


def approved(db: ApprovalDatabase, name: str = "approval1") -> ApprovalRequest:
    request = db.submit(name)
    for actor in ("approver1", "approver2"):
        request = db.queue.execute(db.context(actor), db.command(request, actor))
    assert request.state == "APPROVED"
    return request


def fault(kind: str) -> pytest.RaisesExc[FaultError]:
    return pytest.raises(FaultError, match=kind)


def test_approval_pinned_action(db: ApprovalDatabase) -> None:
    request = db.submit()
    db.publish(version=2)
    assert request.definition.version == 1
    assert request.canonical_input == '{"amount":1}'
    assert request.input_digest == input_digest(request.canonical_input)
    assert db.queue.get(db.context(), request.id) == request
    invalid = db.submission("invalid").model_copy(update={"input": {"amount": 0}})
    with fault("action.invalid"):
        db.queue.submit(db.context(), invalid)
    with fault("action.not_found"):
        db.queue.submit(db.context(), db.submission("unknown", version=99))
    db.create_case("foreign_only", tenant="tenant_b")
    with fault("approval.not_found"):
        db.submit("foreign_case", case_id="foreign_only")
    with pytest.raises(ValidationError):
        ApprovalSubmission.model_validate(
            db.submission().model_dump() | {"input_digest": "a" * 64}
        )
    assert db.count("requests") == 1


def test_approval_queue_restart_rls(db: ApprovalDatabase) -> None:
    first = db.submit("a")
    db.submit("b")
    foreign = db.submit("foreign", tenant="tenant_b")
    db.queue.execute(db.context("approver1", "tenant_b"), db.command(foreign))
    assert db.queue.audit(db.context(), foreign.id) == ()
    with db.store.connection(db.scope) as conn:
        assert conn.execute("SELECT count(*) FROM decisions").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM audit").fetchone() == (2,)
    assert db.queue.get(db.context(), first.id) == first
    assert db.queue.get(db.context(), "foreign") is None
    page = db.queue.list_requests(db.context(), limit=1)
    assert len(page.items) == 1 and page.next_cursor is not None
    following = db.queue.list_requests(db.context(), cursor=page.next_cursor, limit=1)
    assert {page.items[0].id, following.items[0].id} == {"a", "b"}
    with psycopg.connect(ADMIN) as conn:
        flags = conn.execute(
            "SELECT relrowsecurity,relforcerowsecurity FROM pg_class c JOIN "
            "pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=%s "
            "AND c.relkind='r'",
            (db.schema,),
        ).fetchall()
        assert len(flags) == 5 and all(a and b for a, b in flags)
    with psycopg.connect(APP) as conn:
        assert conn.execute(
            sql.SQL("SELECT count(*) FROM {}.requests").format(
                sql.Identifier(db.schema)
            )
        ).fetchone() == (0,)
    with fault("scope"):
        db.store.get(None, first.id)
    with fault("approval.invalid"):
        db.queue.list_requests(db.context(), limit=101)


def test_approval_ordered_chain(db: ApprovalDatabase) -> None:
    request = db.submit()
    with fault("approval.denied"):
        db.queue.execute(db.context("approver2"), db.command(request, "approver2"))
    with fault("approval.denied"):
        db.queue.execute(db.context("outsider"), db.command(request, "outsider"))
    first_command = db.command(request)
    first = db.queue.execute(db.context("approver1"), first_command)
    assert first.state == "PENDING" and len(first.decisions) == 1
    final = db.queue.execute(db.context("approver2"), db.command(first, "approver2"))
    assert final.state == "APPROVED" and len(final.decisions) == 2
    assert db.queue.execute(db.context("approver1"), first_command) == first
    rejected = db.submit("reject")
    rejected = db.queue.execute(
        db.context("approver1"), db.command(rejected, operation="REJECT")
    )
    assert rejected.state == "REJECTED"
    with fault("approval.conflict"):
        db.queue.execute(db.context("approver2"), db.command(rejected, "approver2"))
    db.policy = ApprovalPolicy.model_validate(
        db.policy.model_dump()
        | {
            "steps": (
                ApprovalStep(
                    principal_id=db.identity_id("requester"),
                    permission="orders.approve",
                ),
            )
        }
    )
    with fault("approval.denied"):
        db.submit("self")


def test_approval_current_authority(db: ApprovalDatabase) -> None:
    request = db.submit()
    db.revoke_role("approver1")
    forged = BrainContext.model_validate(
        db.context("approver1").model_dump()
        | {"permissions": ("approval.decide", "orders.approve")}
    )
    with fault("approval.denied"):
        db.queue.execute(forged, db.command(request))
    db.grant_role("approver1")
    first = db.queue.execute(db.context("approver1"), db.command(request))
    db.revoke_role("approver1")
    with fault("approval.denied"):
        db.queue.execute(db.context("approver2"), db.command(first, "approver2"))
    db.grant_role("approver1")
    db.revoke_role("requester")
    with fault("approval.denied"):
        db.queue.execute(db.context("approver2"), db.command(first, "approver2"))
    db.grant_role("requester")
    original = db.policy
    db.policy = ApprovalPolicy.model_validate(original.model_dump() | {"version": 2})
    with fault("approval.policy_denied"):
        db.queue.execute(db.context("approver2"), db.command(first, "approver2"))
    db.policy = original
    db.cases.execute(
        db.context(),
        CaseCommand(
            id="close", case_id="case1", expected_version=1, next_state="CANCELLED"
        ),
    )
    with fault("approval.policy_denied"):
        db.queue.execute(db.context("approver2"), db.command(first, "approver2"))
    assert db.store.get(db.scope, request.id) == first


def test_approval_autonomy(db: ApprovalDatabase) -> None:
    original = db.policy
    for autonomy in ("READ_ONLY", "RECOMMEND", "APPROVAL", "AUTONOMOUS"):
        db.policy = ApprovalPolicy.model_validate(
            original.model_dump() | {"autonomy": autonomy}
        )
        if autonomy in ("READ_ONLY", "RECOMMEND"):
            with fault("approval.policy_denied"):
                db.submit(autonomy)
        else:
            assert db.submit(autonomy).state == "PENDING"
    db.publish(version=2, requires_approval=False)
    with fault("approval.not_required"):
        db.queue.submit(db.context(), db.submission("optional", version=2))
    db.policy = ApprovalPolicy.model_validate(
        db.policy.model_dump() | {"force_approval": True}
    )
    assert (
        db.queue.submit(db.context(), db.submission("forced", version=2)).state
        == "PENDING"
    )
    with pytest.raises(ValidationError):
        ApprovalSubmission.model_validate(
            db.submission().model_dump() | {"autonomy": "AUTONOMOUS"}
        )


class AdvancingPolicy:
    def __init__(self, db: ApprovalDatabase) -> None:
        self.db = db
        self.actual: ApprovalPolicyProvider = db.provider()

    def evaluate(
        self, context: BrainContext, action: ActionDefinition, case: OperationCase
    ) -> ApprovalPolicy:
        policy = self.actual.evaluate(context, action, case)
        self.db.clock.value += timedelta(seconds=2)
        return policy


def test_approval_expiry_revocation(db: ApprovalDatabase) -> None:
    request = approved(db)
    pending = db.submit("pending")
    db.clock.value = request.expires_at - timedelta(seconds=1)
    assert db.queue.validity(db.context(), request.id, db.binding(request)).valid
    validity = db.service(AdvancingPolicy(db)).validity(
        db.context(), request.id, db.binding(request)
    )
    assert not validity.valid and validity.checked_at >= request.expires_at
    db.clock.value = pending.expires_at - timedelta(seconds=1)
    with fault("approval.expired"):
        db.service(AdvancingPolicy(db)).execute(
            db.context("approver1"), db.command(pending)
        )
    assert db.store.get(db.scope, pending.id) == pending
    db.clock.value = pending.expires_at
    assert not db.queue.validity(db.context(), request.id, db.binding(request)).valid
    expired = db.queue.execute(
        db.context("admin"), db.command(pending, "admin", "EXPIRE")
    )
    assert expired.state == "EXPIRED"
    with fault("approval.conflict"):
        db.queue.execute(db.context("approver1"), db.command(expired))
    fresh = approved(db, "fresh")
    revoked = db.queue.execute(
        db.context("admin"), db.command(fresh, "admin", "REVOKE")
    )
    assert revoked.state == "REVOKED"
    with fault("approval.conflict"):
        db.queue.execute(db.context("approver1"), db.command(revoked))
    assert revoked.decisions == fresh.decisions
    assert not db.queue.validity(db.context(), fresh.id, db.binding(fresh)).valid


def spawn(
    db: ApprovalDatabase,
    mode: str,
    command: ApprovalCommand | None = None,
    *,
    gate: bool = False,
) -> subprocess.Popen[str]:
    return subprocess.Popen(  # noqa: S603 — trusted local Python/runner, no shell.
        [sys.executable, str(RUNNER)],
        env=db.worker_env(mode, command, gate=gate),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def line(process: subprocess.Popen[str]) -> str:
    assert process.stdout is not None
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=10), "дочерний процесс не достиг crash/barrier"
        result: str = process.stdout.readline().strip()
    assert result, process.stderr.read() if process.stderr else "no stderr"
    return result


def stop(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.kill()
    process.wait(timeout=10)
    for stream in (process.stdin, process.stdout, process.stderr):
        if stream is not None:
            stream.close()


def test_approval_concurrent_idempotency(db: ApprovalDatabase) -> None:
    request = db.submit()
    commands = [db.command(request, command_id=f"race_{i}") for i in range(2)]
    workers = [spawn(db, "decide", command, gate=True) for command in commands]
    try:
        for worker in workers:
            assert line(worker) == "CH035_START"
        for worker in workers:
            assert worker.stdin is not None
            worker.stdin.write("go\n")
            worker.stdin.flush()
        results = [line(worker) for worker in workers]
        assert sorted(results) == ["CH035_ERROR:approval.conflict", "CH035_READY"]
        winner = results.index("CH035_READY")
        workers[winner].kill()
        assert workers[winner].wait(timeout=10) == -signal.SIGKILL
        durable = db.store.get(db.scope, request.id)
        assert (
            durable is not None
            and durable.revision == 2
            and len(durable.decisions) == 1
        )
        assert db.queue.execute(db.context("approver1"), commands[winner]) == durable
        with fault("approval.conflict"):
            db.queue.execute(
                db.context("approver1"),
                commands[winner].model_copy(update={"reason": "changed"}),
            )
        assert db.count("decisions") == 1 and db.count("receipts") == 2
    finally:
        for worker in workers:
            stop(worker)


def test_approval_atomic_audit(db: ApprovalDatabase) -> None:
    request = db.submit()
    with psycopg.connect(ADMIN) as conn:
        conn.execute(
            sql.SQL(
                "CREATE FUNCTION {}.fail_audit() RETURNS trigger LANGUAGE plpgsql "
                "AS $$ BEGIN RAISE EXCEPTION 'audit unavailable'; END $$"
            ).format(sql.Identifier(db.schema))
        )
        conn.execute(
            sql.SQL(
                "CREATE TRIGGER fail_audit BEFORE INSERT ON {}.audit "
                "FOR EACH ROW EXECUTE FUNCTION {}.fail_audit()"
            ).format(sql.Identifier(db.schema), sql.Identifier(db.schema))
        )
    with fault("approval.unavailable"):
        db.queue.execute(db.context("approver1"), db.command(request))
    assert db.store.get(db.scope, request.id) == request
    assert db.count("decisions") == 0
    assert [db.count(t) for t in ("audit", "outbox", "receipts")] == [1, 1, 1]
    with psycopg.connect(ADMIN) as conn:
        conn.execute(
            sql.SQL("DROP TRIGGER fail_audit ON {}.audit").format(
                sql.Identifier(db.schema)
            )
        )
    first = db.queue.execute(db.context("approver1"), db.command(request))
    audits = db.queue.audit(db.context(), request.id)
    assert len(audits) == 2
    assert any(
        item.after is not None
        and item.after["request"] == first.model_dump(mode="json")
        for item in audits
    )
    with pytest.raises(psycopg.Error), psycopg.connect(ADMIN) as conn:
        conn.execute(sql.SQL("DELETE FROM {}.audit").format(sql.Identifier(db.schema)))
    with pytest.raises(psycopg.Error), psycopg.connect(ADMIN) as conn:
        conn.execute(
            sql.SQL("UPDATE {}.audit SET body=body").format(sql.Identifier(db.schema))
        )


def test_approval_outbox_sigkill(db: ApprovalDatabase) -> None:
    request = approved(db)
    registry = EventTypeRegistry()
    for name in ("approval.requested", "approval.decided", "policy.denied"):
        registry.register(name, version=1)
    denied = PostgresEventTransport(
        APP,
        registry,
        PolicyRuntime(policy_id="deny", denied_tenants=(db.scope.tenant_id,)),
        schema=db.event_schema,
    )
    blocked = ApprovalRelay(db.store, denied)
    with fault("transport.denied"):
        blocked.flush(db.scope)
    assert blocked.status(db.scope).pending == 3
    assert blocked.status(db.scope).failed_attempts == 1
    relay = ApprovalRelay(db.store, db.transport)
    assert relay.status(db.scope).pending == 3
    worker = spawn(db, "relay")
    try:
        assert line(worker) == "CH035_READY"
        worker.kill()
        assert worker.wait(timeout=10) == -signal.SIGKILL
    finally:
        stop(worker)
    assert relay.status(db.scope).pending == 3
    assert relay.flush(db.scope) == 3
    assert relay.status(db.scope).pending == 0
    transport = db.transport
    revisions = []
    ids = []
    for _ in range(3):
        delivery = transport.receive(
            db.scope, "approvals", "acceptance", timeout_seconds=0.1
        )
        assert delivery is not None
        assert delivery.event.context.tenant_id == request.tenant_id
        assert delivery.event.context.case_id == request.case_id
        assert delivery.event.provenance.source == f"approval_request:{request.id}"
        assert delivery.event.provenance.inputs[0] == request.id
        revisions.append(delivery.event.payload["revision"])
        ids.append(delivery.event.id)
        transport.acknowledge(db.scope, delivery)
    assert revisions == [1, 2, 3] and len(set(ids)) == 3
    assert (
        transport.receive(db.scope, "approvals", "acceptance", timeout_seconds=0.05)
        is None
    )
    assert relay.flush(db.scope) == 0


def test_approval_no_execution_binding(db: ApprovalDatabase) -> None:
    request = approved(db)
    binding = db.binding(request)
    assert db.queue.validity(db.context(), request.id, binding).valid
    changes = (
        {"case_id": "another"},
        {"requester": db.identity_id("outsider")},
        {"action": ActionReference(id="orders.execute", version=2)},
        {"input_digest": "a" * 64},
    )
    for change in changes:
        changed = ApprovalBinding.model_validate(binding.model_dump() | change)
        assert not db.queue.validity(db.context(), request.id, changed).valid
    other_scope = TenantScope.from_context(db.context(tenant="tenant_b"))
    assert db.store.get(other_scope, request.id) is None
    db.revoke_role("approver1")
    assert not db.queue.validity(db.context(), request.id, binding).valid
    assert db.count("requests") == 1 and db.count("decisions") == 2
    case = db.cases.get(db.context(), "case1")
    assert case is not None and case.state == "OPEN"
