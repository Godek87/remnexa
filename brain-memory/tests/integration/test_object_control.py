"""S08-B controls on actual PostgreSQL originals, receipts and delayed pointers."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError
from psycopg import sql

from brain_memory.application.object_control import ActivityObjectControl
from brain_memory.domain.activity import ActivityBatch, ObjectRef
from brain_memory.domain.object_control import ObjectCommand, ObjectTarget
from brain_memory.infrastructure.activity_processing import PostgresActivityQueue
from brain_memory.infrastructure.customer_identity import CustomerPermissions
from brain_memory.infrastructure.object_control_schema import TABLES
from brain_memory.infrastructure.object_control_store import PostgresObjectControl
from brain_memory.interfaces.config import ServerConfig
from tests.activity_support import BACKEND, NOW, TASK, ActivityCustomer, event, query

if TYPE_CHECKING:
    from collections.abc import Iterator
    from datetime import datetime
    from pathlib import Path

    from brain_memory.application.object_control import ObjectControlStore
    from brain_memory.domain.object_control import (
        ObjectAction,
        ObjectReceipt,
        ObjectState,
    )
    from brain_memory.interfaces.runtime import CustomerRuntime

pytestmark = pytest.mark.integration
TARGET = ObjectTarget(producer=BACKEND.identifier, object=TASK)


@pytest.fixture
def customer(tmp_path: Path) -> Iterator[ActivityCustomer]:
    value = ActivityCustomer(tmp_path / "object-control")
    try:
        yield value
    finally:
        value.cleanup()


def control(
    customer: ActivityCustomer,
    *,
    key: str = "operator",
    namespace: str = "work",
    runtime: CustomerRuntime | None = None,
) -> ActivityObjectControl:
    current = runtime or customer.runtime
    access = current.access(key, namespace)
    store: ObjectControlStore = PostgresObjectControl(current.scoped, access.namespace)
    return ActivityObjectControl(current.activity(access), store, current.clock)


def command(
    action: ObjectAction,
    version: int,
    operation: str,
    target: ObjectTarget = TARGET,
) -> ObjectCommand:
    return ObjectCommand(
        target=target, action=action, expected_version=version, operation_id=operation
    )


def originals(customer: ActivityCustomer) -> int:
    with customer.runtime.scoped.connection(customer.scope) as connection:
        row = connection.execute(
            "SELECT count(*) FROM remnexa_activity_originals_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s",
            (customer.scope.tenant_id, customer.access.namespace.key),
        ).fetchone()
    assert row is not None
    return int(row[0])


def drain(customer: ActivityCustomer) -> None:
    while customer.worker.publish_pending():
        pass
    for _ in range(500):
        if customer.worker.process_once() is None:
            return
    raise AssertionError("activity worker did not drain its bounded test queue")


def test_quarantine_hides_existing_and_future_reads(customer: ActivityCustomer) -> None:
    customer.identity()
    ids = [str(customer.send(event(i))["identifier"]) for i in range(1, 5)]
    retained = customer.memory.page(query(1))
    assert retained.next_cursor is not None
    original = customer.memory.read(ids[0])
    assert original is not None
    queue = PostgresActivityQueue(customer.runtime.scoped, customer.access.namespace)
    pointer = queue.pending()[0]
    assert queue.project(pointer.subject.id, str(pointer.payload["source_hash"]))
    service = control(customer)
    receipt = service.apply(command("quarantine", 0, "quarantine-one"))
    assert receipt.state.state == "quarantined" and receipt.state.version == 1
    assert receipt.removed == 0 and not receipt.duplicate
    assert originals(customer) == 4
    assert all(customer.memory.read(identifier) is None for identifier in ids)
    assert customer.memory.page(query()).entries == ()
    assert (
        customer.memory.page(
            query(1).model_copy(update={"cursor": retained.next_cursor})
        ).entries
        == ()
    )
    assert (
        customer.memory.verify(customer.access.context, original.evidence) == "unknown"
    )
    assert queue.pending() == ()
    assert not queue.project(pointer.subject.id, str(pointer.payload["source_hash"]))
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 0
    for value in (
        event(1),
        event(20),
        event(21).model_copy(
            update={
                "objects": (
                    ObjectRef(
                        kind=TASK.kind, identifier=TASK.identifier, revision="later"
                    ),
                )
            }
        ),
    ):
        assert customer.send(value)["status"] == "rejected"
    with pytest.raises(FaultError):
        customer.memory.ledger.append(customer.access.context, BACKEND, event(22))


def test_restricted_rows_do_not_starve_current_or_retained_pages(
    customer: ActivityCustomer,
) -> None:
    for number in (1, 2):
        customer.send(
            event(number).model_copy(
                update={"occurred_at": NOW + timedelta(minutes=number)}
            )
        )
    visible = customer.send(
        event(3, objects=(ObjectRef(kind="task", identifier="visible"),)).model_copy(
            update={"occurred_at": NOW + timedelta(minutes=3)}
        )
    )
    retained = customer.memory.page(query(1))
    assert retained.next_cursor is not None
    control(customer).apply(command("quarantine", 0, "hide-earlier"))
    for request in (
        query(1),
        query(1).model_copy(update={"cursor": retained.next_cursor}),
    ):
        page = customer.memory.page(request)
        assert tuple(entry.identifier for entry in page.entries) == (
            visible["identifier"],
        )
        assert page.next_cursor is None


def test_scope_producer_and_other_object_are_independent(
    customer: ActivityCustomer,
) -> None:
    hidden = customer.send(event(1))
    unrelated = customer.send(
        event(2, objects=(ObjectRef(kind="task", identifier="task-2"),))
    )
    private_access = customer.runtime.access("operator", "private")
    private = customer.runtime.activity(private_access)
    private_id = private.ingest(ActivityBatch(events=(event(1),)))[0].identifier
    other_access = customer.runtime.access("otherop", "other")
    other = customer.runtime.activity(other_access)
    other_id = other.ingest(ActivityBatch(events=(event(1),)))[0].identifier
    second_producer = BACKEND.model_copy(update={"identifier": "another-backend"})
    producer_entry = customer.memory.ledger.append(
        customer.access.context, second_producer, event(1)
    )
    service = control(customer)
    service.apply(command("quarantine", 0, "restrict"))
    assert customer.memory.read(str(hidden["identifier"])) is None
    assert customer.memory.read(str(unrelated["identifier"])) is not None
    assert private_id is not None and private.read(private_id) is not None
    assert other_id is not None and other.read(other_id) is not None
    assert producer_entry.identifier is not None
    assert customer.memory.read(producer_entry.identifier) is not None
    assert control(customer, namespace="private").status(TARGET) is None
    assert control(customer, key="otherop", namespace="other").status(TARGET) is None
    assert (
        service.status(TARGET.model_copy(update={"producer": "another-backend"}))
        is None
    )
    foreign = control(customer, key="otherop", namespace="other")
    foreign.apply(command("quarantine", 0, "foreign"))
    with customer.runtime.scoped.connection(customer.scope) as connection:
        for table in TABLES:
            tenants = connection.execute(
                sql.SQL("SELECT DISTINCT tenant_id FROM {}").format(
                    sql.Identifier(table)
                )
            ).fetchall()
            assert tenants == [(customer.scope.tenant_id,)]
            flags = connection.execute(
                "SELECT relrowsecurity,relforcerowsecurity FROM pg_class "
                "WHERE oid=%s::regclass",
                (table,),
            ).fetchone()
            assert flags == (True, True)


def test_idempotency_collision_and_historical_receipt(
    customer: ActivityCustomer,
) -> None:
    service = control(customer)
    initial = command("quarantine", 0, "operation")
    first = service.apply(initial)
    released = service.apply(command("release", 1, "release"))
    assert released.state.state == "released" and released.state.version == 2
    again = service.apply(initial)
    assert again.duplicate and again.state == first.state
    assert again.removed == first.removed and again.remaining == first.remaining
    assert service.status(TARGET) == released.state
    for altered in (
        initial.model_copy(update={"reason": "access_revoked"}),
        initial.model_copy(update={"action": "erase"}),
        initial.model_copy(update={"expected_version": 2}),
        initial.model_copy(update={"hint_hash": "a" * 64}),
        initial.model_copy(
            update={"target": TARGET.model_copy(update={"producer": "another"})}
        ),
    ):
        with pytest.raises(FaultError):
            service.apply(altered)
    assert service.status(TARGET) == released.state


def test_released_object_reappears_and_can_ingest(customer: ActivityCustomer) -> None:
    identifier = str(customer.send(event(1))["identifier"])
    drain(customer)
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 1
    service = control(customer)
    service.apply(command("quarantine", 0, "hold"))
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 0
    service.apply(command("release", 1, "release"))
    assert customer.memory.read(identifier) is not None
    assert service.rebuild(TARGET) == 1
    assert service.rebuild(TARGET) == 0
    assert customer.send(event(1))["status"] == "duplicate"
    assert customer.send(event(2))["status"] == "accepted"
    drain(customer)
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 2


def test_rebuild_respects_every_object_guard(customer: ActivityCustomer) -> None:
    related = ObjectRef(kind="case", identifier="case-1")
    second = ObjectTarget(producer=BACKEND.identifier, object=related)
    shared = customer.send(event(1, objects=(TASK, related)))
    visible = customer.send(event(2))
    service = control(customer)
    service.apply(command("quarantine", 0, "first-hold"))
    service.apply(command("quarantine", 0, "second-hold", second))
    with pytest.raises(FaultError):
        service.rebuild(TARGET)
    service.apply(command("release", 1, "first-release"))
    assert service.rebuild(TARGET) == 1
    assert customer.memory.read(str(shared["identifier"])) is None
    assert customer.memory.read(str(visible["identifier"])) is not None
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 1
    service.apply(command("release", 1, "second-release", second))
    assert service.rebuild(second) == 1
    assert service.rebuild(TARGET) == 0
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 2


def test_rebuild_is_bounded_restartable_and_idempotent(
    customer: ActivityCustomer,
) -> None:
    for start, stop in ((1, 101), (101, 106)):
        receipts = customer.memory.ingest(
            ActivityBatch(events=tuple(event(i) for i in range(start, stop)))
        )
        assert all(receipt.status == "accepted" for receipt in receipts), receipts
    service = control(customer)
    service.apply(command("quarantine", 0, "hold"))
    service.apply(command("release", 1, "release"))
    assert service.rebuild(TARGET) == 100
    restarted = control(customer, runtime=customer.restart())
    assert restarted.rebuild(TARGET) == 5
    assert restarted.rebuild(TARGET) == 0
    assert originals(customer) == 105
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 105


def test_delayed_pointer_cannot_rebuild_restricted_projection(
    customer: ActivityCustomer,
) -> None:
    identifier = str(customer.send(event(1))["identifier"])
    queue = PostgresActivityQueue(customer.runtime.scoped, customer.access.namespace)
    pointer = queue.pending()[0]
    assert set(pointer.payload) == {"namespace_key", "source_hash"}
    customer.worker.publish_pending()
    service = control(customer)
    service.apply(command("erase", 0, "erase"))
    assert customer.worker.process_once() == identifier
    assert not queue.project(identifier, str(pointer.payload["source_hash"]))
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").projected == 0
    assert customer.memory.read(identifier) is None


def test_bounded_purge_restart_and_permanent_tombstone(
    customer: ActivityCustomer,
) -> None:
    for start, stop in ((1, 101), (101, 106)):
        receipts = customer.memory.ingest(
            ActivityBatch(events=tuple(event(i) for i in range(start, stop)))
        )
        assert all(receipt.status == "accepted" for receipt in receipts), receipts
    unrelated = customer.send(
        event(106, objects=(ObjectRef(kind="task", identifier="task-2"),))
    )
    assert originals(customer) == 106
    service = control(customer)
    erasing = service.apply(command("erase", 0, "erase"))
    assert erasing.state.state == "erasing" and erasing.removed == 0
    assert originals(customer) == 106
    with pytest.raises(FaultError):
        service.apply(command("release", 1, "invalid-release"))
    first_command = command("purge", 1, "purge-one")
    first = service.apply(first_command)
    assert first.removed == 100 and first.remaining
    assert first.state.version == 2 and first.state.state == "erasing"
    assert originals(customer) == 6
    restarted = control(customer, runtime=customer.restart())
    duplicate = restarted.apply(first_command)
    assert duplicate.duplicate and duplicate.removed == 100
    assert duplicate.state == first.state and originals(customer) == 6
    final = restarted.apply(command("purge", 2, "purge-two"))
    assert final.removed == 5 and not final.remaining
    assert final.state.version == 3 and final.state.state == "erased"
    assert originals(customer) == 1
    assert customer.memory.read(str(unrelated["identifier"])) is not None
    assert customer.memory.coverage(BACKEND.identifier, "stream-one").erased == 105
    assert customer.send(event(1))["status"] == "rejected"
    assert customer.send(event(999))["status"] == "rejected"
    with pytest.raises(FaultError):
        restarted.apply(command("release", 3, "resurrect"))
    assert control(customer, runtime=customer.restart()).status(TARGET) == final.state


@pytest.mark.parametrize("key", ["producer", "viewer", "auditor"])
def test_ingest_or_read_keys_cannot_control_objects(
    customer: ActivityCustomer, key: str
) -> None:
    service = control(customer, key=key)
    with pytest.raises(FaultError):
        service.status(TARGET)
    with pytest.raises(FaultError):
        service.apply(
            command("erase", 0, "upstream-hint").model_copy(
                update={"reason": "upstream_deleted", "hint_hash": "a" * 64}
            )
        )
    with pytest.raises(FaultError):
        service.rebuild(TARGET)
    assert control(customer).status(TARGET) is None


def revoke_authority(
    customer: ActivityCustomer, service: ActivityObjectControl, revocation: str
) -> None:
    if revocation == "credential":
        (customer.directory / "secrets/operator-hash").unlink()
    else:
        payload = customer.config.model_dump()
        keys = dict(customer.config.keys)
        grant = keys["operator"]
        keys["operator"] = grant.model_copy(
            update={"grants": dict(grant.grants) | {"work": ("activity_read",)}}
        )
        changed = ServerConfig.model_validate(payload | {"keys": keys})
        service.memory.permissions = CustomerPermissions(changed)


@pytest.mark.parametrize("operation", ["apply", "status", "rebuild"])
@pytest.mark.parametrize("revocation", ["credential", "permission"])
def test_current_authority_rechecked_after_operation(
    customer: ActivityCustomer,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
    revocation: str,
) -> None:
    service = control(customer)
    service.apply(command("quarantine", 0, "initial"))
    if operation == "rebuild":
        service.apply(command("release", 1, "release"))

    original_apply, original_status = service.store.apply, service.store.status
    original_rebuild = service.store.rebuild

    def revoked_apply(
        command: ObjectCommand, actor: str, now: datetime
    ) -> ObjectReceipt:
        result = original_apply(command, actor, now)
        revoke_authority(customer, service, revocation)
        return result

    def revoked_status(target: ObjectTarget) -> ObjectState | None:
        result = original_status(target)
        revoke_authority(customer, service, revocation)
        return result

    def revoked_rebuild(target: ObjectTarget) -> int:
        result = original_rebuild(target)
        revoke_authority(customer, service, revocation)
        return result

    if operation == "apply":
        monkeypatch.setattr(service.store, operation, revoked_apply)
    elif operation == "status":
        monkeypatch.setattr(service.store, operation, revoked_status)
    else:
        monkeypatch.setattr(service.store, operation, revoked_rebuild)
    with pytest.raises(FaultError):
        if operation == "apply":
            service.apply(command("release", 1, "revoked-after-commit"))
        elif operation == "status":
            service.status(TARGET)
        else:
            service.rebuild(TARGET)
    # Already committed state is historical; no response may bypass current auth.
    with pytest.raises(FaultError):
        service.apply(command("quarantine", 0, "initial"))


def test_cas_race_has_one_winner(customer: ActivityCustomer) -> None:
    service = control(customer)
    service.apply(command("quarantine", 0, "initial"))
    barrier = Barrier(2)

    def attempt(action: ObjectAction) -> ObjectReceipt | FaultError:
        barrier.wait(timeout=10)
        try:
            return control(customer).apply(command(action, 1, action))
        except FaultError as error:
            return error

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = tuple(pool.map(attempt, ("release", "erase")))
    assert sum(isinstance(result, FaultError) for result in results) == 1
    state = service.status(TARGET)
    assert state is not None and state.version == 2


def test_append_quarantine_race_cannot_resurrect(customer: ActivityCustomer) -> None:
    barrier = Barrier(2)

    def append() -> None:
        barrier.wait(timeout=10)
        try:
            customer.memory.ledger.append(customer.access.context, BACKEND, event(1))
        except FaultError as error:
            # Either serialization order is allowed; unrelated faults are not.
            assert error.fault.type == "memory.denied"

    def quarantine() -> None:
        barrier.wait(timeout=10)
        control(customer).apply(command("quarantine", 0, "race"))

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = (pool.submit(append), pool.submit(quarantine))
        for future in futures:
            future.result(timeout=15)
    assert customer.memory.page(query()).entries == ()
    assert customer.send(event(1))["status"] == "rejected"
    assert customer.send(event(2))["status"] == "rejected"
