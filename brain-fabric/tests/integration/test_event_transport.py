"""CH-047: 10 Scenario → 10 живых тестов, без skip и без моков PostgreSQL."""

import os
import selectors
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from _event_transport_support import effect, event, transport
from psycopg import sql

from brain_fabric import BrainEvent, FaultError, TenantScope
from brain_fabric.application.event_transport import (
    BufferedEventPublisher,
    EventDelivery,
    EventTransport,
)
from brain_fabric.infrastructure.event_transport_schema import install_event_transport

if TYPE_CHECKING:
    from collections.abc import Iterator

    from brain_fabric.infrastructure.postgres_event_transport import (
        PostgresEventTransport,
    )

pytestmark = pytest.mark.integration
ADMIN_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)
RUNNER = Path(__file__).with_name("_event_transport_runner.py")
SCOPE = TenantScope.for_tenant("tenant_a")


@dataclass(frozen=True)
class Database:
    schema: str
    engine: PostgresEventTransport

    def admin(self) -> psycopg.Connection:
        conn = psycopg.connect(ADMIN_DSN)
        conn.execute(
            sql.SQL("SET search_path TO {}, pg_catalog").format(
                sql.Identifier(self.schema)
            )
        )
        return conn

    def count(self, table: str) -> int:
        with self.admin() as conn:
            row = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
            ).fetchone()
        assert row is not None
        return int(row[0])


@pytest.fixture
def db() -> Iterator[Database]:
    schema = f"ch047_test_{uuid4().hex}"
    with psycopg.connect(APP_DSN) as app:
        row = app.execute("SELECT current_user").fetchone()
        assert row is not None
        role = str(row[0])
    with psycopg.connect(ADMIN_DSN) as conn:
        assert 170000 <= conn.info.server_version < 180000
        install_event_transport(conn, schema=schema, app_role=role)
        install_event_transport(conn, schema=schema, app_role=role)
        conn.execute(
            sql.SQL(
                "CREATE TABLE {} (tenant_id text NOT NULL, event_id text NOT NULL)"
            ).format(sql.Identifier(schema, "effects"))
        )
        conn.execute(
            sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(
                sql.Identifier(schema, "effects")
            )
        )
        conn.execute(
            sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(
                sql.Identifier(schema, "effects")
            )
        )
        conn.execute(
            sql.SQL(
                "CREATE POLICY tenant_isolation ON {} "
                "USING (tenant_id=current_setting('app.tenant_id',true))"
            ).format(sql.Identifier(schema, "effects"))
        )
        conn.execute(
            sql.SQL("GRANT SELECT,INSERT ON {} TO {}").format(
                sql.Identifier(schema, "effects"), sql.Identifier(role)
            )
        )
    try:
        yield Database(schema, transport(APP_DSN, schema))
    finally:
        with psycopg.connect(ADMIN_DSN) as conn:
            conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


class Source:
    def __init__(self, items: tuple[BrainEvent, ...]) -> None:
        self.items = items
        self.drains = 0

    def drain_events(self) -> tuple[BrainEvent, ...]:
        self.drains += 1
        items, self.items = self.items, ()
        return items


@contextmanager
def worker(db: Database, mode: str, event_id: str) -> Iterator[subprocess.Popen[str]]:
    command = [sys.executable, str(RUNNER), mode, event_id]
    with subprocess.Popen(  # noqa: S603 -- собственный runner и sys.executable
        command,
        env={**os.environ, "CH047_APP_DSN": APP_DSN, "CH047_SCHEMA": db.schema},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def ready(process: subprocess.Popen[str]) -> str:
    assert process.stdout is not None
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=10), "runner handshake timeout"
        line = process.stdout.readline()
    if not line:
        assert process.stderr is not None
        raise RuntimeError(process.stderr.read())
    return str(line).strip()


def kill(process: subprocess.Popen[str]) -> None:
    os.kill(process.pid, signal.SIGKILL)
    assert process.wait(timeout=10) == -signal.SIGKILL


def delivery(db: Database, subscriber: str = "worker") -> EventDelivery:
    item = db.engine.receive(SCOPE, "orders", subscriber, timeout_seconds=2)
    assert item is not None
    return item


def test_publish_order_and_envelope(db: Database) -> None:
    port: EventTransport = db.engine  # mypy проверяет фактическое соответствие порту.
    items = (event("first"), event("second"))
    source = Source(items)
    publisher = BufferedEventPublisher(port, source)
    assert publisher.flush(SCOPE, "orders") == (1, 2)
    assert source.drains == 1 and publisher.pending_count == 0
    assert port.publish(SCOPE, "orders", items[0]) == 1
    with pytest.raises(FaultError, match=r"transport\.id_conflict"):
        port.publish(SCOPE, "orders", items[0].model_copy(update={"payload": {"x": 2}}))
    assert db.count("outbox") == 2
    first = delivery(db)
    assert first.event == items[0]
    port.acknowledge(SCOPE, first)
    assert delivery(db).event == items[1]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(port.publish, SCOPE, "orders", event(f"concurrent_{i}"))
            for i in range(2)
        ]
        assert sorted(f.result(timeout=5) for f in futures) == [3, 4]
    with db.admin() as conn:
        rows = conn.execute("SELECT sequence FROM outbox ORDER BY sequence").fetchall()
    assert rows == [(1,), (2,), (3,), (4,)]


def test_ack_and_fencing(db: Database) -> None:
    for name in ("first", "second"):
        db.engine.publish(SCOPE, "orders", event(name))
    old = delivery(db)
    assert db.engine.receive(SCOPE, "orders", "worker") is None
    assert delivery(db, "independent").event.id == "first"
    new = delivery(db)
    assert new.event == old.event and new.token != old.token
    with pytest.raises(FaultError, match=r"transport\.stale_delivery"):
        db.engine.acknowledge(SCOPE, old)
    with pytest.raises(FaultError, match=r"transport\.stale_delivery"):
        db.engine.acknowledge(SCOPE, new.model_copy(update={"event": event("forged")}))
    db.engine.acknowledge(SCOPE, new)
    db.engine.acknowledge(SCOPE, new)
    assert delivery(db).event.id == "second"


def test_consumer_inbox_atomic(db: Database) -> None:
    db.engine.publish(SCOPE, "orders", event("atomic"))
    first = delivery(db)

    def failure(conn: psycopg.Connection, item: BrainEvent) -> None:
        effect(conn, item)
        raise ValueError("rollback")

    with pytest.raises(ValueError, match="rollback"):
        db.engine.process_one(SCOPE, first, failure)
    assert db.count("effects") == db.count("inbox") == 0
    assert db.engine.process_one(SCOPE, first, effect)
    assert not db.engine.process_one(SCOPE, first, effect)
    assert db.count("effects") == db.count("inbox") == 1
    db.engine.publish(SCOPE, "orders", event("killed_effect"))
    with worker(db, "effect_pause", "unused") as process:
        assert ready(process) == "effect_uncommitted"
        assert db.count("effects") == 1
        kill(process)
    with worker(db, "finish", "unused") as process:
        assert ready(process) == "killed_effect"
        assert process.wait(timeout=5) == 0
    assert db.count("effects") == db.count("inbox") == 2


def test_tenant_rls(db: Database) -> None:
    scope_b = TenantScope.for_tenant("tenant_b")
    foreign = event("foreign", "tenant_b")
    db.engine.publish(scope_b, "orders", foreign)
    assert db.engine.receive(SCOPE, "orders", "worker") is None
    assert db.engine.read_audit(SCOPE) == ()
    issued = db.engine.receive(scope_b, "orders", "worker")
    assert issued is not None
    with pytest.raises(FaultError, match=r"scope\.escalation_denied"):
        db.engine.acknowledge(SCOPE, issued)
    with pytest.raises(FaultError, match=r"scope\.escalation_denied"):
        db.engine.publish(SCOPE, "orders", foreign)
    with pytest.raises(FaultError, match=r"scope\.missing_tenant"):
        db.engine.receive(None, "orders", "worker")
    with pytest.raises(FaultError, match=r"scope\.missing_tenant"):
        db.engine.publish(None, "orders", foreign)
    with pytest.raises(FaultError, match=r"scope\.escalation_denied"):
        transport(ADMIN_DSN, db.schema)
    with psycopg.connect(APP_DSN) as conn:
        conn.execute("SELECT set_config('app.tenant_id','tenant_a',true)")
        for table in ("outbox", "audit", "inbox"):
            assert (
                conn.execute(
                    sql.SQL("SELECT * FROM {}").format(sql.Identifier(db.schema, table))
                ).fetchall()
                == []
            )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                sql.SQL(
                    "INSERT INTO {} (tenant_id,topic) VALUES ('tenant_b','forged')"
                ).format(sql.Identifier(db.schema, "topics"))
            )
    with psycopg.connect(APP_DSN) as conn:
        assert (
            conn.execute(
                sql.SQL("SELECT * FROM {}").format(sql.Identifier(db.schema, "outbox"))
            ).fetchall()
            == []
        )


def test_outbox_survives_sigkill(db: Database) -> None:
    with worker(db, "publish", "durable") as process:
        published = BrainEvent.model_validate_json(ready(process))
        assert db.count("outbox") == 1
        kill(process)
    with worker(db, "finish", "unused") as process:
        assert ready(process) == published.id
        assert process.wait(timeout=5) == 0
    assert db.count("effects") == 1
    assert db.engine.receive(SCOPE, "orders", "worker") is None


def test_unacked_consumer_sigkill(db: Database) -> None:
    db.engine.publish(SCOPE, "orders", event("unacked"))
    with worker(db, "receive", "unused") as process:
        previous = EventDelivery.model_validate_json(ready(process))
        kill(process)
    with worker(db, "finish", "unused") as process:
        assert ready(process) == previous.event.id
        assert process.wait(timeout=5) == 0
    assert db.engine.receive(SCOPE, "orders", "worker") is None
    assert db.count("effects") == 1


def test_publisher_retries_outage(db: Database) -> None:
    source = Source((event("retry_1"), event("retry_2")))
    publisher = BufferedEventPublisher(db.engine, source)
    with db.admin() as conn:
        conn.execute("ALTER TABLE outbox RENAME TO temporarily_offline")
    try:
        with pytest.raises(FaultError, match=r"transport\.unavailable"):
            publisher.flush(SCOPE, "orders")
        assert publisher.pending_count == 2 and source.drains == 1
        with pytest.raises(FaultError, match=r"transport\.invalid"):
            publisher.flush(SCOPE, "other")
    finally:
        with db.admin() as conn:
            conn.execute("ALTER TABLE temporarily_offline RENAME TO outbox")
    assert publisher.flush(SCOPE, "orders") == (1, 2)
    assert source.drains == 1 and publisher.pending_count == 0
    assert db.count("outbox") == 2


def test_policy_audit_atomic(db: Database) -> None:
    db.engine.publish(SCOPE, "orders", event("allowed"))
    records = db.engine.read_audit(SCOPE)
    assert len(records) == 1 and records[0].result == "success"
    denied = transport(APP_DSN, db.schema, deny=True)
    with pytest.raises(FaultError, match=r"transport\.denied"):
        denied.publish(SCOPE, "orders", event("secret"))
    records = db.engine.read_audit(SCOPE)
    assert {r.result for r in records} == {"success", "denied"}
    notice = denied.receive(SCOPE, "_policy", "audit")
    assert notice is not None and notice.event.type == "policy.denied"
    assert "quantity" not in notice.event.payload
    assert db.count("outbox") == 2
    with (
        db.admin() as conn,
        pytest.raises(psycopg.errors.RaiseException, match="immutable_violation"),
    ):
        conn.execute("UPDATE audit SET record='{}'::jsonb")
    with (
        psycopg.connect(APP_DSN) as conn,
        pytest.raises(psycopg.errors.InsufficientPrivilege),
    ):
        conn.execute(
            sql.SQL("DELETE FROM {}").format(sql.Identifier(db.schema, "audit"))
        )
    with db.admin() as conn:
        conn.execute("ALTER TABLE audit RENAME TO unavailable_audit")
    try:
        with pytest.raises(FaultError, match=r"transport\.unavailable"):
            db.engine.publish(SCOPE, "orders", event("rollback_audit"))
        assert db.count("outbox") == 2
    finally:
        with db.admin() as conn:
            conn.execute("ALTER TABLE unavailable_audit RENAME TO audit")


def test_unknown_event_rejected(db: Database) -> None:
    for update in ({"type": "unknown"}, {"version": 99}):
        with pytest.raises(FaultError, match=r"event\.unknown_version"):
            db.engine.publish(SCOPE, "orders", event("bad").model_copy(update=update))
    assert db.count("outbox") == db.count("audit") == 0
    assert db.engine.receive(SCOPE, "orders", "worker") is None


def test_notify_and_polling(db: Database) -> None:
    with psycopg.connect(APP_DSN, autocommit=True) as listener:
        listener.execute("LISTEN brain_event_transport_wakeup")
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(
                db.engine.receive, SCOPE, "orders", "waiter", timeout_seconds=2
            )
            db.engine.publish(SCOPE, "orders", event("wakeup"))
            notice = next(listener.notifies(timeout=2, stop_after=1))
            assert notice.payload == ""
            received = future.result(timeout=4)
            assert received is not None and received.event.id == "wakeup"
    # Новый слушатель пропустил старый NOTIFY, но читает durable outbox.
    late = db.engine.receive(SCOPE, "orders", "late", timeout_seconds=1)
    assert late is not None and late.event.id == "wakeup"
    start = time.monotonic()
    assert db.engine.receive(SCOPE, "empty", "none", timeout_seconds=0.15) is None
    assert 0.1 <= time.monotonic() - start < 1.5
