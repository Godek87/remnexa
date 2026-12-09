"""CH-048: ровно 10 сценариев на живых source/control/transport PostgreSQL."""

import os
import selectors
import signal
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from _cdc_support import Clock, Harness, assemble
from brain_fabric import FaultError, create_root_context
from brain_fabric.infrastructure.event_transport_schema import install_event_transport
from psycopg import sql

from brain_data.application.cdc import (
    CdcCheckpointStore,
    CdcIngestor,
    SnapshotReader,
    cdc_topic,
    decode_cdc_event,
)
from brain_data.domain.cdc import CdcBatch, CdcTable
from brain_data.infrastructure.cdc_postgres import PostgresSnapshotReader
from brain_data.infrastructure.cdc_schema import install_cdc_schema

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration
ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)
RUNNER = Path(__file__).with_name("_cdc_runner.py")


@dataclass(frozen=True)
class Database:
    base: str
    harness: Harness

    def source(self) -> psycopg.Connection:
        conn = psycopg.connect(ADMIN_DSN)
        conn.execute(
            sql.SQL("SET search_path TO {},pg_catalog").format(
                sql.Identifier(self.base + "_s")
            )
        )
        return conn

    def insert(self, key: int, text: str = "hello", tenant: str = "tenant_a") -> None:
        with self.source() as conn:
            conn.execute("INSERT INTO orders VALUES (%s,%s,%s)", (tenant, key, text))

    def count(self, schema_suffix: str, table: str) -> int:
        with psycopg.connect(ADMIN_DSN) as conn:
            row = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(
                    sql.Identifier(self.base + schema_suffix, table)
                )
            ).fetchone()
        assert row is not None
        return int(row[0])


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> Iterator[Database]:
    base = "ch048_" + uuid4().hex
    monkeypatch.setenv("CH048_APP_DSN", APP_DSN)
    with psycopg.connect(APP_DSN) as conn:
        role_row = conn.execute("SELECT current_user").fetchone()
        assert role_row is not None
        role = str(role_row[0])
    with psycopg.connect(ADMIN_DSN) as conn:
        assert 170000 <= conn.info.server_version < 180000
        install_cdc_schema(conn, schema=base + "_c", app_role=role)
        install_cdc_schema(conn, schema=base + "_c", app_role=role)
        install_event_transport(conn, schema=base + "_t", app_role=role)
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(base + "_s")))
        conn.execute(
            sql.SQL(
                "CREATE TABLE {} (tenant_id text NOT NULL,id int NOT NULL,"
                "body text NOT NULL,PRIMARY KEY(tenant_id,id))"
            ).format(sql.Identifier(base + "_s", "orders"))
        )
        conn.execute(
            sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(
                sql.Identifier(base + "_s", "orders")
            )
        )
        conn.execute(
            sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(
                sql.Identifier(base + "_s", "orders")
            )
        )
        conn.execute(
            sql.SQL(
                "CREATE POLICY tenant_isolation ON {} "
                "USING(tenant_id=current_setting('app.tenant_id',true))"
            ).format(sql.Identifier(base + "_s", "orders"))
        )
        conn.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(base + "_s"), sql.Identifier(role)
            )
        )
        conn.execute(
            sql.SQL("GRANT SELECT ON {} TO {}").format(
                sql.Identifier(base + "_s", "orders"), sql.Identifier(role)
            )
        )
    try:
        yield Database(base, assemble(base))
    finally:
        with psycopg.connect(ADMIN_DSN) as conn:
            for suffix in ("_c", "_t", "_s"):
                conn.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(
                        sql.Identifier(base + suffix)
                    )
                )


def captured(h: Harness) -> CdcBatch:
    batch = h.ingestor.capture("orders", h.table)
    assert batch is not None
    return batch


def received(h: Harness) -> CdcBatch:
    scope = h.registry.scope
    delivery = h.transport.receive(
        scope, cdc_topic(scope.tenant_id, "orders"), "test", timeout_seconds=2
    )
    assert delivery is not None
    batch = decode_cdc_event(delivery.event)
    h.transport.acknowledge(scope, delivery)
    return batch


@contextmanager
def worker(db: Database, mode: str) -> Iterator[subprocess.Popen[str]]:
    command = [sys.executable, str(RUNNER), mode]
    with subprocess.Popen(  # noqa: S603 -- собственный runner и Python interpreter
        command,
        env={**os.environ, "CH048_SCHEMA": db.base},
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
        assert selector.select(timeout=10), "CDC runner handshake timeout"
        line = process.stdout.readline()
    if not line:
        assert process.stderr is not None
        raise RuntimeError(process.stderr.read())
    return str(line).strip()


def kill(process: subprocess.Popen[str]) -> None:
    os.kill(process.pid, signal.SIGKILL)
    assert process.wait(timeout=10) == -signal.SIGKILL


def test_cdc_insert_update_delete(db: Database) -> None:
    h = db.harness
    for key in (1, 2, 3):
        db.insert(key)
    initial = captured(h)
    assert [r["id"] for r in initial.delta.rows] == [1, 2, 3]
    assert h.ingestor.capture("orders", h.table) is None
    with db.source() as conn:
        conn.execute("UPDATE orders SET body='changed' WHERE id=1")
        conn.execute("DELETE FROM orders WHERE id=2")
    changed = captured(h)
    assert changed.delta.rows == (
        {"tenant_id": "tenant_a", "id": 1, "body": "changed"},
    )
    assert changed.delta.deleted == ({"tenant_id": "tenant_a", "id": "2"},)
    assert h.ingestor.dispatch("orders", h.table) == (1, 2)
    assert received(h) == initial
    assert received(h) == changed


def test_cdc_epoch_version(db: Database) -> None:
    h = db.harness
    reader: SnapshotReader = PostgresSnapshotReader(Clock())
    store: CdcCheckpointStore = h.checkpoint
    assert reader is not None and store is h.checkpoint
    db.insert(1)
    first = captured(h)
    db.insert(2)
    second = captured(h)
    assert first.source_version < second.source_version
    assert first.epoch.id < second.epoch.id
    assert first.epoch.epoch_class == "BEST_EFFORT"
    assert first.epoch.positions[0].accuracy == "lower_bound"
    assert "/" in str(first.epoch.positions[0].value)
    assert first.delta.source_epoch == first.epoch.id
    events = store.events(h.registry.scope, "orders")
    assert decode_cdc_event(events[0]).epoch == first.epoch
    assert events[0].provenance.inputs == ("orders",)


def test_cdc_capture_sigkill(db: Database) -> None:
    db.insert(1)
    with worker(db, "capture") as process:
        batch = CdcBatch.model_validate_json(ready(process))
        kill(process)
    with db.source() as conn:
        conn.execute("DELETE FROM orders")
    with worker(db, "dispatch") as process:
        assert ready(process) == "(1,)"
        assert process.wait(timeout=5) == 0
    assert received(db.harness) == batch


def test_cdc_publish_sigkill(db: Database) -> None:
    db.insert(1)
    expected = captured(db.harness)
    with worker(db, "publish_pause") as process:
        assert ready(process) == "published_committed"
        assert db.count("_t", "outbox") == 1
        kill(process)
    with worker(db, "dispatch") as process:
        assert ready(process) == "(1,)"
        assert process.wait(timeout=5) == 0
    assert db.count("_t", "outbox") == 1
    assert received(db.harness) == expected
    assert db.harness.ingestor.dispatch("orders", db.harness.table) == ()


def test_cdc_late_replay_order(db: Database) -> None:
    h = db.harness
    for key in (1, 2, 3):
        db.insert(key)
        captured(h)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(h.ingestor.dispatch, "orders", h.table) for _ in range(2)
        ]
        assert sorted(p for f in futures for p in f.result(timeout=10)) == [1, 2, 3]
    batches = [received(h) for _ in range(3)]
    assert [b.source_version for b in batches] == sorted(
        b.source_version for b in batches
    )
    old = h.checkpoint.events(h.registry.scope, "orders")[0]
    assert (
        h.transport.publish(h.registry.scope, cdc_topic("tenant_a", "orders"), old) == 1
    )
    assert db.count("_t", "outbox") == 3


def test_cdc_tenant_isolation(db: Database) -> None:
    a = db.harness
    b = assemble(db.base, "tenant_b")
    db.insert(1, tenant="tenant_a")
    db.insert(2, tenant="tenant_b")
    assert captured(a).delta.rows[0]["id"] == 1
    assert captured(b).delta.rows[0]["id"] == 2
    a.ingestor.dispatch("orders", a.table)
    b.ingestor.dispatch("orders", b.table)
    assert received(a).epoch.tenant_id == "tenant_a"
    assert received(b).epoch.tenant_id == "tenant_b"
    assert len(a.checkpoint.events(a.registry.scope, "orders")) == 1
    with psycopg.connect(APP_DSN) as conn:
        conn.execute("SELECT set_config('app.tenant_id','tenant_a',true)")
        rows = conn.execute(
            sql.SQL("SELECT DISTINCT tenant_id FROM {}").format(
                sql.Identifier(db.base + "_c", "batches")
            )
        ).fetchall()
        assert rows == [("tenant_a",)]
    with pytest.raises(FaultError, match=r"scope\.escalation_denied"):
        CdcIngestor(
            create_root_context(tenant_id="tenant_b", actor="bad"),
            a.registry,
            a.secrets,
            PostgresSnapshotReader(Clock()),
            a.checkpoint,
            a.transport,
        )


def test_cdc_source_authorization(db: Database) -> None:
    h = db.harness
    start = h.secrets.calls
    with pytest.raises(FaultError, match=r"source\.not_registered"):
        h.ingestor.capture("missing", h.table)
    manifest = h.registry.get("orders")
    for update, pattern in (
        ({"mode": "READ_ONLY"}, r"source\.mode_violation"),
        ({"status": "DISABLED"}, r"cdc\.invalid_source"),
        ({"kind": "mysql"}, r"cdc\.invalid_source"),
    ):
        h.registry.register(manifest.model_copy(update=update))
        with pytest.raises(FaultError, match=pattern):
            h.ingestor.capture("orders", h.table)
    assert h.secrets.calls == start
    assert db.count("_c", "streams") == 0


def test_cdc_outage_recovery(db: Database) -> None:
    h = db.harness
    db.insert(1)
    first = captured(h)
    with db.source() as conn:
        conn.execute("ALTER TABLE orders RENAME TO offline")
    try:
        with pytest.raises(FaultError, match=r"cdc\.(unavailable|schema_changed)"):
            h.ingestor.capture("orders", h.table)
        assert len(h.checkpoint.events(h.registry.scope, "orders")) == 1
    finally:
        with db.source() as conn:
            conn.execute("ALTER TABLE offline RENAME TO orders")
    with psycopg.connect(ADMIN_DSN) as conn:
        conn.execute(
            sql.SQL("ALTER TABLE {} RENAME TO offline").format(
                sql.Identifier(db.base + "_t", "outbox")
            )
        )
    try:
        with pytest.raises(FaultError, match=r"transport\.unavailable"):
            h.ingestor.dispatch("orders", h.table)
    finally:
        with psycopg.connect(ADMIN_DSN) as conn:
            conn.execute(
                sql.SQL("ALTER TABLE {} RENAME TO outbox").format(
                    sql.Identifier(db.base + "_t", "offline")
                )
            )
    assert h.ingestor.dispatch("orders", h.table) == (1,)
    assert received(h) == first


def test_cdc_detector_compatibility(db: Database) -> None:
    # CH-015 приходит из main после ревью; его реализация здесь не копируется.
    from brain_data.application.semantic_change_detector import SemanticChangeDetector
    from brain_data.domain.projection import DataDelta

    h = db.harness
    detector = SemanticChangeDetector(
        semantic_columns=("body",), known_columns=("tenant_id", "id", "body")
    )
    db.insert(1)
    captured(h)
    assert h.ingestor.dispatch("orders", h.table) == (1,)
    initial = received(h)
    assert isinstance(initial.delta, DataDelta)
    prior = initial.delta.rows[0]
    assert detector.needs_revectorization(None, prior)
    assert not detector.needs_revectorization(prior, prior)
    with db.source() as conn:
        conn.execute("UPDATE orders SET body = %s WHERE id = %s", ("changed", 1))
    captured(h)
    assert h.ingestor.dispatch("orders", h.table) == (2,)
    changed = received(h)
    assert detector.needs_revectorization(prior, changed.delta.rows[0])
    with db.source() as conn:
        conn.execute("DELETE FROM orders WHERE id = %s", (1,))
    captured(h)
    assert h.ingestor.dispatch("orders", h.table) == (3,)
    removed = received(h)
    assert removed.delta.rows == ()
    assert removed.delta.deleted == ({"tenant_id": "tenant_a", "id": "1"},)


def test_cdc_schema_limits(db: Database) -> None:
    h = db.harness
    db.insert(1)
    captured(h)
    other = CdcTable(
        namespace=h.table.namespace, name="other", primary_key=h.table.primary_key
    )
    with pytest.raises(FaultError, match=r"cdc\.schema_changed"):
        h.ingestor.capture("orders", other)
    db.insert(2)
    reader = PostgresSnapshotReader(Clock(), max_rows=1)
    with pytest.raises(FaultError, match=r"cdc\.snapshot_limit"):
        reader.capture(h.registry.get("orders"), h.table, APP_DSN)
    reader = PostgresSnapshotReader(Clock(), max_bytes=1)
    with pytest.raises(FaultError, match=r"cdc\.snapshot_limit"):
        reader.capture(h.registry.get("orders"), h.table, APP_DSN)
    with pytest.raises(FaultError, match=r"scope\.escalation_denied"):
        reader.capture(h.registry.get("orders"), h.table, ADMIN_DSN)
    with db.source() as conn:
        conn.execute("ALTER TABLE orders DROP CONSTRAINT orders_pkey")
    with pytest.raises(FaultError, match=r"cdc\.schema_changed"):
        h.ingestor.capture("orders", h.table)
    with db.source() as conn:
        conn.execute("ALTER TABLE orders DISABLE ROW LEVEL SECURITY")
    with pytest.raises(FaultError, match=r"cdc\.schema_changed"):
        h.ingestor.capture("orders", h.table)
    assert db.count("_c", "batches") == 1
