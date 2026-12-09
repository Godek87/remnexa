from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from brain_fabric.domain.fault import FaultError
from fastapi.testclient import TestClient
from psycopg import sql

from brain_memory.domain.activity import (
    ActivityBatch,
    ActivityData,
    ActivityInput,
    ActivityQuery,
    ActivityReceipt,
    ObjectRef,
)
from brain_memory.domain.capture_host import TaskChange
from brain_memory.infrastructure.activity_schema import TABLES
from brain_memory.infrastructure.capture_host_store import _TABLES as HOST_TABLES
from brain_memory.infrastructure.content_schema import TABLES as CONTENT_TABLES
from brain_memory.infrastructure.transcript_schema import TABLES as SPEECH_TABLES
from brain_memory.interfaces.capture_cli import initialize_host
from brain_memory.interfaces.capture_host_http import create_capture_host

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from brain_fabric.domain.scope import TenantScope

    from brain_memory.application.capture_ports import CaptureHostStore
    from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime

pytestmark = pytest.mark.integration


@pytest.fixture
def host(tmp_path: Path) -> Iterator[CaptureHostRuntime]:
    dsn = tmp_path / "database.txt"
    dsn.write_text("postgresql://brain_app@localhost:5432/fabric")
    runtime = initialize_host(tmp_path / "host", dsn, 8822)
    try:
        yield runtime
    finally:
        tenant = runtime.store.ns.scope.tenant_id
        with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
            for name in (
                *CONTENT_TABLES,
                *SPEECH_TABLES,
                *HOST_TABLES,
                *TABLES,
                "brain_memory_projection_v1",
                "remnexa_sources_v1",
                "brain_memory_state_v1",
            ):
                admin.execute(
                    sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                        sql.Identifier(name)
                    ),
                    (tenant,),
                )


def test_b01_host_commit(
    host: CaptureHostRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    store: CaptureHostStore = host.store
    _, session = store.open_session("alice")
    command = TaskChange(operation_id=uuid4().hex, revision=1, state="completed")
    original = store.change(session, "alice", "release-notes", command)
    assert original.task.revision == 2 and original.memory_delivery == "pending"
    repeated = store.change(session, "alice", "release-notes", command)
    assert repeated.repeated and repeated.event == original.event
    assert len(store.pending()) == 1
    with pytest.raises(FaultError):
        store.change(
            session,
            "alice",
            "release-notes",
            command.model_copy(update={"operation_id": uuid4().hex}),
        )
    with pytest.raises(FaultError):
        store.change(session, "bob", "release-notes", command)
    # Relay committed to Memory, but host marker was lost.
    from brain_memory.application.activity import ActivityMemory

    def unavailable(
        self: ActivityMemory, batch: ActivityBatch
    ) -> tuple[ActivityReceipt, ...]:
        return tuple(
            ActivityReceipt(event_id=item.event_id, status="retryable")
            for item in batch.events
        )

    with monkeypatch.context() as patch:
        patch.setattr(ActivityMemory, "ingest", unavailable)
        pending = host.process()
        assert pending["host_delivered"] == 0 and pending["pending_host"] == 1
    receipt = host.memory("backend").ingest(ActivityBatch(events=(original.event,)))[0]
    assert receipt.status == "accepted"
    assert host.service.relay() == 1 and store.pending() == ()
    assert (
        host.memory("backend").ingest(ActivityBatch(events=(original.event,)))[0].status
        == "duplicate"
    )
    connection = host.store.scoped.connection

    @contextmanager
    def fail_after_sql(scope: TenantScope | None) -> Iterator[psycopg.Connection]:
        with connection(scope) as conn:
            yield conn
            raise psycopg.OperationalError("injected host rollback before commit")

    next_command = TaskChange(operation_id=uuid4().hex, revision=2, state="in_progress")
    with monkeypatch.context() as patch:
        patch.setattr(host.store.scoped, "connection", fail_after_sql)
        with pytest.raises(psycopg.OperationalError):
            store.change(session, "alice", "release-notes", next_command)
    assert (
        next(t for t in store.tasks() if t.identifier == "release-notes").revision == 2
    )
    assert store.pending() == ()
    result = store.change(session, "alice", "release-notes", next_command)
    assert result.event.sequence == 2
    from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime

    restarted = CaptureHostRuntime(host.directory)
    assert len(restarted.store.pending()) == 1
    assert restarted.process()["host_delivered"] == 1
    assert restarted.store.pending() == ()


def test_b02_host_session(host: CaptureHostRuntime) -> None:
    client = TestClient(create_capture_host(host), base_url=host.config.origin)
    assert client.post("/api/session", json={"member": "alice"}).status_code == 403
    client.headers["origin"] = host.config.origin
    session = client.post("/api/session", json={"member": "alice"}).json()
    assert "csrf" in session
    assert (
        "HttpOnly"
        in client.post("/api/session", json={"member": "alice"}).headers["set-cookie"]
    )
    session = client.get("/api/bootstrap").json()["session"]
    client.headers["x-csrf-token"] = session["csrf"]
    item = ActivityInput(
        event_id=uuid4().hex,
        event_type="ui.element_activated",
        occurred_at=datetime.now(UTC),
        stream_id="browser-tab",
        sequence=1,
        session_id=session["epoch"],
        objects=(ObjectRef(kind="task", identifier="release-notes"),),
        data=ActivityData(label="task.open"),
    )
    body = {
        "epoch": session["epoch"],
        "batch": {"events": [item.model_dump(mode="json")]},
    }
    accepted = client.post("/api/capture", json=body)
    assert accepted.status_code == 200 and accepted.json()[0]["status"] == "accepted"
    identifier = accepted.json()[0]["identifier"]
    original = host.memory("alice").read(identifier)
    assert (
        original is not None
        and original.person_id == "alice"
        and original.authority == "browser_observation"
    )
    assert host.memory("bob").read(identifier) is None
    forged = {
        "epoch": session["epoch"],
        "batch": {"events": [{**item.model_dump(mode="json"), "account_id": "bob"}]},
    }
    assert client.post("/api/capture", json=forged).status_code == 403
    forged_event = {
        **item.model_dump(mode="json"),
        "event_type": "business.record_updated",
    }
    assert (
        client.post(
            "/api/capture",
            json={"epoch": session["epoch"], "batch": {"events": [forged_event]}},
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/api/tasks/release-notes",
            json={
                "operation_id": uuid4().hex,
                "revision": 1,
                "state": "completed",
                "person_id": "bob",
            },
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/capture", json=body, headers={"x-csrf-token": "invalid"}
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/api/capture", json=body, headers={"origin": "http://evil.example"}
        ).status_code
        == 403
    )
    assert client.delete("/api/session").status_code == 200
    assert client.post("/api/capture", json=body).status_code == 401
    next_session = client.post("/api/session", json={"member": "bob"}).json()
    client.headers["x-csrf-token"] = next_session["csrf"]
    assert client.post("/api/capture", json=body).status_code == 403
    client.headers["origin"] = "http://evil.example"
    assert client.post("/api/session", json={"member": "alice"}).status_code == 403
    query = ActivityQuery(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2030, 1, 1, tzinfo=UTC),
        known_at=datetime.now(UTC),
    )
    assert host.memory("bob").page(query).entries == ()


def test_b06_cli_receipt(host: CaptureHostRuntime, tmp_path: Path) -> None:
    """Реальный subprocess сохраняет исходник до отправки и повторяет тот же ID."""
    import json
    import subprocess
    import sys

    receipt_file = tmp_path / "explicit-command.json"
    command = [
        sys.executable,
        "-m",
        "brain_memory.interfaces.capture_cli",
        "record-cli",
        "--directory",
        str(host.directory),
        "--receipt-file",
        str(receipt_file),
        "--exit-code",
        "7",
    ]
    first = json.loads(
        subprocess.run(command, check=True, capture_output=True, text=True).stdout  # noqa: S603 -- fixed argv, test-owned paths
    )
    second = json.loads(
        subprocess.run(command, check=True, capture_output=True, text=True).stdout  # noqa: S603 -- fixed argv, test-owned paths
    )
    assert first["status"] == "accepted" and second["status"] == "duplicate"
    assert first["identifier"] == second["identifier"]
    assert first["input_sha256"] == second["input_sha256"]
    assert receipt_file.stat().st_mode & 0o777 == 0o600
    original = host.memory("operator").read(first["identifier"])
    assert original is not None and original.person_id is None
    assert original.payload.data.exit_code == 7
    assert original.payload.event_type == "cli.command_finished"
    assert host.memory("alice").read(first["identifier"]) is None
    assert host.process()["processed"] == 1
