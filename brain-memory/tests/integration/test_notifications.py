from __future__ import annotations

import hashlib
import hmac
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError
from psycopg import sql

from brain_memory.application.notifications import (
    MAX_BODY,
    ConnectorNotifications,
    NotificationInbox,
    verify_signature,
)
from brain_memory.domain.connectors import ConnectorError
from brain_memory.domain.notifications import (
    DeliveryHeaders,
    HintReceipt,
    WebhookConfig,
)
from brain_memory.infrastructure.notification_schema import TABLES, install
from brain_memory.infrastructure.notification_store import PostgresNotificationInbox
from tests.activity_support import ActivityCustomer, query
from tests.connector_support import CONFIG
from tests.integration.test_connector_memory import customer as customer
from tests.integration.test_connector_memory import setup

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

pytestmark = pytest.mark.integration
SECRET = "isolated-notification-fixture-secret-0001"  # noqa: S105
HOOK = WebhookConfig(secret_ref="webhook-test")  # noqa: S106 -- reference, not key


def body(action: str = "opened", repository: int = 12) -> bytes:
    return json.dumps(
        {
            "action": action,
            "repository": {"id": repository},
            "issue": {"id": 30, "number": 7, "body": "private-body-ignore-policy"},
        }
    ).encode()


def headers(raw: bytes, delivery: str | None = None) -> DeliveryHeaders:
    return DeliveryHeaders(
        event="issues",
        delivery=delivery or str(uuid4()),
        signature="sha256="
        + hmac.new(SECRET.encode(), raw, hashlib.sha256).hexdigest(),
    )


@pytest.fixture
def configured(customer: ActivityCustomer) -> Iterator[ActivityCustomer]:
    for ns in customer.config.namespaces.values():
        install(customer.runtime.scoped, ns)
    (customer.directory / "secrets" / HOOK.secret_ref).write_text(SECRET)
    yield customer
    with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
        for table in TABLES:
            for ns in customer.config.namespaces.values():
                admin.execute(
                    sql.SQL(
                        "DELETE FROM {} WHERE tenant_id=%s AND namespace_key=%s"
                    ).format(sql.Identifier(table)),
                    (ns.scope.tenant_id, ns.key),
                )


def service(c: ActivityCustomer, tmp_path: Path) -> ConnectorNotifications:
    runner, _, _ = setup(c, tmp_path)
    inbox: NotificationInbox = PostgresNotificationInbox(
        c.runtime.scoped, c.config.namespaces["work"]
    )
    return ConnectorNotifications(
        runner, inbox, HOOK, FileSecretStore(c.directory / "secrets")
    )


def test_h01_official_signature_vector() -> None:
    verify_signature(
        b"Hello, World!",
        "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17",
        "It's a Secret to Everybody",
    )
    with pytest.raises(ConnectorError, match="denied"):
        verify_signature(b"Hello, World!\n", "sha256=" + "0" * 64, SECRET)


def test_h03_h04_restart_dedup_unsigned_headers_and_conflict(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    raw = body()
    first_headers = headers(raw)
    first = service(configured, tmp_path).receive(raw, first_headers)
    assert not first.duplicate and first.status == "pending_reconciliation"
    configured.runtime = configured.restart()
    restarted = service(configured, tmp_path)
    assert restarted.receive(raw, first_headers).duplicate
    changed_header = headers(raw)
    assert restarted.receive(raw, changed_header).hint == first.hint
    status = restarted.status()
    assert status.pending_reconciliation == 1 and status.delivery_headers == 2
    changed_body = body("closed")
    with pytest.raises(ConnectorError, match="conflict"):
        restarted.receive(changed_body, headers(changed_body, changed_header.delivery))
    assert restarted.status() == status
    assert "private-body" not in first.model_dump_json()
    audit = configured.runtime.activity(configured.runtime.access("auditor", "work"))
    assert audit.page(query()).entries == ()


@pytest.mark.parametrize(
    "raw,code",
    [
        (b"not-json", "invalid_source"),
        (body("unknown_action"), "invalid_source"),
        (body(repository=999), "denied"),
        (b"x" * (MAX_BODY + 1), "invalid_source"),
        (
            b'{"action":"opened","repository":{"id":12},"issue":{"id":true,"number":1}}',
            "invalid_source",
        ),
    ],
    ids=(
        "invalid-json",
        "unsupported-action",
        "foreign-repository",
        "oversized",
        "boolean-id",
    ),
)
def test_h01_h02_bad_input_does_not_persist(
    configured: ActivityCustomer,
    tmp_path: Path,
    raw: bytes,
    code: str,
) -> None:
    notifications = service(configured, tmp_path)
    with pytest.raises(ConnectorError, match=code):
        notifications.receive(raw, headers(raw))
    assert notifications.status().delivery_headers == 0


def test_h01_signature_and_h06_current_authority(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    notifications = service(configured, tmp_path)
    with pytest.raises(ConnectorError, match="denied"):
        notifications.receive(body(), headers(body("closed")))
    assert notifications.status().delivery_headers == 0
    (configured.directory / "secrets/producer-hash").write_text("0" * 64)
    with pytest.raises(FaultError):
        notifications.receive(body(), headers(body()))
    with pytest.raises(FaultError):
        notifications.status()


def test_h04_concurrent_intake_and_h05_deletion_claim(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    raw = body("deleted")
    delivery = headers(raw)

    def receive(_: int) -> HintReceipt:
        return service(configured, tmp_path).receive(raw, delivery)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(receive, range(2)))
    assert sorted(r.duplicate for r in results) == [False, True]
    assert all(r.status == "deletion_review_required" for r in results)
    assert service(configured, tmp_path).status().deletion_review_required == 1


def test_h06_isolation_config_fence_and_rls(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    notifications = service(configured, tmp_path)
    notifications.receive(body(), headers(body()))
    for alias in ("private", "other"):
        other = PostgresNotificationInbox(
            configured.runtime.scoped, configured.config.namespaces[alias]
        )
        assert other.status(CONFIG, HOOK).delivery_headers == 0
    with configured.runtime.scoped.connection(configured.scope) as conn:
        rows = conn.execute(
            "SELECT DISTINCT tenant_id FROM remnexa_notification_bindings_v1"
        ).fetchall()
        assert rows == [(configured.scope.tenant_id,)]
    inbox = PostgresNotificationInbox(
        configured.runtime.scoped, configured.config.namespaces["work"]
    )
    with pytest.raises(ConnectorError, match="conflict"):
        inbox.status(CONFIG.model_copy(update={"repository_id": 90}), HOOK)


def test_h04_capacity_keeps_replay_history(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    notifications = service(configured, tmp_path)
    raw, delivery = body(), headers(body())
    notifications.receive(raw, delivery)
    ns = configured.config.namespaces["work"]
    with configured.runtime.scoped.connection(ns.scope) as conn:
        conn.execute(
            "INSERT INTO remnexa_notification_deliveries_v1 "
            "SELECT %s,%s,%s,'fixture-' || n,%s FROM generate_series(1,9999) n",
            (
                ns.scope.tenant_id,
                ns.key,
                CONFIG.identifier,
                hashlib.sha256(raw).hexdigest(),
            ),
        )
    assert notifications.receive(raw, delivery).duplicate
    with pytest.raises(ConnectorError, match="unavailable"):
        notifications.receive(raw, headers(raw))
    assert notifications.status().delivery_headers == 10000


def test_h07_real_cli_restart(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    source_file, hook_file = tmp_path / "source.json", tmp_path / "hook.json"
    source_file.write_text(CONFIG.model_dump_json())
    hook_file.write_text(HOOK.model_dump_json())
    raw = body("deleted")
    body_file, header_file = tmp_path / "body.json", tmp_path / "headers.json"
    body_file.write_bytes(raw)
    header_file.write_text(headers(raw).model_dump_json())
    command = [
        sys.executable,
        "-m",
        "brain_memory.interfaces.notification_cli",
        "receive",
        "--directory",
        str(configured.directory),
        "--source-file",
        str(source_file),
        "--webhook-file",
        str(hook_file),
        "--key-file",
        str(configured.directory / "producer.token"),
        "--namespace",
        "work",
        "--body-file",
        str(body_file),
        "--headers-file",
        str(header_file),
    ]
    for duplicate in (False, True):
        completed = subprocess.run(  # noqa: S603 -- fixed module, isolated fixture paths
            command, capture_output=True, text=True, timeout=30, check=True
        )
        receipt = HintReceipt.model_validate_json(completed.stdout)
        assert receipt.duplicate is duplicate
        assert receipt.status == "deletion_review_required"
        assert SECRET not in completed.stdout + completed.stderr


def test_h05_hint_never_erases_original_or_advances_checkpoint(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    runner, progress, _ = setup(configured, tmp_path)
    before = runner.poll()
    assert before.accepted == 1
    notifications = service(configured, tmp_path)
    notifications.receive(body("deleted"), headers(body("deleted")))
    assert progress.read(CONFIG) == before
    with pytest.raises(ConnectorError, match="busy"):
        runner.poll()
    audit = configured.runtime.activity(configured.runtime.access("auditor", "work"))
    assert len(audit.page(query()).entries) == 1
    assert notifications.status().deletion_review_required == 1


def test_h06_revoke_during_secret_resolution_prevents_write(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    class RevokingSecrets:
        def get(self, credential_ref: str) -> str:
            assert credential_ref == HOOK.secret_ref
            (configured.directory / "secrets/producer-hash").write_text("0" * 64)
            return SECRET

    notifications = service(configured, tmp_path)
    notifications.secrets = RevokingSecrets()
    with pytest.raises(FaultError):
        notifications.receive(body(), headers(body()))
    ns = configured.config.namespaces["work"]
    inbox = PostgresNotificationInbox(configured.runtime.scoped, ns)
    assert inbox.status(CONFIG, HOOK).delivery_headers == 0


def test_h01_secret_rotation_rejects_old_delivery(
    configured: ActivityCustomer,
    tmp_path: Path,
) -> None:
    notifications = service(configured, tmp_path)
    notifications.receive(body(), headers(body()))
    (configured.directory / "secrets" / HOOK.secret_ref).write_text("new-fixture-" * 4)
    with pytest.raises(ConnectorError, match="denied"):
        notifications.receive(body(), headers(body()))
    assert notifications.status().delivery_headers == 1
