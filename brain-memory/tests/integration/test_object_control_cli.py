from __future__ import annotations

import json
import subprocess
import sys
from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError

from brain_memory.domain.activity import ActivityBatch, ObjectRef
from brain_memory.domain.object_control import (
    ObjectCommand,
    ObjectReceipt,
    ObjectTarget,
)
from brain_memory.infrastructure.activity_schema import CHECKSUM, install, ready
from brain_memory.infrastructure.object_control_schema import (
    CHECKSUM as CONTROL_CHECKSUM,
)
from tests.activity_support import ActivityCustomer, event

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

pytestmark = pytest.mark.integration


@pytest.fixture
def customer(tmp_path: Path) -> Iterator[ActivityCustomer]:
    c = ActivityCustomer(tmp_path / "object-cli")
    yield c
    c.client.close()
    c.cleanup()


def run_cli(
    c: ActivityCustomer,
    tmp_path: Path,
    command: str,
    payload: ObjectCommand | ObjectTarget | None = None,
    *,
    confirm: bool = False,
    key: str = "operator",
) -> subprocess.CompletedProcess[str]:
    args = [
        sys.executable,
        "-m",
        "brain_memory.interfaces.object_control_cli",
        command,
        "--directory",
        str(c.directory),
        "--key-file",
        str(c.directory / (key + ".token")),
        "--namespace",
        "work",
    ]
    if payload is not None:
        input_file = tmp_path / "object-command.json"
        input_file.write_text(payload.model_dump_json())
        args.extend(("--input-file", str(input_file)))
    if confirm:
        args.append("--confirm-erase")
    return subprocess.run(  # noqa: S603 -- fixed module and private test-owned paths
        args,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_q02_cli_confirmation_purge_restart_and_status(
    customer: ActivityCustomer,
    tmp_path: Path,
) -> None:
    c = customer
    memory = c.runtime.activity(c.runtime.access("producer", "work"))
    payload = event(1)
    producer = memory.binding.producer
    assert producer is not None
    target = ObjectTarget(producer=producer.identifier, object=payload.objects[0])
    accepted = memory.ingest(ActivityBatch(events=(payload,)))[0]
    assert accepted.status == "accepted"
    erase = ObjectCommand(
        target=target, operation_id="cli-erase", expected_version=0, action="erase"
    )
    refused = run_cli(c, tmp_path, "apply", erase)
    assert refused.returncode == 1
    assert run_cli(c, tmp_path, "status", target).stdout.strip() == "null"
    denied = run_cli(c, tmp_path, "apply", erase, confirm=True, key="producer")
    assert denied.returncode == 1
    applied = run_cli(c, tmp_path, "apply", erase, confirm=True)
    assert applied.returncode == 0, applied.stderr
    receipt = ObjectReceipt.model_validate_json(applied.stdout)
    assert receipt.state.state == "erasing" and receipt.removed == 0
    purge = ObjectCommand(
        target=target, operation_id="cli-purge", expected_version=1, action="purge"
    )
    removed = run_cli(c, tmp_path, "apply", purge)
    assert removed.returncode == 0, removed.stderr
    result = ObjectReceipt.model_validate_json(removed.stdout)
    assert result.removed == 1 and result.state.state == "erased"
    assert ObjectReceipt.model_validate_json(
        run_cli(c, tmp_path, "apply", purge).stdout
    ).duplicate
    current = run_cli(c, tmp_path, "status", target)
    assert json.loads(current.stdout)["state"] == "erased"
    assert (
        c.runtime.activity(c.runtime.access("auditor", "work")).read(
            accepted.identifier or "missing"
        )
        is None
    )


def test_q04_explicit_v1_namespace_migration_preserves_originals(
    customer: ActivityCustomer,
    tmp_path: Path,
) -> None:
    c = customer
    ns = c.config.namespaces["work"]
    receipt = c.runtime.activity(c.runtime.access("producer", "work")).ingest(
        ActivityBatch(events=(event(1),))
    )[0]
    # Simulate an installed v1 namespace without touching global tables/other tenants.
    with c.runtime.scoped.connection(ns.scope) as conn:
        conn.execute(
            "DELETE FROM remnexa_activity_migrations_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND version=2",
            (ns.scope.tenant_id, ns.key),
        )
    with pytest.raises(FaultError, match="migration mismatch"):
        ready(c.runtime.scoped, ns)
    denied = run_cli(c, tmp_path, "init", key="producer")
    assert denied.returncode == 1
    migrated = run_cli(c, tmp_path, "init")
    assert migrated.returncode == 0, migrated.stderr
    assert json.loads(migrated.stdout)["activity_schema_version"] == 2
    with c.runtime.scoped.connection(ns.scope) as conn:
        versions = conn.execute(
            "SELECT version,checksum FROM remnexa_activity_migrations_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s ORDER BY version",
            (ns.scope.tenant_id, ns.key),
        ).fetchall()
    assert versions == [(1, CHECKSUM), (2, CONTROL_CHECKSUM)]
    assert versions != [(1, CHECKSUM)]  # Older exact-v1 readiness rejects this.
    c.runtime = c.restart()
    auditor = c.runtime.activity(c.runtime.access("auditor", "work"))
    assert (
        receipt.identifier is not None and auditor.read(receipt.identifier) is not None
    )
    install(c.runtime.scoped, ns)  # explicit repeat migration is idempotent
    assert auditor.read(receipt.identifier) is not None


def test_q04_corrupt_migration_not_silently_upgraded(
    customer: ActivityCustomer,
) -> None:
    c = customer
    ns = c.config.namespaces["work"]
    with c.runtime.scoped.connection(ns.scope) as conn:
        conn.execute(
            "DELETE FROM remnexa_activity_migrations_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND version=2",
            (ns.scope.tenant_id, ns.key),
        )
        conn.execute(
            "UPDATE remnexa_activity_migrations_v1 SET checksum='invalid-fixture' "
            "WHERE tenant_id=%s AND namespace_key=%s",
            (ns.scope.tenant_id, ns.key),
        )
    with pytest.raises(FaultError, match="migration mismatch"):
        install(c.runtime.scoped, ns)
    with c.runtime.scoped.connection(ns.scope) as conn:
        assert conn.execute(
            "SELECT version FROM remnexa_activity_migrations_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s",
            (ns.scope.tenant_id, ns.key),
        ).fetchall() == [(1,)]


def test_q01_no_revision_specific_target() -> None:
    with pytest.raises(ValueError, match="all revisions"):
        ObjectTarget(
            producer="backend",
            object=ObjectRef(kind="issue", identifier="1", revision="2"),
        )
