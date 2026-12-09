from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from typing import TYPE_CHECKING

import httpx
import psycopg
import pytest
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError
from psycopg import sql

from brain_memory.application.connector_runner import ConnectorRunner
from brain_memory.domain.activity import ActivityBatch, ActivityBinding, ProducerPolicy
from brain_memory.domain.connectors import ConnectorError
from brain_memory.infrastructure.connector_schema import TABLES, install
from brain_memory.infrastructure.connector_store import PostgresConnectorProgress
from brain_memory.infrastructure.github_source import GitHubIssueSource
from brain_memory.interfaces.config import ServerConfig
from tests.activity_support import ActivityCustomer
from tests.connector_support import CONFIG, payload

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from brain_memory.application.connector_ports import (
        ActivitySource,
        ConnectorProgress,
    )

pytestmark = pytest.mark.integration
NOW = datetime(2026, 10, 23, 12, tzinfo=UTC)


class Clock:
    value: datetime = NOW

    def now(self) -> datetime:
        return self.value


@pytest.fixture
def customer(tmp_path: Path) -> Iterator[ActivityCustomer]:
    c = ActivityCustomer(tmp_path / "connector-customer")
    data = c.config.model_dump()
    policy = ProducerPolicy(
        identifier=CONFIG.identifier,
        origin="backend",
        version=CONFIG.normalization,
        event_types=("business.record_updated",),
        fields=("label", "detail", "field", "after"),
    )
    data["keys"]["producer"]["activity"]["work"] = ActivityBinding(
        producer=policy
    ).model_dump()
    c.config = ServerConfig.model_validate(data)
    (c.directory / "config.json").write_text(c.config.model_dump_json())
    c.runtime = c.restart()
    for ns in c.config.namespaces.values():
        install(c.runtime.scoped, ns)
    yield c
    with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
        for table in TABLES:
            for ns in c.config.namespaces.values():
                admin.execute(
                    sql.SQL(
                        "DELETE FROM {} WHERE tenant_id=%s AND namespace_key=%s"
                    ).format(sql.Identifier(table)),
                    (ns.scope.tenant_id, ns.key),
                )
    c.cleanup()


def setup(
    c: ActivityCustomer, tmp_path: Path, response: httpx.Response | None = None
) -> tuple[ConnectorRunner, PostgresConnectorProgress, Clock]:
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("project"):
            return httpx.Response(200, json={"id": 12})
        return (
            response if response is not None else httpx.Response(200, json=[payload()])
        )

    source: ActivitySource = GitHubIssueSource(
        CONFIG, FileSecretStore(tmp_path), transport=httpx.MockTransport(respond)
    )
    access = c.runtime.access("producer", "work")
    memory = c.runtime.activity(access)
    store = PostgresConnectorProgress(c.runtime.scoped, access.namespace)
    progress: ConnectorProgress = store
    clock = Clock()
    return ConnectorRunner(source, progress, memory, CONFIG, clock), store, clock


def test_s03_commit_before_checkpoint_restart_and_fencing(
    customer: ActivityCustomer, tmp_path: Path
) -> None:
    runner, store, _clock = setup(customer, tmp_path)
    lease = store.claim(CONFIG, NOW)
    runner.source.authenticate()
    page = runner.source.backfill(1)
    receipts = runner.memory.ingest(ActivityBatch(events=page.events))
    assert receipts[0].status == "accepted"
    with pytest.raises(ConnectorError, match="busy"):
        store.claim(CONFIG, NOW)
    # Crash after original commit, before cursor: recreate actual PG-backed runner.
    customer.runtime = customer.restart()
    restarted, resumed_store, resumed_clock = setup(customer, tmp_path)
    resumed_clock.value = NOW + timedelta(seconds=121)
    result = restarted.poll()
    assert result.accepted == 0 and result.duplicates == 1 and result.passes == 1
    with pytest.raises(ConnectorError, match="conflict"):
        store.complete(lease, page, 1, 0, resumed_clock.now())
    assert resumed_store.read(CONFIG) == result
    identifier = receipts[0].identifier
    assert identifier is not None
    original = customer.runtime.activity(
        customer.runtime.access("auditor", "work")
    ).read(identifier)
    assert original is not None and original.person_id is None


def test_s02_checkpoint_namespace_and_tenant_isolation(
    customer: ActivityCustomer, tmp_path: Path
) -> None:
    runner, store, _clock = setup(customer, tmp_path)
    assert runner.poll().accepted == 1
    for alias in ("private", "other"):
        ns = customer.config.namespaces[alias]
        other = PostgresConnectorProgress(customer.runtime.scoped, ns)
        assert other.read(CONFIG).accepted == 0
        other.claim(CONFIG, NOW)
    with customer.runtime.scoped.connection(customer.scope) as conn:
        visible = conn.execute(
            "SELECT DISTINCT tenant_id FROM remnexa_connector_progress_v1"
        ).fetchall()
        assert visible == [(customer.scope.tenant_id,)]
    changed = CONFIG.model_copy(update={"repository_id": 90})
    with pytest.raises(ConnectorError, match="conflict"):
        store.read(changed)


def test_s04_failure_revocation_erasure_and_cursor(
    customer: ActivityCustomer, tmp_path: Path
) -> None:
    runner, store, clock = setup(
        customer, tmp_path, httpx.Response(429, headers={"retry-after": "120"})
    )
    failure = runner.poll()
    assert failure.error == "rate_limited" and failure.page == 1
    assert failure.retry_at == NOW + timedelta(seconds=120)
    with pytest.raises(ConnectorError, match="busy"):
        runner.poll()
    runner, store, clock = setup(customer, tmp_path)
    clock.value = NOW + timedelta(seconds=121)
    assert runner.poll().accepted == 1
    event = runner.source.backfill(1).events[0]
    receipt = runner.memory.ingest(ActivityBatch(events=(event,)))[0]
    operator = customer.runtime.activity(customer.runtime.access("operator", "work"))
    assert receipt.identifier is not None
    assert operator.erase(receipt.identifier)
    clock.value += timedelta(seconds=61)
    blocked = runner.poll()
    assert blocked.error == "conflict" and blocked.page == 1
    assert operator.read(receipt.identifier) is None
    credential = customer.directory / "secrets" / "producer-hash"
    credential.write_text("0" * 64)
    before = store.read(CONFIG)
    with pytest.raises(FaultError):
        runner.poll()
    assert store.read(CONFIG) == before


def test_s03_concurrent_claims_and_s04_revoke_during_provider_read(
    customer: ActivityCustomer,
    tmp_path: Path,
) -> None:
    runner, store, clock = setup(customer, tmp_path)
    barrier = Barrier(2)

    def claim() -> str:
        barrier.wait(timeout=5)
        try:
            store.claim(CONFIG, NOW)
            return "acquired"
        except ConnectorError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda _: claim(), range(2)))
    assert sorted(outcomes) == ["acquired", "busy"]
    clock.value = NOW + timedelta(seconds=121)

    def revoke(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("project"):
            return httpx.Response(200, json={"id": 12})
        (customer.directory / "secrets/producer-hash").write_text("0" * 64)
        return httpx.Response(200, json=[payload()])

    source: ActivitySource = GitHubIssueSource(
        CONFIG,
        FileSecretStore(tmp_path),
        transport=httpx.MockTransport(revoke),
    )
    runner = ConnectorRunner(source, store, runner.memory, CONFIG, clock)
    with pytest.raises(FaultError):
        runner.poll()
    state = store.read(CONFIG)
    assert state.page == 1 and state.accepted == 0 and state.passes == 0
