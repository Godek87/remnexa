from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest

from brain_memory.domain.models import MemoryQuery, MemoryRecord
from brain_memory.domain.source_ledger import SourceEntry, SourceInput
from brain_memory.interfaces.cli import initialize, issue_key
from brain_memory.interfaces.transport import MAX_BODY

if TYPE_CHECKING:
    from pathlib import Path

    from tests.customer_support import Customer

pytestmark = pytest.mark.integration


def test_c01_identity(customer: Customer) -> None:
    c = customer
    schema = c.client.get("/openapi.json").json()
    assert schema["components"]["securitySchemes"]["MemoryAPIKey"]["scheme"] == "bearer"
    assert "security" not in schema["paths"]["/health/live"]["get"]
    for path, methods in schema["paths"].items():
        if path == "/health/live":
            continue
        for operation in methods.values():
            assert operation["security"] == [{"MemoryAPIKey": []}]
    assert c.client.get("/v1/namespaces").status_code == 401
    assert (
        c.client.get(
            "/v1/namespaces", headers={"Authorization": "Basic invalid"}
        ).status_code
        == 401
    )
    assert (
        c.client.get("/v1/namespaces/other/history", headers=c.headers()).status_code
        == 403
    )
    assert c.call("POST", "/records", c.draft(), key="reader").status_code == 403
    spoof = c.draft("spoof")
    spoof["context"] = {"tenant_id": "other"}
    assert c.call("POST", "/records", spoof).status_code == 422
    old = c.headers()
    issue_key(c.directory, "owner", c.directory / "rotated.token", rotate=True)
    assert c.client.get("/v1/namespaces", headers=old).status_code == 401
    fresh = {
        "Authorization": "Bearer " + (c.directory / "rotated.token").read_text().strip()
    }
    assert c.client.get("/v1/namespaces", headers=fresh).status_code == 200
    (c.directory / "secrets/owner-hash").unlink()
    assert c.client.get("/v1/namespaces", headers=fresh).status_code == 401


def test_c02_sources(customer: Customer) -> None:
    c = customer
    draft = c.draft()
    assert c.call("POST", "/records", draft).status_code == 200
    c.source("source-one", "Alice|location|Oslo", revision=2)
    response = c.call("POST", "/recall", c.query())
    assert response.status_code == 200 and response.json()["entries"] == []
    foreign = c.draft("forged", "source-two")
    foreign["sources"] = [
        {
            "source": "remnexa-upload",
            "ref": "source-two",
            "revision": "1",
            "sha256": "f" * 64,
        }
    ]
    assert c.call("POST", "/records", foreign).status_code == 403
    assert (
        c.call("GET", "/sources/source-one?revision=1")
        .json()["payload"]["text"]
        .endswith("Berlin")
    )


def test_c03_restart(customer: Customer) -> None:
    c = customer
    draft = c.draft()
    first = c.call("POST", "/records", draft)
    assert first.status_code == 200
    assert c.call("POST", "/records", draft).json() == first.json()
    correction = c.draft("fact-two")
    correction.update(content="Oslo", supersedes=["fact-one"])
    assert c.call("POST", "/records", correction).status_code == 200
    restarted = c.restart().access("owner", "work")
    result = restarted.memory.recall(
        restarted.context, restarted.namespace, MemoryQuery.model_validate(c.query())
    )
    assert [r.draft.id for r in result.entries] == ["fact-two"]
    assert c.call("POST", "/records/fact-two/forget").status_code == 200
    again = c.restart().access("owner", "work")
    assert not again.memory.recall(
        again.context, again.namespace, MemoryQuery.model_validate(c.query())
    ).entries


def test_c04_limits(customer: Customer) -> None:
    c = customer
    assert (
        c.client.post(
            "/v1/namespaces/work/records",
            content="x" * (MAX_BODY + 1),
            headers=c.headers(),
        ).status_code
        == 413
    )
    assert (
        c.client.post(
            "/v1/namespaces/work/records", content="not-json", headers=c.headers()
        ).status_code
        == 422
    )
    invalid_ref = c.source("invalid-reference").evidence.model_dump()
    invalid_ref["revision"] = "not-a-number"
    assert (
        c.call(
            "POST",
            "/methods",
            {
                "identifier": "invalid-method",
                "source": invalid_ref,
                "task": "Test invalid reference",
                "plan": "Never persist",
                "conditions": ["test"],
            },
        ).status_code
        == 422
    )
    observed = c.draft()
    observed["evidence_kind"] = "observed"
    assert c.call("POST", "/records", observed).status_code == 422
    for _ in range(c.config.requests_per_minute):
        try:
            c.runtime.credentials.consume("reader")
        except Exception as error:
            pytest.fail(str(error))
    assert c.call("GET", "/history", key="reader").status_code == 429


def test_c05_health(customer: Customer, caplog: pytest.LogCaptureFixture) -> None:
    c = customer
    with caplog.at_level("INFO", logger="remnexa.requests"):
        assert c.client.get("/health/ready", headers=c.headers()).status_code == 200
        (c.directory / "secrets/database").write_text(
            "postgresql://brain_app@127.0.0.1:1/unavailable"
        )
        response = c.client.get("/health/ready", headers=c.headers())
        assert response.status_code == 503
    assert "postgresql://" not in response.text
    assert c.headers()["Authorization"] not in caplog.text
    assert "duration_ms" in caplog.text


def test_c06_restore(customer: Customer) -> None:
    c = customer
    c.call("POST", "/records", c.draft())
    before = c.call("GET", "/export").json()
    c.runtime.initialize()
    after = c.call("GET", "/export").json()
    assert before["memory"] == after["memory"] and before["sources"] == after["sources"]
    assert c.call("GET", "/export", key="reader").status_code == 403
    # The full fresh-schema recovery, RLS and no-overwrite check is test_j06_restore.
    assert c.call("GET", "/history", key="other").status_code == 403


def test_c07_cli(tmp_path: Path) -> None:
    dsn = tmp_path / "database"
    dsn.write_text("postgresql://brain_app@localhost:5432/fabric")
    directory = tmp_path / "installation"
    initialize(directory, "customer-one", dsn)
    assert os.stat(directory / "owner.token").st_mode & 0o777 == 0o600
    assert os.stat(directory / "secrets").st_mode & 0o777 == 0o700
    token = (directory / "owner.token").read_text().strip()
    assert token not in (directory / "config.json").read_text()
    assert token not in (directory / "secrets/owner-hash").read_text()
    with pytest.raises(FileExistsError):
        initialize(directory, "customer-one", dsn)
    assert (directory / "owner.token").read_text().strip() == token


def test_c08_concurrency(customer: Customer) -> None:
    c = customer
    payload = SourceInput(
        revision=1, text="same original", event_time=datetime.now(UTC)
    )

    def append(_: int) -> SourceEntry:
        return c.access.ledger.append(c.access.context, "parallel", payload)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(append, range(8)))
    assert all(item == results[0] for item in results)
    draft = c.draft()

    def capture(_: int) -> MemoryRecord:
        from brain_memory.domain.models import MemoryDraft

        return c.access.memory.capture(
            c.access.context, c.access.namespace, MemoryDraft.model_validate(draft)
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        captured = list(pool.map(capture, range(8)))
    assert all(item == captured[0] for item in captured)
    assert len(c.access.ledger.export(c.access.context).memory.receipts) == 1


def test_c09_ledger(customer: Customer) -> None:
    c = customer
    first = c.source("old", "original text")
    second = c.source("old", "corrected text", 2)
    export = c.access.ledger.export(c.access.context)
    assert len(export.sources) == 2
    assert export.sources[0].sha256 != export.sources[1].sha256
    assert export.sources[0].observed_at <= export.sources[1].observed_at
    params = {
        "start": (first.payload.event_time - timedelta(days=1)).isoformat(),
        "end": (first.payload.event_time + timedelta(days=1)).isoformat(),
        "known_at": datetime.now(UTC).isoformat(),
    }
    response = c.client.get(
        "/v1/namespaces/work/timeline", params=params, headers=c.headers()
    )
    assert response.status_code == 200
    assert response.json()["source_versions"] == 2
    assert response.json()["utf8_bytes"] == len(first.payload.text.encode()) + len(
        second.payload.text.encode()
    )
