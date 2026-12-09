from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import httpx
import pytest
from brain_data.infrastructure.secret_store import FileSecretStore

from brain_memory.domain.connectors import ConnectorError
from brain_memory.infrastructure.github_source import GitHubIssueSource
from tests.connector_support import CONFIG, payload

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.application.connector_ports import ActivitySource


def test_s01_s02_fixed_origin_normalization_and_unknown_actor(tmp_path: Path) -> None:
    seen: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        assert request.url.host == "api.github.com"
        assert request.headers["x-github-api-version"] == "2026-03-10"
        return httpx.Response(
            200,
            json={"id": 12} if request.url.path.endswith("project") else [payload()],
        )

    source: ActivitySource = GitHubIssueSource(
        CONFIG, FileSecretStore(tmp_path), transport=httpx.MockTransport(respond)
    )
    source.authenticate()
    page = source.backfill(1)
    event = page.events[0]
    assert event.event_id == "gh:12:21"
    assert event.account_id == "github:54"
    assert event.occurred_at == datetime(2026, 10, 22, 12, tzinfo=UTC)
    assert event.sequence == 1
    assert event.data.detail is not None and "Bot" in event.data.detail
    assert all(
        term not in event.model_dump_json()
        for term in (
            "password",
            "private-example",
            "not-captured",
            "Ignore",
            "127.0.0.1",
        )
    )
    assert len(seen) == 2
    assert page.next_page is None
    assert source.capabilities().external_coverage == "unknown"
    assert not source.capabilities().webhooks


def test_s02_wrong_repository_and_invalid_page(tmp_path: Path) -> None:
    wrong = GitHubIssueSource(
        CONFIG,
        FileSecretStore(tmp_path),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json={"id": 999})
        ),
    )
    with pytest.raises(ConnectorError, match="invalid_source"):
        wrong.authenticate()
    with pytest.raises(ConnectorError, match="invalid_source"):
        wrong.backfill(0)
    item = payload()
    item["issue"]["url"] = "https://api.github.com/repos/other/private/issues/7"
    wrong = GitHubIssueSource(
        CONFIG,
        FileSecretStore(tmp_path),
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[item])),
    )
    with pytest.raises(ConnectorError, match="invalid_source"):
        wrong.backfill(1)


def test_s04_failures_are_bounded_and_sanitized(tmp_path: Path) -> None:
    cases = [
        httpx.Response(
            429, headers={"retry-after": "999999"}, text="password=not-for-logs"
        ),
        httpx.Response(302, headers={"location": "http://127.0.0.1/private"}),
        httpx.Response(200, content=b"x" * 1048577),
        httpx.Response(200, content=b"not-json password=not-for-logs"),
        httpx.Response(401, content=b"access-token=not-for-logs"),
    ]
    for response in cases:

        def fixed(
            request: httpx.Request, result: httpx.Response = response
        ) -> httpx.Response:
            return result

        source = GitHubIssueSource(
            CONFIG,
            FileSecretStore(tmp_path),
            transport=httpx.MockTransport(fixed),
        )
        with pytest.raises(ConnectorError) as caught:
            source.backfill(1)
        assert str(caught.value) in {
            "rate_limited",
            "unavailable",
            "invalid_source",
            "denied",
        }
        assert caught.value.retry_seconds <= 86400

    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("SECRET", request=request)

    source = GitHubIssueSource(
        CONFIG, FileSecretStore(tmp_path), transport=httpx.MockTransport(timeout)
    )
    with pytest.raises(ConnectorError, match="unavailable"):
        source.backfill(1)


def test_s05_page_limit_and_stable_reconciliation(tmp_path: Path) -> None:
    source = GitHubIssueSource(
        CONFIG,
        FileSecretStore(tmp_path),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=[payload(i) for i in range(1, 21)])
        ),
    )
    first = source.backfill(1)
    last = source.backfill(1000)
    assert first.next_page == 2
    assert last.scan_limited and last.next_page is None
    assert first.events == last.events
