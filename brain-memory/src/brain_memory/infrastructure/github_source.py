"""Fixed-origin GitHub issue-event adapter; secret references stay server-side."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Literal

import httpx
from brain_fabric.domain.fault import FaultError
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter

from brain_memory.domain.activity import ActivityData, ActivityInput, ObjectRef
from brain_memory.domain.connectors import (
    ConnectorError,
    ConnectorPage,
    GitHubSource,
    SourceCapabilities,
)

if TYPE_CHECKING:
    from brain_data.application.secrets import SecretStore


class ProviderObject(BaseModel):
    """External schemas may add fields; only explicit typed fields are retained."""

    model_config = ConfigDict(extra="ignore")
    id: int = Field(ge=1, le=9223372036854775807, strict=True)


class ProviderActor(ProviderObject):
    """An account reference is not an authenticated natural person."""

    type: Literal["User", "Bot", "Organization", "Mannequin"] | None = None


class ProviderIssue(ProviderObject):
    """Body, title, attachments and arbitrary URLs are deliberately not captured."""

    number: int = Field(ge=1, strict=True)
    url: str = Field(max_length=512)


class ProviderEvent(ProviderObject):
    """Immutable event identity, timestamp and allowlisted metadata."""

    created_at: AwareDatetime
    event: str = Field(pattern=r"^[a-z][a-z_]{0,63}$")
    actor: ProviderActor | None = None
    issue: ProviderIssue


class GitHubIssueSource:
    """Retrieve at most 20 events/1 MiB without following provider-supplied URLs."""

    def __init__(
        self,
        config: GitHubSource,
        secrets: SecretStore,
        *,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        """Accept trusted config and secret port; transport is a test/network seam."""
        self.config, self.secrets, self.transport = config, secrets, transport

    def capabilities(self) -> SourceCapabilities:
        """Only polling/reconciliation of issue-event metadata is implemented."""
        return SourceCapabilities(
            provider=self.config.provider,
            normalization=self.config.normalization,
            backfill=True,
            reconciliation=True,
        )

    def authenticate(self) -> None:
        """Check a numeric identity so a renamed/transferred path cannot substitute."""
        try:
            result = ProviderObject.model_validate_json(self._request(""))
        except ValueError:
            raise ConnectorError("invalid_source") from None
        if result.id != self.config.repository_id:
            raise ConnectorError("invalid_source")

    def backfill(self, page: int) -> ConnectorPage:
        """Read one page; a bounded scan limit never becomes a completeness claim."""
        if not 1 <= page <= 1000:
            raise ConnectorError("invalid_source")
        raw = self._request("/issues/events", {"page": page, "per_page": 20})
        try:
            events = TypeAdapter(list[ProviderEvent]).validate_json(raw)
        except ValueError:
            raise ConnectorError("invalid_source") from None
        if len(events) > 20:
            raise ConnectorError("invalid_source")
        return ConnectorPage(
            events=tuple(self.normalize(event) for event in events),
            next_page=page + 1 if len(events) == 20 and page < 1000 else None,
            scan_limited=page == 1000 and len(events) == 20,
        )

    def normalize(self, event: ProviderEvent) -> ActivityInput:
        """Use stable IDs; keep actor unresolved until the operator maps it."""
        expected = (
            f"https://api.github.com/repos/{self.config.repository}"
            f"/issues/{event.issue.number}"
        )
        if event.issue.url.casefold() != expected.casefold():
            raise ConnectorError("invalid_source")
        actor_type = event.actor.type if event.actor else None
        identifier = f"gh:{self.config.repository_id}:{event.id}"
        return ActivityInput(
            event_id=identifier,
            event_type="business.record_updated",
            occurred_at=event.created_at,
            account_id=f"github:{event.actor.id}" if event.actor else None,
            stream_id=identifier,
            sequence=1,
            objects=(
                ObjectRef(
                    kind="github-repository", identifier=str(self.config.repository_id)
                ),
                ObjectRef(kind="github-issue", identifier=str(event.issue.id)),
            ),
            data=ActivityData(
                label="GitHub issue event",
                field="provider_event",
                after=event.event,
                detail=(
                    f"Issue #{event.issue.number}; actor type: "
                    f"{actor_type or 'unknown'}; "
                    "provider report, not proof of human action."
                ),
            ),
        )

    def _request(self, suffix: str, params: dict[str, int] | None = None) -> bytes:
        headers = {
            "Accept": "application/vnd.github+json",
            "Accept-Encoding": "identity",
            "X-GitHub-Api-Version": self.config.api_version,
        }
        url = f"https://api.github.com/repos/{self.config.repository}{suffix}"
        try:
            if self.config.credential_ref:
                headers["Authorization"] = "Bearer " + self.secrets.get(
                    self.config.credential_ref
                )
            deadline = time.monotonic() + 20
            with (
                httpx.Client(
                    timeout=10,
                    follow_redirects=False,
                    trust_env=False,
                    transport=self.transport,
                ) as client,
                client.stream("GET", url, params=params, headers=headers) as response,
            ):
                _check_status(response)
                if response.headers.get("content-encoding", "identity") != "identity":
                    raise ConnectorError("invalid_source")
                data = bytearray()
                for chunk in response.iter_bytes(chunk_size=65536):
                    if time.monotonic() > deadline:
                        raise ConnectorError("unavailable")
                    if len(data) + len(chunk) > 1048576:
                        raise ConnectorError("invalid_source")
                    data.extend(chunk)
                return bytes(data)
        except httpx.HTTPError, OSError, KeyError, FaultError:
            raise ConnectorError("unavailable") from None


def _check_status(response: httpx.Response) -> None:
    """Classify provider failures without logging a potentially sensitive body."""
    if response.status_code == 429 or (
        response.status_code == 403
        and (
            response.headers.get("x-ratelimit-remaining") == "0"
            or "retry-after" in response.headers
        )
    ):
        retry = response.headers.get("retry-after", "60")
        seconds = int(retry) if retry.isdigit() and len(retry) < 7 else 60
        reset = response.headers.get("x-ratelimit-reset", "")
        if reset.isdigit() and len(reset) < 13:
            seconds = max(seconds, int(reset) - int(time.time()))
        raise ConnectorError("rate_limited", seconds)
    if response.status_code in {401, 403, 404}:
        raise ConnectorError("denied")
    if response.status_code != 200:
        raise ConnectorError("unavailable")
