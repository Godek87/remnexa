"""Authenticated, signed hints feed an inbox without mutating business memory."""

from __future__ import annotations

import hashlib
import hmac
from typing import TYPE_CHECKING, Protocol

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from brain_memory.domain.connectors import ConnectorError
from brain_memory.domain.notifications import IssueAction, ReconciliationHint

if TYPE_CHECKING:
    from brain_data.application.secrets import SecretStore

    from brain_memory.application.connector_runner import ConnectorRunner
    from brain_memory.domain.connectors import GitHubSource
    from brain_memory.domain.notifications import (
        DeliveryHeaders,
        HintReceipt,
        InboxStatus,
        WebhookConfig,
    )

MAX_BODY = 1024 * 1024


class NotificationInbox(Protocol):
    """Scoped persistence; no preexisting connector or Fabric port changes."""

    def append(
        self,
        source: GitHubSource,
        config: WebhookConfig,
        delivery: str,
        hint: ReconciliationHint,
    ) -> HintReceipt:
        """Atomically deduplicate a minimal hint and unsigned delivery ID."""
        ...

    def status(self, source: GitHubSource, config: WebhookConfig) -> InboxStatus:
        """Return current scoped counts after a configuration identity check."""
        ...


class ProviderId(BaseModel):
    """Ignore unneeded provider content; numeric identities remain strict."""

    model_config = ConfigDict(extra="ignore", strict=True)
    id: int = Field(ge=1, le=9223372036854775807)


class ProviderIssue(ProviderId):
    """Issue number is only a lookup hint, never an arbitrary URL."""

    number: int = Field(ge=1, le=2147483647)


class ProviderDelivery(BaseModel):
    """Only supported issues actions can enter this connector's inbox."""

    model_config = ConfigDict(extra="ignore", strict=True)
    action: IssueAction
    repository: ProviderId
    issue: ProviderIssue


def verify_signature(raw: bytes, signature: str, secret: str) -> None:
    """Verify exact bytes before parsing; signature does not establish freshness."""
    if len(raw) > MAX_BODY or not raw:
        raise ConnectorError("invalid_source")
    expected = "sha256=" + hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    if not signature.isascii() or not hmac.compare_digest(expected, signature):
        raise ConnectorError("denied")


class ConnectorNotifications:
    """Reuse current producer authorization and SecretStore; hints have no effects."""

    def __init__(
        self,
        runner: ConnectorRunner,
        inbox: NotificationInbox,
        config: WebhookConfig,
        secrets: SecretStore,
    ) -> None:
        """Inject existing authority, source identity, clock and private secrets."""
        self.runner, self.inbox = runner, inbox
        self.config, self.secrets = config, secrets

    def receive(self, raw: bytes, headers: DeliveryHeaders) -> HintReceipt:
        """Validate and save a minimal signed claim, with current access checks."""
        self.runner.authorize()
        try:
            secret = self.secrets.get(self.config.secret_ref)
        except KeyError:
            raise ConnectorError("unavailable") from None
        if not 32 <= len(secret.encode()) <= 4096:
            raise ConnectorError("invalid_source")
        verify_signature(raw, headers.signature, secret)
        try:
            payload = ProviderDelivery.model_validate_json(raw)
        except ValidationError:
            raise ConnectorError("invalid_source") from None
        if payload.repository.id != self.runner.config.repository_id:
            raise ConnectorError("denied")
        hint = ReconciliationHint(
            body_hash=hashlib.sha256(raw).hexdigest(),
            repository_id=payload.repository.id,
            issue_id=payload.issue.id,
            issue_number=payload.issue.number,
            action=payload.action,
            received_at=self.runner.clock.now(),
        )
        self.runner.authorize()
        result = self.inbox.append(
            self.runner.config,
            self.config,
            headers.delivery.lower(),
            hint,
        )
        self.runner.authorize()
        return result

    def status(self) -> InboxStatus:
        """Current authorization also protects metadata and review counts."""
        self.runner.authorize()
        result = self.inbox.status(self.runner.config, self.config)
        self.runner.authorize()
        return result
