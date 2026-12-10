"""Typed errors mapped from Remnexa HTTP statuses (see https://remnexa-site.davletvm.workers.dev/developers#reference)."""

from __future__ import annotations

from typing import Any, Optional


class RemnexaError(Exception):
    """Base class for every SDK error."""


class APIConnectionError(RemnexaError):
    """The request never produced an HTTP response (DNS, TLS, timeout, reset)."""


class APIStatusError(RemnexaError):
    """The server answered with a non-2xx status."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int,
        body: Any = None,
        request_id: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.body = body
        self.request_id = request_id
        envelope = body if isinstance(body, dict) else {}
        retryable = envelope.get("retryable")
        self.retryable: Optional[bool] = retryable if isinstance(retryable, bool) else None
        action = envelope.get("agent_action")
        self.agent_action: Optional[str] = action if isinstance(action, str) else None

    def __str__(self) -> str:
        rid = f" (request_id={self.request_id})" if self.request_id else ""
        return f"{self.status_code}: {self.message}{rid}"


class AuthenticationError(APIStatusError):
    """401 - missing, malformed, unknown, rotated or revoked key."""


class PermissionDeniedError(APIStatusError):
    """403 - namespace, action, source or export not granted to this key."""


class NotFoundError(APIStatusError):
    """404 - source unavailable; check ID, revision and namespace."""


class RequestTimeoutError(APIStatusError):
    """408 - request body deadline exceeded."""


class ConflictError(APIStatusError):
    """409 - conflicting revision/ID or concurrent change; read and reconcile."""


class PayloadTooLargeError(APIStatusError):
    """413 - HTTP body too large (128 KiB limit)."""


class UnprocessableEntityError(APIStatusError):
    """422 - schema or domain input invalid; do not retry unchanged."""


class RateLimitError(APIStatusError):
    """429 - rate or memory capacity bound."""


class ServiceUnavailableError(APIStatusError):
    """503 - dependency unavailable or concurrency exhausted."""


class InternalServerError(APIStatusError):
    """Other 5xx responses."""


_BY_STATUS = {
    401: AuthenticationError,
    403: PermissionDeniedError,
    404: NotFoundError,
    408: RequestTimeoutError,
    409: ConflictError,
    413: PayloadTooLargeError,
    422: UnprocessableEntityError,
    429: RateLimitError,
    503: ServiceUnavailableError,
}


def error_for(status: int, body: Any, request_id: Optional[str]) -> APIStatusError:
    """Build the most specific error; bodies use either `error` or `detail`."""
    message: Any = None
    if isinstance(body, dict):
        message = body.get("error") or body.get("detail")
    if message is None:
        message = body if isinstance(body, str) and body else f"HTTP {status}"
    if not isinstance(message, str):
        message = str(message)
    cls = _BY_STATUS.get(status)
    if cls is None:
        cls = InternalServerError if status >= 500 else APIStatusError
    return cls(message, status_code=status, body=body, request_id=request_id)
