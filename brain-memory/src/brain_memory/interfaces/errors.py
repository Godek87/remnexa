"""One error envelope for HTTP, CLI and MCP: what failed, may I retry, what next.

Bodies never carry source text, credentials or stack traces. ``error`` stays
the stable machine code; ``retryable`` and ``agent_action`` tell an agent
whether to retry unchanged, fix the request, or stop and ask a human.
"""

from __future__ import annotations

from typing import Final, Literal, NamedTuple

type AgentAction = Literal[
    "retry_with_backoff",
    "fix_request",
    "reauthenticate",
    "ask_operator",
    "read_and_reconcile",
    "reduce_request",
]


class ErrorKind(NamedTuple):
    """HTTP status plus the agent guidance for one machine code."""

    status: int
    retryable: bool
    agent_action: AgentAction


CATALOGUE: Final[dict[str, ErrorKind]] = {
    "invalid_request": ErrorKind(422, False, "fix_request"),
    "memory.invalid": ErrorKind(422, False, "fix_request"),
    "unauthenticated": ErrorKind(401, False, "reauthenticate"),
    "memory.denied": ErrorKind(403, False, "ask_operator"),
    "not_found": ErrorKind(404, False, "fix_request"),
    "memory.conflict": ErrorKind(409, False, "read_and_reconcile"),
    "body_too_large": ErrorKind(413, False, "reduce_request"),
    "request_timeout": ErrorKind(408, True, "retry_with_backoff"),
    "busy": ErrorKind(503, True, "retry_with_backoff"),
    "memory.limit": ErrorKind(429, True, "retry_with_backoff"),
    "memory.unavailable": ErrorKind(503, True, "retry_with_backoff"),
    "dependency_unavailable": ErrorKind(503, True, "retry_with_backoff"),
}
_BY_STATUS: Final = {
    401: "unauthenticated",
    403: "memory.denied",
    404: "not_found",
    408: "request_timeout",
    409: "memory.conflict",
    413: "body_too_large",
    422: "invalid_request",
    429: "memory.limit",
}


def envelope(code: str, detail: str | None = None) -> tuple[int, dict[str, object]]:
    """Status and body for a known code; unknown codes are a retryable 503."""
    kind = CATALOGUE.get(code)
    if kind is None:
        code, kind = "dependency_unavailable", CATALOGUE["dependency_unavailable"]
    body: dict[str, object] = {
        "error": code,
        "retryable": kind.retryable,
        "agent_action": kind.agent_action,
    }
    if detail:
        body["detail"] = detail
    return kind.status, body


def code_for_status(status: int) -> str:
    """Machine code for a framework-raised HTTP status."""
    fallback = "dependency_unavailable" if status >= 500 else "invalid_request"
    return _BY_STATUS.get(status, fallback)
