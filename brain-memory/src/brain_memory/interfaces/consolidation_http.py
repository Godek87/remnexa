"""Read-only HTTP view of the consolidation decision log (no trigger via API)."""

# ruff: noqa: TC001, TC003 -- FastAPI reads these annotations at runtime.

from collections.abc import Callable
from typing import Annotated

from brain_fabric.domain.fault import raise_fault
from fastapi import Depends, FastAPI, Query

from brain_memory.infrastructure.consolidation_store import (
    LoggedDecision,
    PostgresConsolidationStore,
)
from brain_memory.infrastructure.optional_schema import SchemaUnavailableError
from brain_memory.interfaces.runtime import Access, CustomerRuntime


def register_consolidation(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """GET only: decisions are written by the operator worker, never by HTTP."""

    @app.get("/v1/namespaces/{namespace}/consolidation/decisions")
    def decisions(
        current: Annotated[Access, Depends(access)],
        after: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ) -> tuple[LoggedDecision, ...]:
        """Append-only log page: record, decision, reason, versions, time."""
        current.memory.authorize(current.context, current.namespace, "read")
        try:
            return PostgresConsolidationStore(
                runtime.scoped, current.namespace
            ).decisions(after, limit)
        except SchemaUnavailableError:
            raise_fault("memory.unavailable", "consolidation storage not installed")
