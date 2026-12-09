from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from brain_fabric.application.identity import Decision, PermissionChecker
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

from brain_memory.application.service import MemoryService
from brain_memory.domain.models import (
    EvidenceRef,
    MemoryDraft,
    MemoryNamespace,
    MemoryQuery,
    MemoryState,
)
from brain_memory.infrastructure.file_evidence import EvidenceFile, FileEvidenceVerifier

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.application.ports import MemoryStore

NOW = datetime(2026, 10, 16, 12, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.at = NOW

    def now(self) -> datetime:
        return self.at

    def tick(self, days: int = 1) -> None:
        self.at += timedelta(days=days)


class Permissions:
    def __init__(self) -> None:
        self.allowed: set[str] = set()

    def check(self, context: BrainContext, permission: str) -> Decision:
        return Decision(
            kind="allow" if permission in self.allowed else "deny",
            principal_id=context.actor,
            permission=permission,
            reason="test grant",
            decided_at=NOW,
        )


class Store:
    def __init__(self) -> None:
        self.states: dict[str, MemoryState] = {}

    def load(self, namespace: MemoryNamespace) -> MemoryState:
        return self.states.get(namespace.key, MemoryState(namespace=namespace))

    def commit(self, state: MemoryState, expected_generation: int) -> None:
        if self.load(state.namespace).generation != expected_generation:
            raise_fault("memory.conflict", "CAS")
        self.states[state.namespace.key] = state


class Harness:
    def __init__(
        self,
        root: Path,
        store: MemoryStore | None = None,
        *,
        tenant: str = "tenant-one",
    ) -> None:
        self.clock = Clock()
        self.context = BrainContext(
            tenant_id=tenant,
            domain_id="clinic",
            actor="alice",
            operation_id="op-memory",
            trace_id="a" * 32,
            causation_id="episode-source",
            enterprise_epoch="epoch-42",
        )
        self.namespace = MemoryNamespace(
            scope=TenantScope.from_context(self.context),
            owner="alice",
            workspace="work",
        )
        self.permissions = Permissions()
        self.permissions.allowed.update(
            self.namespace.permission(a) for a in ("read", "write", "forget")
        )
        self.permissions.allowed.add("source.read")
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / "evidence.txt"
        self.path.write_text(
            "Synthetic source: location A, then B. Episode and outcome."
        )
        self.source = EvidenceRef(
            source="business",
            ref="source-1",
            revision="1",
            sha256=hashlib.sha256(self.path.read_bytes()).hexdigest(),
        )
        self.verifier = FileEvidenceVerifier(
            root,
            {
                ("business", "source-1"): EvidenceFile(
                    "evidence.txt", "1", "source.read"
                )
            },
            self.permissions,
            scope=self.namespace.scope,
        )
        self.store: MemoryStore = store or Store()
        checker: PermissionChecker = self.permissions
        self.service = MemoryService(self.store, checker, self.verifier, self.clock)

    def draft(self, identifier: str = "a", **changes: object) -> MemoryDraft:
        data: dict[str, object] = {
            "id": identifier,
            "topic": "patient-location",
            "content": "Location A",
            "sources": (self.source,),
            "valid_from": NOW,
        }
        data.update(changes)
        return MemoryDraft.model_validate(data)

    def query(self, **changes: object) -> MemoryQuery:
        data: dict[str, object] = {
            "valid_at": self.clock.now(),
            "known_at": self.clock.now(),
            "max_chars": 100000,
        }
        data.update(changes)
        return MemoryQuery.model_validate(data)

    def capture(self, draft: MemoryDraft) -> None:
        self.service.capture(self.context, self.namespace, draft)

    def recall(self, **changes: object) -> tuple[str, ...]:
        result = self.service.recall(
            self.context, self.namespace, self.query(**changes)
        )
        return tuple(r.draft.id for r in result.entries)
