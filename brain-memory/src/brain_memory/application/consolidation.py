"""Work handler for ``memory.consolidate``: deterministic first, model optional."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from brain_fabric.domain.fault import FaultError

from brain_memory.domain.work import WorkError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from brain_memory.domain.consolidation import (
        Plan,
        Proposal,
        RecordKey,
        ShortTermRecord,
    )
    from brain_memory.domain.learning import ModelUsage
    from brain_memory.domain.work import WorkLease


class StatementProposer(Protocol):
    """Optional model tier; its output is checked by the grounding gate."""

    @property
    def version(self) -> str:
        """Adapter and model identity, written to the decision log."""

    def propose(self, text: str) -> tuple[Proposal, ModelUsage]:
        """One durable statement with exact quotes, or an empty statement."""


class ConsolidationStore(Protocol):
    """Namespace-bound long-term storage and decision log."""

    def pending(self, model_version: str) -> tuple[ShortTermRecord, ...]:
        """Single-source records the model may look at."""

    def consolidate(
        self,
        lease: WorkLease,
        proposals: Mapping[RecordKey, Proposal | None] | None = None,
        model_version: str | None = None,
    ) -> Plan:
        """Plan and apply one pass atomically with the lease completion."""


class ConsolidationWork:
    """Runs one pass; with no proposer, no model is ever called."""

    def __init__(
        self, store: ConsolidationStore, proposer: StatementProposer | None = None
    ) -> None:
        """Bind the store and the optional, default-off model tier."""
        self.store, self.proposer = store, proposer

    def __call__(self, lease: WorkLease) -> None:
        """Ask the model outside the write transaction, then commit once."""
        if self.proposer is None:
            self.store.consolidate(lease)
            return
        version = self.proposer.version
        proposals: dict[RecordKey, Proposal | None] = {}
        for record in self.store.pending(version):
            try:
                proposals[record.key] = self.proposer.propose(record.statement)[0]
            except FaultError as error:
                raise WorkError("model_" + error.fault.type.split(".")[-1]) from error
        self.store.consolidate(lease, proposals, version)
