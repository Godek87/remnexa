"""Consolidation: decide, per short-term record, what reaches long-term memory.

Pure planning over immutable inputs. Every decision and reason comes from a
closed list; no free text is produced. The optional model tier only proposes:
a proposal becomes long-term memory only after ``ground_claim`` proves its
quotes against the short-term record's own text.
"""

from __future__ import annotations

import hashlib
import json
from typing import TYPE_CHECKING, Final, Literal

from pydantic import AwareDatetime, Field

from brain_memory.domain.grounding import GroundedClaim, ground_claim
from brain_memory.domain.learning import normalized
from brain_memory.domain.models import EvidenceKind, EvidenceRef, MemoryModel

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from datetime import datetime

    from brain_memory.domain.models import MemoryRecord

RULES_VERSION: Final = "bm-consolidate-1:exact-repeat-expiry-topic-conflict"
SHORT_TERM_KINDS: Final = frozenset({"raw", "episode", "intention"})
PROMOTABLE_KINDS: Final = frozenset({"raw", "episode"})
TERMINAL: Final = frozenset({"promote", "merge", "expire", "conflict"})

type Decision = Literal["promote", "merge", "keep", "expire", "conflict"]
type Reason = Literal[
    "repeated_across_sources",
    "model_grounded",
    "same_statement",
    "exact_duplicate",
    "single_source",
    "ungrounded_quote",
    "evidence_kind_differs",
    "not_promotable_kind",
    "valid_until_passed",
    "contradicts_active_fact",
]
type LongTermKind = Literal["fact", "experience"]
type RecordKey = tuple[str, str]  # (record id, revision)


def statement_key(topic: str, statement: str) -> str:
    """Identity of a statement: normalized topic and text, nothing else."""
    return hashlib.sha256(
        (normalized(topic) + "\n" + normalized(statement)).encode()
    ).hexdigest()


class ShortTermRecord(MemoryModel):
    """A curated record seen by consolidation; never modified by it."""

    id: str
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")
    kind: str
    topic: str
    statement: str
    evidence_kind: EvidenceKind
    sources: tuple[EvidenceRef, ...]
    valid_from: AwareDatetime
    valid_until: AwareDatetime | None = None
    recorded_at: AwareDatetime

    @classmethod
    def of(cls, record: MemoryRecord) -> ShortTermRecord:
        """Project a curated record; its fingerprint is the revision."""
        draft = record.draft
        return cls(
            id=draft.id,
            revision=draft.fingerprint,
            kind=draft.kind,
            topic=draft.topic,
            statement=draft.content,
            evidence_kind=draft.evidence_kind,
            sources=draft.sources,
            valid_from=draft.valid_from,
            valid_until=draft.valid_until,
            recorded_at=record.recorded_at,
        )

    @property
    def key(self) -> RecordKey:
        """Record identity at this exact revision."""
        return self.id, self.revision

    @property
    def source_refs(self) -> frozenset[str]:
        """Distinct originals behind the record."""
        return frozenset(f"{s.source}:{s.ref}:{s.revision}" for s in self.sources)


class EvidenceLink(MemoryModel):
    """One short-term record (at one revision) supporting a long-term record."""

    record_id: str
    revision: str
    source_refs: tuple[str, ...]
    known_from: AwareDatetime | None = None


class LongTermRecord(MemoryModel):
    """Durable memory; trust is inherited, never raised by promotion."""

    id: str
    kind: LongTermKind
    evidence_kind: EvidenceKind
    topic: str
    statement: str
    statement_key: str
    valid_from: AwareDatetime
    valid_until: AwareDatetime | None = None
    known_from: AwareDatetime | None = None
    evidence: tuple[EvidenceLink, ...] = ()

    @property
    def source_refs(self) -> frozenset[str]:
        """Every original already counted as evidence."""
        return frozenset(ref for link in self.evidence for ref in link.source_refs)


class Proposal(MemoryModel):
    """Model suggestion for one record; untrusted until grounded."""

    kind: LongTermKind = "fact"
    statement: str = Field(default="", max_length=2000)
    quotes: tuple[str, ...] = Field(default=(), max_length=4)


class DecisionEntry(MemoryModel):
    """One append-only log line; content-free apart from identifiers."""

    record_id: str
    revision: str
    decision: Decision
    reason: Reason
    target: str | None = None
    rules_version: str = RULES_VERSION
    model_version: str | None = None
    decided_at: AwareDatetime | None = None

    @property
    def input_hash(self) -> str:
        """Idempotency key: the same input and outcome is logged once."""
        return hashlib.sha256(
            json.dumps(
                [
                    self.rules_version,
                    self.model_version,
                    self.record_id,
                    self.revision,
                    self.decision,
                    self.reason,
                    self.target,
                ]
            ).encode()
        ).hexdigest()


class Plan(MemoryModel):
    """Effects of one pass; applied atomically or not at all."""

    decisions: tuple[DecisionEntry, ...] = ()
    records: tuple[LongTermRecord, ...] = ()
    evidence: tuple[tuple[str, EvidenceLink], ...] = ()


def longterm_id(key: str, first: ShortTermRecord) -> str:
    """Stable identity: statement plus the record that founded it."""
    seed = f"{key}:{first.id}:{first.revision}".encode()
    return "lt-" + hashlib.sha256(seed).hexdigest()[:32]


def _link(record: ShortTermRecord) -> EvidenceLink:
    return EvidenceLink(
        record_id=record.id,
        revision=record.revision,
        source_refs=tuple(sorted(record.source_refs)),
    )


def plan(
    records: Iterable[ShortTermRecord],
    existing: Sequence[LongTermRecord],
    *,
    decided: frozenset[RecordKey],
    now: datetime,
    proposals: Mapping[RecordKey, Proposal | None] | None = None,
    rejected: frozenset[RecordKey] = frozenset(),
    model_version: str | None = None,
) -> Plan:
    """Decide every undecided record exactly once, in (recorded_at, id) order."""
    pending = sorted(
        (r for r in records if r.key not in decided and r.kind in SHORT_TERM_KINDS),
        key=lambda r: (r.recorded_at, r.id),
    )
    planner = _Planner(existing, pending, now)
    for record in pending:
        if not planner.deterministic(record):
            planner.model_tier(
                record,
                (proposals or {}).get(record.key),
                rejected=record.key in rejected,
                model_version=model_version,
            )
    return Plan(
        decisions=tuple(planner.decisions),
        records=tuple(planner.created.values()),
        evidence=tuple(planner.evidence),
    )


class _Planner:
    """Mutable working state of one pass; never escapes ``plan``."""

    def __init__(
        self,
        existing: Sequence[LongTermRecord],
        pending: Sequence[ShortTermRecord],
        now: datetime,
    ) -> None:
        self.now = now
        self.by_key = {held.statement_key: held for held in existing}
        self.facts: dict[str, list[LongTermRecord]] = {}
        for held in existing:
            if held.kind == "fact":
                self.facts.setdefault(normalized(held.topic), []).append(held)
        self.repeats: dict[str, set[frozenset[str]]] = {}
        for record in pending:
            if record.kind in PROMOTABLE_KINDS and not _expired(record, now):
                key = statement_key(record.topic, record.statement)
                self.repeats.setdefault(key, set()).add(record.source_refs)
        self.decisions: list[DecisionEntry] = []
        self.created: dict[str, LongTermRecord] = {}
        self.evidence: list[tuple[str, EvidenceLink]] = []

    def decide(
        self,
        record: ShortTermRecord,
        decision: Decision,
        reason: Reason,
        target: str | None = None,
        model: str | None = None,
    ) -> None:
        self.decisions.append(
            DecisionEntry(
                record_id=record.id,
                revision=record.revision,
                decision=decision,
                reason=reason,
                target=target,
                model_version=model,
            )
        )

    def attach(self, record: ShortTermRecord, target: LongTermRecord) -> None:
        link = _link(record)
        self.evidence.append((target.id, link))
        updated = target.model_copy(update={"evidence": (*target.evidence, link)})
        self.by_key[target.statement_key] = updated
        if target.id in self.created:
            self.created[target.id] = updated

    def create(
        self, record: ShortTermRecord, kind: LongTermKind, statement: str
    ) -> LongTermRecord:
        key = statement_key(record.topic, statement)
        target = LongTermRecord(
            id=longterm_id(key, record),
            kind=kind,
            evidence_kind=record.evidence_kind,
            topic=record.topic,
            statement=statement,
            statement_key=key,
            valid_from=record.valid_from,
            valid_until=record.valid_until,
        )
        self.created[target.id] = target
        self.by_key[key] = target
        if kind == "fact":
            self.facts.setdefault(normalized(record.topic), []).append(target)
        self.attach(record, target)
        return self.created[target.id]

    def join(
        self, record: ShortTermRecord, known: LongTermRecord, model: str | None = None
    ) -> None:
        """Add evidence to an existing statement, unless it adds nothing."""
        if known.evidence_kind != record.evidence_kind:
            self.decide(record, "keep", "evidence_kind_differs", known.id)
        elif record.source_refs <= known.source_refs:
            self.decide(record, "keep", "exact_duplicate", known.id)
        else:
            self.attach(record, known)
            self.decide(record, "merge", "same_statement", known.id, model)

    def deterministic(self, record: ShortTermRecord) -> bool:
        """Rules without a model; False leaves the record to the model tier."""
        if _expired(record, self.now):
            self.decide(record, "expire", "valid_until_passed")
            return True
        if record.kind not in PROMOTABLE_KINDS:
            self.decide(record, "keep", "not_promotable_kind")
            return True
        key = statement_key(record.topic, record.statement)
        known = self.by_key.get(key)
        if known is not None:
            self.join(record, known)
            return True
        rival = next(iter(self.facts.get(normalized(record.topic), ())), None)
        if rival is not None:
            self.decide(record, "conflict", "contradicts_active_fact", rival.id)
            return True
        if len(self.repeats.get(key, ())) > 1:
            target = self.create(record, "fact", record.statement)
            self.decide(record, "promote", "repeated_across_sources", target.id)
            return True
        return False

    def model_tier(
        self,
        record: ShortTermRecord,
        proposal: Proposal | None,
        *,
        rejected: bool,
        model_version: str | None,
    ) -> None:
        """A proposal counts only after the grounding gate accepts its quotes."""
        if rejected:  # this model already failed grounding on this revision
            self.decide(record, "keep", "ungrounded_quote", model=model_version)
            return
        if proposal is None or not proposal.statement:
            self.decide(record, "keep", "single_source")
            return
        grounded = ground_claim(
            claim=proposal.statement,
            quotes=proposal.quotes,
            target=record.statement,
            target_offset=0,
        )
        if not isinstance(grounded, GroundedClaim):
            self.decide(record, "keep", "ungrounded_quote", model=model_version)
            return
        known = self.by_key.get(statement_key(record.topic, grounded.text))
        if known is not None:
            self.join(record, known, model_version)
            return
        target = self.create(record, proposal.kind, grounded.text)
        self.decide(record, "promote", "model_grounded", target.id, model_version)


def _expired(record: ShortTermRecord, now: datetime) -> bool:
    return record.valid_until is not None and record.valid_until <= now
