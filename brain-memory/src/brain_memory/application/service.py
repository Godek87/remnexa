"""Brain Memory: scoped capture, temporal recall и forget за Fabric ports."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

from brain_fabric.domain.fault import FaultError, raise_fault
from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.domain.scope import TenantScope

from brain_memory.application.visibility import Visibility
from brain_memory.domain.models import (
    MemoryContext,
    MemoryQuery,
    MemoryReceipt,
    MemoryRecord,
    MemoryState,
)
from brain_memory.domain.selection import (
    expand_candidate_ids,
    temporal_candidates,
    validate_append,
)

if TYPE_CHECKING:
    from brain_fabric.application.identity import PermissionChecker
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.ports import Clock, EvidenceVerifier, MemoryStore
    from brain_memory.domain.models import MemoryDraft, MemoryNamespace


class MemoryService:
    """Использует явные зависимости; не создаёт права и не вызывает LLM."""

    def __init__(
        self,
        store: MemoryStore,
        permissions: PermissionChecker,
        evidence: EvidenceVerifier,
        clock: Clock,
    ) -> None:
        """Связывает storage, канонический RBAC, source owner и часы."""
        self._store = store
        self._permissions = permissions
        self._evidence = evidence
        self._clock = clock

    def authorize(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        action: Literal["read", "write", "forget"],
    ) -> None:
        """Повторно проверяет точный scope и актуальное namespace-полномочие."""
        if TenantScope.from_context(context) != namespace.scope:
            raise_fault("memory.denied", "контекст не совпадает с областью памяти")
        permission = namespace.permission(action)
        decision = self._permissions.check(context, permission)
        if (
            decision.kind != "allow"
            or decision.principal_id != context.actor
            or decision.permission != permission
        ):
            raise_fault("memory.denied", "доступ к памяти запрещён")

    def capture(
        self, context: BrainContext, namespace: MemoryNamespace, draft: MemoryDraft
    ) -> MemoryRecord:
        """Атомарно добавляет запись; три CAS-попытки, повтор входа идемпотентен."""
        self.authorize(context, namespace, "write")
        for _ in range(3):
            state = self._store.load(namespace)
            existing = next((r for r in state.records if r.draft.id == draft.id), None)
            if existing is not None:
                if (
                    existing.draft.fingerprint != draft.fingerprint
                    or draft.id in state.forgotten
                ):
                    raise_fault("memory.conflict", "ID уже использован другим входом")
                self.authorize(context, namespace, "read")
                self._check_evidence(context, state, existing)
                return existing
            validate_append(state, draft)
            now = self._clock.now()
            record = MemoryRecord(
                draft=draft,
                context=context,
                recorded_at=now,
                provenance=BrainProvenance(
                    source="brain-memory",
                    producer="brain-memory-v1",
                    inputs=tuple(s.ref for s in draft.sources) + draft.supporting_ids,
                    created_at=now,
                ),
            )
            self._check_evidence(context, state, record)
            updated = MemoryState(
                namespace=namespace,
                generation=state.generation + 1,
                records=(*state.records, record),
                forgotten=state.forgotten,
                receipts=(
                    *state.receipts,
                    MemoryReceipt(
                        action="append", record_id=draft.id, context=context, at=now
                    ),
                ),
            )
            self.authorize(context, namespace, "write")
            if self._commit(updated, state.generation):
                return record
        raise_fault("memory.conflict", "конкурирующие записи; повторите запрос")

    def _check_evidence(
        self, context: BrainContext, state: MemoryState, record: MemoryRecord
    ) -> None:
        now = self._clock.now()
        query = MemoryQuery(valid_at=now, known_at=now)
        if Visibility(state, query, context, self._evidence).check(record) != "current":
            raise_fault("memory.denied", "источники или основания не проверены")

    def _commit(self, state: MemoryState, generation: int) -> bool:
        try:
            self._store.commit(state, generation)
        except FaultError as exc:
            if exc.fault.type != "memory.conflict":
                raise
            return False
        return True

    def forget(
        self, context: BrainContext, namespace: MemoryNamespace, identifier: str
    ) -> None:
        """Ставит recall-tombstone; не заявляет очистку backups/весов модели."""
        for _ in range(3):
            self.authorize(context, namespace, "forget")
            state = self._store.load(namespace)
            if identifier in state.forgotten:
                return
            if identifier not in {r.draft.id for r in state.records}:
                raise_fault("memory.invalid", "запись недоступна")
            updated = MemoryState(
                namespace=namespace,
                generation=state.generation + 1,
                records=state.records,
                forgotten=(*state.forgotten, identifier),
                receipts=(
                    *state.receipts,
                    MemoryReceipt(
                        action="forget",
                        record_id=identifier,
                        context=context,
                        at=self._clock.now(),
                    ),
                ),
            )
            self.authorize(context, namespace, "forget")
            if self._commit(updated, state.generation):
                return
        raise_fault("memory.conflict", "конкурирующее изменение памяти")

    def recall(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        query: MemoryQuery,
        *,
        candidate_ids: frozenset[str] | None = None,
    ) -> MemoryContext:
        """Компилирует проверенный контекст; structured recall не является LLM."""
        self.authorize(context, namespace, "read")
        if query.known_at > self._clock.now():
            raise_fault("memory.invalid", "время знания ещё не наступило")
        state = self._store.load(namespace)
        if candidate_ids is not None:
            candidate_ids = expand_candidate_ids(state, candidate_ids, query)
        result = self._compile(context, state, query, candidate_ids)
        self.authorize(context, namespace, "read")
        return result

    def _compile(
        self,
        context: BrainContext,
        state: MemoryState,
        query: MemoryQuery,
        candidate_ids: frozenset[str] | None,
    ) -> MemoryContext:
        visibility = Visibility(state, query, context, self._evidence)
        current: list[MemoryRecord] = []
        withheld = unverified = 0
        candidates = sorted(
            temporal_candidates(state, query),
            key=lambda record: (record.recorded_at, record.draft.id),
            reverse=True,
        )
        for record in candidates:
            if candidate_ids is not None and record.draft.id not in candidate_ids:
                continue
            status = visibility.check(record)
            if status == "current":
                current.append(record)
            else:
                withheld += 1
                unverified += int(status == "unknown")
        return _pack(current, state, query, withheld, unverified)


def _pack(
    current: list[MemoryRecord],
    state: MemoryState,
    query: MemoryQuery,
    withheld: int,
    unverified: int,
) -> MemoryContext:
    """Считает конфликты ДО усечения; весь вывод ограничен точным char budget."""
    grouped: dict[tuple[str, str], int] = {}
    for record in current:
        key = (record.draft.kind, record.draft.topic)
        grouped[key] = grouped.get(key, 0) + 1
    conflicts = tuple(
        sorted(
            {
                topic
                for (kind, topic), count in grouped.items()
                if count > 1 and kind in {"fact", "profile"}
            }
        )
    )
    selected: list[MemoryRecord] = []
    used = 0
    for record in sorted(
        current, key=lambda r: (r.recorded_at, r.draft.id), reverse=True
    ):
        size = len(record.model_dump_json())
        if used + size <= query.max_chars and len(selected) < query.max_items:
            selected.append(record)
            used += size
    expired = sum(
        1
        for r in state.records
        if r.draft.valid_until is not None
        and r.draft.valid_until <= query.valid_at
        and r.recorded_at <= query.known_at
        and r.draft.id not in state.forgotten
        and r.draft.kind in query.kinds
        and (query.topic is None or r.draft.topic == query.topic)
    )
    return MemoryContext(
        entries=tuple(selected),
        conflict_topics=conflicts,
        withheld=withheld,
        unverified=unverified,
        expired=expired,
        truncated=len(selected) != len(current),
        generation=state.generation,
    )
