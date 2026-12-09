"""Политики и use cases действий за каноническими портами полномочий."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import FaultError, raise_fault
from brain_fabric.domain.scope import TenantScope

from brain_memory.domain.activity import ActivityReceipt

if TYPE_CHECKING:
    from collections.abc import Callable

    from brain_fabric.application.identity import PermissionChecker
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.activity_ports import ActivityLedger
    from brain_memory.domain.activity import (
        ActivityAction,
        ActivityBatch,
        ActivityBinding,
        ActivityCoverage,
        ActivityEntry,
        ActivityInput,
        ActivityPage,
        ActivityQuery,
        IdentityLink,
        ProducerPolicy,
    )
    from brain_memory.domain.models import EvidenceRef, Freshness, MemoryNamespace

_SECRET = re.compile(
    r"(?i)(bearer\s+[a-z0-9._-]{10,}|(?:api[_ -]?key|password|secret|authorization|"
    r"access[_ -]?token|private[_ -]?key)\s*[:=]|sk-[a-z0-9_-]{16,}|"
    r"-----BEGIN .{0,20}PRIVATE KEY|AKIA[A-Z0-9]{16})"
)
_SENSITIVE_FIELD = re.compile(
    r"(?i)(password|secret|token|authorization|cookie|credit.?card|cvv|api[_ -]?key)"
)


def capture_allowed(policy: ProducerPolicy, event: ActivityInput) -> None:
    """Отклоняет запрещённые поля до ledger; текст остаётся только данными."""
    if (
        event.event_type not in policy.event_types
        or event.sequence < policy.first_sequence
    ):
        raise_fault("memory.denied", "capture policy rejected event")
    supplied = event.data.model_dump(exclude_none=True)
    if not supplied.keys() <= set(policy.fields):
        raise_fault("memory.denied", "capture field excluded")
    if _SECRET.search(event.model_dump_json()) or (
        event.data.field is not None and _SENSITIVE_FIELD.search(event.data.field)
    ):
        raise_fault("memory.denied", "secret-like capture rejected")


class ActivityMemory:
    """Не повышает полномочия из event data и не требует модели для истории."""

    def __init__(
        self,
        ledger: ActivityLedger,
        namespace: MemoryNamespace,
        context: BrainContext,
        permissions: PermissionChecker,
        binding: ActivityBinding,
        recheck: Callable[[], None],
    ) -> None:
        """Принимает только server-side producer binding и текущую сессию доступа."""
        self.ledger, self.namespace, self.context = ledger, namespace, context
        self.permissions, self.binding, self.recheck = permissions, binding, recheck

    def authorize(self, action: ActivityAction) -> None:
        """Проверяет текущий digest и канонический RBAC перед каждой операцией."""
        self.recheck()
        name = f"memory.{action}:{self.namespace.key}"
        decision = self.permissions.check(self.context, name)
        if (
            TenantScope.from_context(self.context) != self.namespace.scope
            or decision.kind != "allow"
            or decision.principal_id != self.context.actor
            or decision.permission != name
        ):
            raise_fault("memory.denied", "activity operation denied")

    def ingest(self, batch: ActivityBatch) -> tuple[ActivityReceipt, ...]:
        """Даёт квитанцию по каждому валидному элементу, не теряя успешные commits."""
        self.authorize("activity_ingest")
        policy = self.binding.producer
        if policy is None:
            raise_fault("memory.denied", "producer binding required")
        results: list[ActivityReceipt] = []
        for event in batch.events:
            self.authorize("activity_ingest")
            try:
                capture_allowed(policy, event)
                result = self.ledger.append(self.context, policy, event)
            except FaultError as exc:
                result = ActivityReceipt(
                    event_id=event.event_id,
                    status="retryable"
                    if exc.fault.type == "memory.unavailable"
                    else "rejected",
                    error=exc.fault.type,
                )
            results.append(result)
        return tuple(results)

    def link(self, mapping: IdentityLink) -> IdentityLink:
        """Сохраняет явное соответствие, не меняя прошлую атрибуцию."""
        self.authorize("activity_identity")
        return self.ledger.link(mapping)

    def read(self, identifier: str) -> ActivityEntry | None:
        """Выдаёт оригинал под текущими правами на человека и объекты."""
        self.authorize("activity_read")
        result = self.ledger.read(identifier, self.binding.visibility)
        self.authorize("activity_read")
        return result

    def page(self, query: ActivityQuery) -> ActivityPage:
        """Открывает исторический срез без поиска через LLM."""
        self.authorize("activity_read")
        result = self.ledger.page(self.context.actor, query, self.binding.visibility)
        self.authorize("activity_read")
        return result

    def coverage(self, producer: str, stream: str) -> ActivityCoverage:
        """Audit grant явно шире reader scope; обычный reader не видит агрегаты."""
        self.authorize("activity_audit")
        result = self.ledger.coverage(producer, stream)
        self.authorize("activity_audit")
        return result

    def erase(self, identifier: str) -> bool:
        """Отдельное полномочие удаляет online original и запрещает retry-replay."""
        self.authorize("activity_erase")
        return self.ledger.erase(identifier)

    def verify(self, context: BrainContext, source: EvidenceRef) -> Freshness:
        """Реализует существующий EvidenceVerifier для неизменяемого original."""
        if context != self.context:
            return "denied"
        try:
            self.authorize("activity_read")
            if source.source != "remnexa-activity":
                return "unknown"
            entry = self.read(source.ref)
        except FaultError:
            return "denied"
        if entry is None:
            return "unknown"
        return "current" if entry.evidence == source else "stale"
