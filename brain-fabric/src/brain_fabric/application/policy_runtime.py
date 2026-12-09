"""PolicyRuntime — точки оценки политики до операции (CH-003, INV-DATA-010).

Оценка происходит в точках ``pre_transform`` / ``pre_action`` / ``pre_read``
— до операции, не после. Трансформация без предъявленного разрешающего
решения не запускается (``policy.decision_missing``); отказ политики
порождает запись аудита и ``BrainEvent`` ``policy.denied`` — тихий пропуск
невозможен. Реальные движки политик (OPA и т.п.) встают за этим контрактом;
здесь — явные правила из конструктора и заглушка PII-классификатора.
"""

import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from pydantic import BaseModel, ConfigDict

from brain_fabric.application.propagation import new_event
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.policy import PolicyDecision
from brain_fabric.domain.provenance import BrainProvenance

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from brain_fabric.domain.audit import AuditResult
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.policy import EvaluationPoint, PolicyDecisionKind
    from brain_fabric.domain.scope import TenantScope


class PiiClassifier(Protocol):
    """Классификатор PII: вызывается до любой семантической трансформации."""

    def is_pii(self, column: str) -> bool:
        """Возвращает True, если колонка классифицирована как PII."""
        ...


class StubPiiClassifier:
    """Заглушка правил PII: имена и regex-паттерны колонок из конструктора.

    Реальный классификатор (ML/правила) — волна 1 (CH-012); контракт тот же.
    """

    def __init__(
        self, *, names: Iterable[str] = (), patterns: Iterable[str] = ()
    ) -> None:
        """Принимает точные имена колонок и regex-паттерны явными правилами."""
        self._names = frozenset(names)
        self._patterns = tuple(re.compile(pattern) for pattern in patterns)

    def is_pii(self, column: str) -> bool:
        """Классифицирует колонку по точному имени или паттерну."""
        return column in self._names or any(
            pattern.search(column) for pattern in self._patterns
        )


class PolicyDenial(BaseModel):
    """Исход отказа политики: запись аудита + событие для публикации.

    Вызывающий обязан дописать запись в аудит и опубликовать событие —
    тихий пропуск отвергнутой операции невозможен.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    audit_record: AuditRecord
    event: BrainEvent


def prepare_transformation(
    decision: PolicyDecision | None, dataset_columns: Sequence[str]
) -> tuple[str, ...]:
    """Готовит вход трансформации по предъявленному решению политики.

    Возвращает колонки датасета без исключённых решением (column-level
    запреты и PII не попадают в трансформацию — в частности, в эмбеддинг).

    Raises:
        FaultError: ``policy.decision_missing`` — решение не предъявлено
            или не является разрешающим.
    """
    if decision is None:
        raise_fault(
            "policy.decision_missing",
            "трансформация без предъявленного решения политики не запускается",
        )
    if decision.decision != "allow":
        raise_fault(
            "policy.decision_missing",
            f"решение {decision.decision!r} не разрешает трансформацию",
        )
    excluded = set(decision.excluded_columns)
    return tuple(column for column in dataset_columns if column not in excluded)


class PolicyRuntime:
    """Оценка политики с явными правилами из конструктора.

    Реализованы tenant- и column-level скоупы (``PolicyScopeKind``);
    row-level и residency — слоты контракта (волны 1 и 5). Исполнители
    получают runtime явной зависимостью и требуют решение до операции.
    """

    def __init__(
        self,
        *,
        policy_id: str,
        forbidden_columns: Iterable[str] = (),
        denied_tenants: Iterable[str] = (),
        pii_classifier: PiiClassifier | None = None,
    ) -> None:
        """Принимает правила явными зависимостями.

        Args:
            policy_id: идентификатор политики, попадает в каждое решение.
            forbidden_columns: column-level запреты — исключаются из операций.
            denied_tenants: tenant-level запреты — операция отвергается.
            pii_classifier: классификатор PII; классифицированные колонки
                исключаются до семантической трансформации.
        """
        self._policy_id = policy_id
        self._forbidden_columns = frozenset(forbidden_columns)
        self._denied_tenants = frozenset(denied_tenants)
        self._pii_classifier = pii_classifier

    def evaluate(
        self,
        point: EvaluationPoint,
        scope: TenantScope,
        resource: str,
        *,
        columns: Sequence[str] = (),
    ) -> PolicyDecision:
        """Выносит решение политики до операции в заданной точке оценки.

        Классификация PII выполняется здесь — до любой семантической
        трансформации; исключённые колонки перечисляются в решении.
        """
        excluded = tuple(column for column in columns if self._is_excluded(column))
        kind: PolicyDecisionKind
        if scope.tenant_id in self._denied_tenants:
            kind = "deny"
            reason = (
                f"арендатор {scope.tenant_id!r} запрещён политикой {self._policy_id!r}"
            )
        else:
            kind = "allow"
            reason = f"ресурс {resource!r} разрешён политикой {self._policy_id!r}"
        now = datetime.now(UTC)
        return PolicyDecision(
            id=f"pd_{uuid4().hex}",
            decision=kind,
            reason=reason,
            policy_id=self._policy_id,
            evaluation_point=point,
            scope=scope,
            excluded_columns=excluded,
            provenance=BrainProvenance(
                source=f"policy:{self._policy_id}",
                producer="brain_fabric.policy_runtime",
                inputs=(resource,),
                created_at=now,
            ),
            decided_at=now,
        )

    def audit_for_decision(
        self,
        decision: PolicyDecision,
        context: BrainContext,
        *,
        object_type: str,
        object_id: str,
    ) -> AuditRecord:
        """Фиксирует решение политики записью аудита.

        Решение, причина и исключённые колонки попадают в ``after`` — факт
        исключения зафиксирован и в решении, и в аудите.
        """
        result: AuditResult = "denied" if decision.decision == "deny" else "success"
        return AuditRecord(
            id=f"aud_{uuid4().hex}",
            context=context,
            actor=context.actor,
            object_type=object_type,
            object_id=object_id,
            before=None,
            after={
                "decision": decision.decision,
                "reason": decision.reason,
                "policy_id": decision.policy_id,
                "excluded_columns": list(decision.excluded_columns),
            },
            result=result,
            recorded_at=datetime.now(UTC),
        )

    def denial_outcome(
        self,
        decision: PolicyDecision,
        context: BrainContext,
        *,
        object_type: str,
        object_id: str,
    ) -> PolicyDenial:
        """Строит исход отказа: запись аудита + событие ``policy.denied`` v1.

        Вызывающий обязан дописать запись и опубликовать событие; сама
        операция не выполняется.

        Raises:
            FaultError: ``policy.decision_missing`` — передано не
                deny-решение.
        """
        if decision.decision != "deny":
            raise_fault(
                "policy.decision_missing",
                f"исход отказа требует deny-решения, получено {decision.decision!r}",
            )
        record = self.audit_for_decision(
            decision, context, object_type=object_type, object_id=object_id
        )
        event = new_event(
            context=context,
            type="policy.denied",
            version=1,
            subject_type=object_type,
            subject_id=object_id,
            payload={
                "decision_id": decision.id,
                "policy_id": decision.policy_id,
                "reason": decision.reason,
                "evaluation_point": decision.evaluation_point,
            },
            provenance=decision.provenance,
            occurred_at=decision.decided_at,
            observed_at=datetime.now(UTC),
        )
        return PolicyDenial(audit_record=record, event=event)

    def _is_excluded(self, column: str) -> bool:
        """Проверяет колонку: column-level запрет или классификация PII."""
        if column in self._forbidden_columns:
            return True
        return self._pii_classifier is not None and self._pii_classifier.is_pii(column)
