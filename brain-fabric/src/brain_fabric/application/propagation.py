"""Распространение контекста: создание на границе, наследование, causation.

Единственная точка рождения ``BrainContext`` — входная граница системы
(:func:`create_root_context`); внутри системы контексты только наследуются
(:func:`derive_context`).
"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.domain.command import BrainCommand
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.event import BrainEvent, Subject
from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_fabric.domain.provenance import BrainProvenance


def create_root_context(
    *,
    tenant_id: str,
    actor: str,
    organization_id: str | None = None,
    domain_id: str | None = None,
    environment_id: str | None = None,
    correlation_id: str | None = None,
) -> BrainContext:
    """Создаёт корневой контекст на входной границе системы.

    Порождает новые ``trace_id`` (32 hex, совместим с W3C traceparent) и
    ``operation_id``; ``causation_id`` пуст — это корень причинной цепочки.

    Raises:
        FaultError: ``context.missing_tenant`` — если ``tenant_id`` пуст.
    """
    if not tenant_id:
        raise_fault("context.missing_tenant", "корневой контекст без tenant_id")
    return BrainContext(
        tenant_id=tenant_id,
        organization_id=organization_id,
        domain_id=domain_id,
        environment_id=environment_id,
        operation_id=f"op_{uuid4().hex}",
        trace_id=uuid4().hex,
        correlation_id=correlation_id,
        actor=actor,
        event_time=datetime.now(UTC),
    )


def derive_context(parent: BrainContext, *, causation_id: str) -> BrainContext:
    """Наследует контекст: сохраняет trace/tenant/operation, ставит causation.

    Возвращает новый иммутабельный контекст; родитель не изменяется.
    """
    return parent.model_copy(update={"causation_id": causation_id})


def new_event(
    *,
    context: BrainContext,
    type: str,
    version: int,
    subject_type: str,
    subject_id: str,
    payload: dict[str, object],
    provenance: BrainProvenance,
    occurred_at: datetime,
    observed_at: datetime,
    confidence: float = 1.0,
) -> BrainEvent:
    """Конструирует событие с новым идентификатором в заданном контексте."""
    return BrainEvent(
        id=f"evt_{uuid4().hex}",
        type=type,
        version=version,
        context=context,
        subject=Subject(type=subject_type, id=subject_id),
        occurred_at=occurred_at,
        observed_at=observed_at,
        payload=payload,
        provenance=provenance,
        confidence=confidence,
    )


def new_command(
    *,
    context: BrainContext,
    type: str,
    version: int,
    subject_type: str,
    subject_id: str,
    payload: dict[str, object],
    idempotency_key: str,
    issued_at: datetime,
) -> BrainCommand:
    """Конструирует команду с новым идентификатором в заданном контексте."""
    return BrainCommand(
        id=f"cmd_{uuid4().hex}",
        type=type,
        version=version,
        context=context,
        subject=Subject(type=subject_type, id=subject_id),
        payload=payload,
        issued_at=issued_at,
        idempotency_key=idempotency_key,
    )


def event_from_command(
    command: BrainCommand,
    *,
    type: str,
    version: int,
    payload: dict[str, object],
    provenance: BrainProvenance,
    occurred_at: datetime,
    observed_at: datetime,
    confidence: float = 1.0,
) -> BrainEvent:
    """Публикует исход команды: событие с ``causation_id`` на команду.

    Успех и отказ оба публикуются этим способом — «тихого» исхода не существует.
    """
    return new_event(
        context=derive_context(command.context, causation_id=command.id),
        type=type,
        version=version,
        subject_type=command.subject.type,
        subject_id=command.subject.id,
        payload=payload,
        provenance=provenance,
        occurred_at=occurred_at,
        observed_at=observed_at,
        confidence=confidence,
    )
