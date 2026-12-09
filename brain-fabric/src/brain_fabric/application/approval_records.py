"""Построение canonical audit/event write set согласования без драйверов."""

import hashlib
import json
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.application.approval_ports import ApprovalCommit
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.event import BrainEvent, Subject
from brain_fabric.domain.provenance import BrainProvenance

if TYPE_CHECKING:
    from datetime import datetime

    from brain_fabric.domain.approval import ApprovalRequest


def approval_provenance(
    request_id: str, command_id: str, now: datetime
) -> BrainProvenance:
    """Связывает мутацию с request/command и фактическим производителем."""
    return BrainProvenance(
        source=f"approval_request:{request_id}",
        producer="brain_fabric.approval_queue",
        inputs=(request_id, command_id),
        created_at=now,
    )


def approval_commit(
    request: ApprovalRequest,
    before: ApprovalRequest | None,
    *,
    command_id: str,
    fingerprint: str,
    reason: str,
    event_type: str,
) -> ApprovalCommit:
    """Формирует атомарный envelope; тип события проверяет ApprovalCommit."""
    audit = AuditRecord(
        id=f"{request.updated_at.isoformat()}_{uuid4().hex}",
        context=request.context,
        actor=request.context.actor,
        object_type="approval_request",
        object_id=request.id,
        before=before.model_dump(mode="json") if before else None,
        after={
            "request": request.model_dump(mode="json"),
            "reason": reason,
            "provenance": request.provenance.model_dump(mode="json"),
        },
        result="success",
        recorded_at=request.updated_at,
    )
    identity = json.dumps([request.tenant_id, request.id, request.revision])
    event = BrainEvent(
        id="approval_" + hashlib.sha256(identity.encode()).hexdigest(),
        type=event_type,
        version=1,
        context=request.context,
        subject=Subject(type="approval_request", id=request.id),
        occurred_at=request.updated_at,
        observed_at=request.updated_at,
        payload={
            "request_id": request.id,
            "case_id": request.case_id,
            "revision": request.revision,
            "state": request.state,
        },
        provenance=request.provenance,
    )
    return ApprovalCommit(
        command_id=command_id,
        fingerprint=fingerprint,
        expected_revision=before.revision if before else 0,
        request=request,
        before=before,
        audit=audit,
        event=event,
    )
