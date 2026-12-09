"""Write-set согласования не принимает аудит, описывающий другую мутацию."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from brain_fabric.application.approval_ports import ApprovalCommit
from brain_fabric.application.approval_records import approval_commit
from brain_fabric.domain.action import ActionDefinition, input_digest
from brain_fabric.domain.approval import ApprovalRequest
from brain_fabric.domain.approval_policy import ApprovalPolicy, ApprovalStep
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.provenance import BrainProvenance


def commit() -> ApprovalCommit:
    now = datetime.now(UTC)
    context = BrainContext(
        tenant_id="tenant-a",
        actor="requester",
        operation_id="op",
        trace_id="a" * 32,
        case_id="case-a",
    )
    request = ApprovalRequest(
        id="approval-a",
        tenant_id=context.tenant_id,
        case_id="case-a",
        requester=context.actor,
        definition=ActionDefinition(
            id="purchase",
            version=1,
            tenant_id=context.tenant_id,
            label="Purchase",
            input_schema={"type": "object"},
            required_permission="purchase.request",
            requires_approval=True,
        ),
        canonical_input="{}",
        input_digest=input_digest("{}"),
        policy=ApprovalPolicy(
            id="policy",
            version=1,
            autonomy="APPROVAL",
            steps=(
                ApprovalStep(principal_id="manager", permission="purchase.approve"),
            ),
            ttl_seconds=60,
        ),
        revision=1,
        created_at=now,
        updated_at=now,
        expires_at=now + timedelta(seconds=60),
        context=context,
        provenance=BrainProvenance(source="test", producer="test", created_at=now),
    )
    return approval_commit(
        request,
        None,
        command_id="submit",
        fingerprint="a" * 64,
        reason="Запрос согласования",
        event_type="approval.requested",
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "before",
        "provenance",
        "missing_reason",
        "empty_reason",
        "long_reason",
        "bool_revision",
    ],
)
def test_approval_audit_cannot_describe_another_mutation(mutation: str) -> None:
    original = commit()
    payload = original.model_dump(mode="json")
    audit = payload["audit"]
    if mutation == "before":
        audit["before"] = {"state": "APPROVED"}
    elif mutation == "provenance":
        audit["after"]["provenance"]["producer"] = "another-producer"
    elif mutation == "missing_reason":
        del audit["after"]["reason"]
    elif mutation == "empty_reason":
        audit["after"]["reason"] = ""
    elif mutation == "bool_revision":
        audit["after"]["request"]["revision"] = True
    else:
        audit["after"]["reason"] = "x" * 2001
    with pytest.raises(ValidationError):
        ApprovalCommit.model_validate_json(json.dumps(payload))
