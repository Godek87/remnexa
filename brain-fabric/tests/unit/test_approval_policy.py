"""Границы policy: tenant, версии и отсутствие клиентских overrides."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from brain_fabric.application.approval_policy import (
    ApprovalPolicyProvider,
    ConfiguredApprovalPolicyProvider,
)
from brain_fabric.domain.action import ActionDefinition
from brain_fabric.domain.approval_policy import (
    ApprovalPolicy,
    ApprovalPolicyBinding,
    ApprovalStep,
)
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import FaultError
from brain_fabric.domain.operation_case import CaseDetails, CaseOwner, OperationCase
from brain_fabric.domain.provenance import BrainProvenance


def policy() -> ApprovalPolicy:
    return ApprovalPolicy(
        id="purchase-policy",
        version=1,
        autonomy="APPROVAL",
        steps=(ApprovalStep(principal_id="manager", permission="purchase.approve"),),
        ttl_seconds=60,
    )


def binding() -> ApprovalPolicyBinding:
    return ApprovalPolicyBinding(
        tenant_id="tenant-a", action_id="purchase", action_version=1, policy=policy()
    )


def inputs() -> tuple[BrainContext, ActionDefinition, OperationCase]:
    context = BrainContext(
        tenant_id="tenant-a",
        actor="requester",
        operation_id="op",
        trace_id="a" * 32,
        case_id="case-a",
        permissions=("approval.decide",),
        policy_context={"autonomy": "AUTONOMOUS", "steps": [], "ttl_seconds": 99999},
    )
    action = ActionDefinition(
        id="purchase",
        version=1,
        tenant_id="tenant-a",
        label="Purchase",
        input_schema={"type": "object"},
        required_permission="purchase.request",
        requires_approval=True,
    )
    now = datetime.now(UTC)
    case = OperationCase(
        tenant_id="tenant-a",
        id="case-a",
        version=1,
        details=CaseDetails(
            domain="orders",
            type="purchase",
            domain_state="new",
            owner=CaseOwner(kind="principal", id="requester"),
        ),
        created_at=now,
        updated_at=now,
        context=context,
        provenance=BrainProvenance(source="test", producer="test", created_at=now),
    )
    return context, action, case


def test_configured_policy_ignores_client_overrides_and_pins_version() -> None:
    provider: ApprovalPolicyProvider = ConfiguredApprovalPolicyProvider((binding(),))
    context, action, case = inputs()
    result = provider.evaluate(context, action, case)
    assert result == policy()
    assert result.autonomy == "APPROVAL"
    assert result.steps[0].principal_id == "manager"
    with pytest.raises(FaultError, match=r"approval\.policy_denied"):
        provider.evaluate(context, action.model_copy(update={"version": 2}), case)


@pytest.mark.parametrize("changed", ["context", "action", "case", "case_id"])
def test_policy_binding_cannot_cross_scope(changed: str) -> None:
    provider: ApprovalPolicyProvider = ConfiguredApprovalPolicyProvider((binding(),))
    context, action, case = inputs()
    if changed == "context":
        context = context.model_copy(update={"tenant_id": "tenant-b"})
    elif changed == "action":
        action = action.model_copy(update={"tenant_id": "tenant-b"})
    elif changed == "case":
        case = case.model_copy(update={"tenant_id": "tenant-b"})
    else:
        context = context.model_copy(update={"case_id": "another-case"})
    with pytest.raises(FaultError, match=r"approval\.policy_denied"):
        provider.evaluate(context, action, case)


def test_policy_version_cannot_name_two_configurations_in_one_tenant() -> None:
    original = binding()
    changed = original.model_copy(
        update={
            "action_version": 2,
            "policy": policy().model_copy(update={"ttl_seconds": 120}),
        }
    )
    with pytest.raises(FaultError, match=r"approval\.conflict"):
        ConfiguredApprovalPolicyProvider((original, changed))
    with pytest.raises(FaultError, match=r"approval\.conflict"):
        ConfiguredApprovalPolicyProvider((original, original))
    newer = changed.model_copy(
        update={"policy": changed.policy.model_copy(update={"version": 2})}
    )
    provider: ApprovalPolicyProvider = ConfiguredApprovalPolicyProvider(
        (original, newer)
    )
    context, action, case = inputs()
    assert provider.evaluate(context, action, case).ttl_seconds == 60
    assert (
        provider.evaluate(
            context, action.model_copy(update={"version": 2}), case
        ).ttl_seconds
        == 120
    )


@pytest.mark.parametrize("mutation", ["duplicate", "ttl", "permission", "autonomy"])
def test_bootstrap_revalidates_nested_model_copy_bypass(mutation: str) -> None:
    configured = policy()
    if mutation == "duplicate":
        configured = configured.model_copy(update={"steps": configured.steps * 2})
    elif mutation == "ttl":
        configured = configured.model_copy(update={"ttl_seconds": True})
    elif mutation == "permission":
        bad_step = configured.steps[0].model_copy(update={"permission": "*"})
        configured = configured.model_copy(update={"steps": (bad_step,)})
    else:
        configured = configured.model_copy(update={"autonomy": "OWNER"})
    with pytest.raises(ValidationError):
        ConfiguredApprovalPolicyProvider(
            (binding().model_copy(update={"policy": configured}),)
        )
