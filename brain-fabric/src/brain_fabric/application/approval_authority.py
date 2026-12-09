"""Текущие authority проверки согласований поверх CH-021/028/034."""

import json
from typing import TYPE_CHECKING

from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from pydantic import JsonValue

    from brain_fabric.application.action_registry import ActionRegistry
    from brain_fabric.application.approval_policy import ApprovalPolicyProvider
    from brain_fabric.application.identity import IdentityStore, PermissionChecker
    from brain_fabric.application.operation_case_ports import OperationCaseStore
    from brain_fabric.domain.action import ActionReference, ValidatedActionInput
    from brain_fabric.domain.approval import ApprovalRequest
    from brain_fabric.domain.approval_policy import ApprovalPolicy
    from brain_fabric.domain.operation_case import OperationCase


class ApprovalAuthority:
    """Доверенные dependencies; клиент не передаёт готовое разрешение/policy."""

    def __init__(
        self,
        actions: ActionRegistry,
        cases: OperationCaseStore,
        identities: IdentityStore,
        permissions: PermissionChecker,
        policies: ApprovalPolicyProvider,
    ) -> None:
        """Сохраняет неизменные порты существующих компонентов явно."""
        self._actions = actions
        self._cases = cases
        self._identities = identities
        self._permissions = permissions
        self._policies = policies

    def permission(self, context: BrainContext, permission: str) -> None:
        """Проверяет существование principal и текущее право без context.permissions."""
        self._principal(context, context.actor)
        if self._permissions.check(context, permission).kind != "allow":
            raise_fault("approval.denied", "текущее полномочие отсутствует")

    def prepare(
        self,
        context: BrainContext,
        case_id: str,
        reference: ActionReference,
        payload: dict[str, JsonValue],
    ) -> tuple[ValidatedActionInput, ApprovalPolicy]:
        """Проверяет живые case/action/input/policy и не исполняет действие."""
        self.permission(context, "approval.request")
        case = self._case(context, case_id)
        validated = self._actions.validate_input(context, reference, payload)
        policy = self._policies.evaluate(context, validated.definition, case)
        self._autonomy(policy)
        if not (validated.definition.requires_approval or policy.force_approval):
            raise_fault("approval.not_required", "действие не требует approval")
        for step in policy.steps:
            if step.principal_id == context.actor:
                raise_fault("approval.denied", "self approval запрещён")
            self._principal(context, step.principal_id)
            # Валидируем существование permission в CH-021, разрешение потребуется
            # непосредственно в момент шага; будущий approver может получить роль позже.
            self._permissions.check(
                self.as_actor(context, step.principal_id, case_id), step.permission
            )
        return validated, policy

    def current(self, context: BrainContext, request: ApprovalRequest) -> None:
        """Повторно проверяет requester, policy, case и всех прежних approvers."""
        requester = self.as_actor(context, request.requester, request.case_id)
        self.permission(requester, "approval.request")
        self.permission(requester, request.definition.required_permission)
        case = self._case(requester, request.case_id)
        definition = self._actions.resolve(requester, request.definition.reference)
        if json.dumps(definition.model_dump(mode="json"), sort_keys=True) != json.dumps(
            request.definition.model_dump(mode="json"), sort_keys=True
        ):
            raise_fault("approval.policy_denied", "закреплённое определение изменилось")
        policy = self._policies.evaluate(requester, definition, case)
        self._autonomy(policy)
        if policy != request.policy:
            raise_fault(
                "approval.policy_denied", "текущая policy требует нового запроса"
            )
        for decision in request.decisions:
            actor = self.as_actor(context, decision.actor, request.case_id)
            self.permission(actor, "approval.decide")
            self.permission(actor, request.policy.steps[decision.step].permission)

    def approver(self, context: BrainContext, request: ApprovalRequest) -> None:
        """Проверяет роль actor шага, но допускает receipt предыдущего шага.

        Проверку текущего индекса выполняет service после поиска исторического
        receipt, иначе повтор успешно завершённого шага становился бы невозможен.
        """
        self.permission(context, "approval.decide")
        step = next(
            (
                item
                for item in request.policy.steps
                if item.principal_id == context.actor
            ),
            None,
        )
        if step is None:
            raise_fault("approval.denied", "actor не входит в цепочку")
        self.permission(context, step.permission)

    def _case(self, context: BrainContext, case_id: str) -> OperationCase:
        """Читает только scoped case; terminal кейс не поддерживает approval."""
        self.permission(context, "operation_case.read")
        case = self._cases.get(TenantScope.from_context(context), case_id)
        if case is None:
            raise_fault("approval.not_found", "case не существует в tenant")
        if case.state not in ("OPEN", "ACTIVE"):
            raise_fault("approval.policy_denied", "case уже закрыт")
        return case

    def _principal(self, context: BrainContext, principal_id: str) -> None:
        """Отсутствующий principal не получает полномочие через осиротевшую роль."""
        if (
            self._identities.get_principal(
                TenantScope.from_context(context), principal_id
            )
            is None
        ):
            raise_fault("approval.denied", "principal не существует в tenant")

    @staticmethod
    def _autonomy(policy: ApprovalPolicy) -> None:
        """Не допускает READ_ONLY/RECOMMEND и не ослабляет requires_approval."""
        if policy.autonomy in ("READ_ONLY", "RECOMMEND"):
            raise_fault(
                "approval.policy_denied", "autonomy не допускает согласование действия"
            )

    @staticmethod
    def as_actor(context: BrainContext, actor: str, case_id: str) -> BrainContext:
        """Создаёт внутренний check-контекст только из сохранённого principal id."""
        return BrainContext.model_validate(
            context.model_dump() | {"actor": actor, "case_id": case_id}
        )
