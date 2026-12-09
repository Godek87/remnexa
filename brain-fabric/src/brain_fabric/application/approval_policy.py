"""Порт approval policy и явная конфигурация доверенного composition root."""

from typing import TYPE_CHECKING, Protocol

from brain_fabric.domain.approval_policy import ApprovalPolicyBinding
from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_fabric.domain.action import ActionDefinition
    from brain_fabric.domain.approval_policy import ApprovalPolicy
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.operation_case import OperationCase


class ApprovalPolicyProvider(Protocol):
    """Текущая backend policy; клиентский policy_context не является authority."""

    def evaluate(
        self, context: BrainContext, action: ActionDefinition, case: OperationCase
    ) -> ApprovalPolicy:
        """Возвращает текущую policy либо отказывает при недоступности."""
        ...


class ConfiguredApprovalPolicyProvider:
    """Точный lookup в неизменяемом снимке конфигурации без latest/fallback.

    Обновление выполняет trusted bootstrap заменой provider. Service отдельно
    сверяет policy с сохранённым запросом, текущие права, lifecycle и время;
    результат evaluate не является разрешением на действие.
    """

    def __init__(self, bindings: tuple[ApprovalPolicyBinding, ...]) -> None:
        """Фиксирует 1..1024 привязки и неизменяемость policy id/version.

        Raises:
            FaultError: approval.invalid для лимита, approval.conflict при
                повторной привязке или разных policy одной версии в tenant.
            ValidationError: невалидная конфигурация, включая model_copy bypass.
        """
        if not 1 <= len(bindings) <= 1024:
            raise_fault("approval.invalid", "ожидаются 1..1024 policy bindings")
        self._bindings: dict[tuple[str, str, int], ApprovalPolicy] = {}
        versions: dict[tuple[str, str, int], ApprovalPolicy] = {}
        for original in bindings:
            binding = ApprovalPolicyBinding.model_validate(original)
            key = (binding.tenant_id, binding.action_id, binding.action_version)
            version = (binding.tenant_id, binding.policy.id, binding.policy.version)
            if key in self._bindings:
                raise_fault("approval.conflict", "повторная привязка policy")
            if version in versions and versions[version] != binding.policy:
                raise_fault("approval.conflict", "содержимое policy версии изменено")
            self._bindings[key] = binding.policy
            versions[version] = binding.policy

    def evaluate(
        self, context: BrainContext, action: ActionDefinition, case: OperationCase
    ) -> ApprovalPolicy:
        """Возвращает точную policy независимо от деклараций клиента.

        Raises:
            FaultError: approval.policy_denied для чужого tenant/case либо
                отсутствующей привязки конкретной версии действия.
        """
        if (
            context.tenant_id != action.tenant_id
            or context.tenant_id != case.tenant_id
            or (context.case_id is not None and context.case_id != case.id)
        ):
            raise_fault("approval.policy_denied", "policy scope не соответствует входу")
        policy = self._bindings.get((context.tenant_id, action.id, action.version))
        if policy is None:
            raise_fault("approval.policy_denied", "policy для версии отсутствует")
        return policy
