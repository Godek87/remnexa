"""Реестр действий и read-only проверки за явными портами CH-028."""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from pydantic import JsonValue, TypeAdapter

from brain_fabric.domain.action import (
    ActionDefinition,
    ActionEligibility,
    ActionReference,
    ValidatedActionInput,
    canonical_json,
    input_digest,
)
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from brain_fabric.application.identity import PermissionChecker
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.identity import PermissionRegistry
    from brain_fabric.domain.policy import EvaluationPoint, PolicyDecision


class ActionStore(Protocol):
    """Append-only хранилище с атомарным аудитом публикации и tenant scope."""

    def publish(
        self, scope: TenantScope, definition: ActionDefinition, audit: AuditRecord
    ) -> ActionDefinition:
        """Сохраняет definition+audit атомарно, одинаковый повтор идемпотентен."""
        ...

    def get(
        self, scope: TenantScope | None, reference: ActionReference
    ) -> ActionDefinition | None:
        """Возвращает точную версию; отсутствующая и чужая дают None."""
        ...

    def list(
        self,
        scope: TenantScope | None,
        *,
        after: ActionReference | None = None,
        limit: int = 100,
    ) -> tuple[ActionDefinition, ...]:
        """Возвращает страницу в порядке id/version, limit от 1 до 100."""
        ...


class ActionSchemaValidator(Protocol):
    """Порт проверки поддерживаемого профиля JSON Schema и input."""

    def check_schema(self, schema: dict[str, JsonValue]) -> None:
        """Проверяет схему до публикации; unsupported keywords — отказ."""
        ...

    def validate(
        self, schema: dict[str, JsonValue], payload: dict[str, JsonValue]
    ) -> None:
        """Проверяет input без coercion, побочных эффектов и сетевых refs."""
        ...


class ActionRegistry(Protocol):
    """Читатель конкретных определений и валидатор input для CH-035."""

    def resolve(
        self, context: BrainContext, reference: ActionReference
    ) -> ActionDefinition:
        """Разрешает точную версию в tenant контекста."""
        ...

    def validate_input(
        self,
        context: BrainContext,
        reference: ActionReference,
        payload: dict[str, JsonValue],
    ) -> ValidatedActionInput:
        """Повторно читает определение и права, возвращает canonical digest."""
        ...


class ActionStateReader(Protocol):
    """Порт доверенного backend: клиент не передаёт готовый снимок state."""

    def read(
        self, context: BrainContext, entity_id: str
    ) -> dict[str, JsonValue] | None:
        """Читает текущую сущность с tenant scope; None означает недоступность."""
        ...


class ActionPolicy(Protocol):
    """Узкий порт существующего PolicyRuntime.evaluate без готовых решений."""

    def evaluate(
        self, point: EvaluationPoint, scope: TenantScope, resource: str
    ) -> PolicyDecision:
        """Выносит свежее решение в точке pre_action."""
        ...


class RegisteredActions:
    """Реестр неизменяемых определений; исполнителя в зависимостях нет."""

    def __init__(
        self,
        store: ActionStore,
        permissions: PermissionRegistry,
        checker: PermissionChecker,
        schemas: ActionSchemaValidator,
    ) -> None:
        """Принимает все зависимости явно, не изменяя CH-021."""
        self._store = store
        self._permissions = permissions
        self._checker = checker
        self._schemas = schemas

    def publish(
        self, context: BrainContext, definition: ActionDefinition
    ) -> ActionDefinition:
        """Публикует новую версию после проверки control-plane полномочия.

        Raises:
            FaultError: action.denied, action.conflict, action.invalid_schema
                либо scope.escalation_denied; неподдержанное право CH-021.
        """
        definition = ActionDefinition.model_validate_json(definition.model_dump_json())
        scope = TenantScope.from_context(context)
        if definition.tenant_id != scope.tenant_id:
            raise_fault("scope.escalation_denied", "tenant определения не совпадает")
        self._require_permission(context, "actions.register")
        self._permissions.require(definition.required_permission)
        self._schemas.check_schema(definition.input_schema)
        if definition.compensation is not None:
            self.resolve(context, definition.compensation)
        audit = AuditRecord(
            id=f"aud_{uuid4().hex}",
            context=context,
            actor=context.actor,
            object_type="action.definition",
            object_id=f"{definition.id}:{definition.version}",
            after=definition.model_dump(mode="json"),
            result="success",
            recorded_at=datetime.now(UTC),
        )
        return self._store.publish(scope, definition, audit)

    def resolve(
        self, context: BrainContext, reference: ActionReference
    ) -> ActionDefinition:
        """Читает точную версию, неизвестная/чужая — action.not_found."""
        definition = self._store.get(TenantScope.from_context(context), reference)
        if definition is None:
            raise_fault("action.not_found", "версия действия отсутствует в скоупе")
        return definition

    def validate_input(
        self,
        context: BrainContext,
        reference: ActionReference,
        payload: dict[str, JsonValue],
    ) -> ValidatedActionInput:
        """Проверяет input и текущие права; не выдаёт разрешение на исполнение."""
        definition = self.resolve(context, reference)
        self._require_permission(context, definition.required_permission)
        encoded = canonical_json(payload)
        snapshot = TypeAdapter(dict[str, JsonValue]).validate_json(encoded)
        self._schemas.validate(definition.input_schema, snapshot)
        return ValidatedActionInput(
            definition=definition,
            canonical_input=encoded,
            input_digest=input_digest(encoded),
        )

    def _require_permission(self, context: BrainContext, permission: str) -> None:
        """Не доверяет context.permissions и не кэширует решения."""
        if self._checker.check(context, permission).kind != "allow":
            raise_fault("action.denied", "действие не разрешено текущими правами")


class ActionAvailability:
    """Проверяет RBAC, policy и backend state перед показом действия."""

    def __init__(
        self,
        registry: ActionRegistry,
        checker: PermissionChecker,
        states: ActionStateReader,
        policy: ActionPolicy,
    ) -> None:
        """Принимает доверенные runtime-зависимости, без клиентского state."""
        self._registry = registry
        self._checker = checker
        self._states = states
        self._policy = policy

    def evaluate(
        self,
        context: BrainContext,
        reference: ActionReference,
        entity_id: str,
    ) -> ActionEligibility:
        """Возвращает доступность и эффективное требование согласования.

        Raises:
            FaultError: action.invalid_state для отсутствующей сущности,
                policy.decision_missing для чужого/не pre_action решения.
        """
        definition = self._registry.resolve(context, reference)
        allowed = self._checker.check(context, definition.required_permission)
        if allowed.kind != "allow":
            return self._result(definition, False, "permission denied")
        scope = TenantScope.from_context(context)
        decision = self._policy.evaluate(
            "pre_action",
            scope,
            f"action:{reference.id}:{reference.version}",
        )
        if decision.scope != scope or decision.evaluation_point != "pre_action":
            raise_fault(
                "policy.decision_missing", "policy decision не привязан к вызову"
            )
        if decision.decision == "deny":
            return self._result(definition, False, "policy denied")
        state = self._states.read(context, entity_id)
        if state is None:
            raise_fault("action.invalid_state", "сущность недоступна в скоупе")
        state_snapshot = TypeAdapter(dict[str, JsonValue]).validate_json(
            canonical_json(state)
        )
        enabled = all(
            check.matches(state_snapshot) for check in definition.preconditions
        )
        return ActionEligibility(
            definition=definition,
            enabled=enabled,
            requires_approval=(
                definition.requires_approval or decision.decision == "require_approval"
            ),
            reason="available" if enabled else "precondition failed",
        )

    @staticmethod
    def _result(
        definition: ActionDefinition,
        enabled: bool,
        reason: str,
    ) -> ActionEligibility:
        """Строит отказ без ослабления декларативного approval-флага."""
        return ActionEligibility(
            definition=definition,
            enabled=enabled,
            requires_approval=definition.requires_approval,
            reason=reason,
        )
