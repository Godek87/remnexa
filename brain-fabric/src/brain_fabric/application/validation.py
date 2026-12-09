"""Валидатор границы: входящие события и команды.

Порядок проверок фиксирован: сначала присутствие арендатора (специфичный
fault), затем структурная валидация envelope, затем известность версии типа.
Отвергнутое событие не достигает ни одного downstream runtime.
"""

from typing import TYPE_CHECKING

from pydantic import ValidationError

from brain_fabric.domain.command import BrainCommand
from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import FaultError, new_fault, raise_fault

if TYPE_CHECKING:
    from collections.abc import Mapping

    from brain_fabric.application.registry import EventTypeRegistry


class BoundaryValidator:
    """Валидатор входящих событий и команд на границе runtime."""

    def __init__(self, registry: EventTypeRegistry) -> None:
        """Принимает реестр типов событий явной зависимостью."""
        self._registry = registry

    def validate_event(self, raw: Mapping[str, object]) -> BrainEvent:
        """Валидирует входящее событие.

        Raises:
            FaultError: ``context.missing_tenant`` — нет арендатора;
                ``event.invalid`` — envelope структурно невалиден;
                ``event.unknown_version`` — версия типа неизвестна реестру.
        """
        _require_tenant(raw)
        try:
            event = BrainEvent.model_validate(raw)
        except ValidationError as exc:
            raise FaultError(
                new_fault("event.invalid", f"невалидный envelope события: {exc}")
            ) from exc
        self._registry.ensure_known(event.type, event.version)
        return event

    def validate_command(self, raw: Mapping[str, object]) -> BrainCommand:
        """Валидирует входящую команду до какого-либо side effect.

        Raises:
            FaultError: ``context.missing_tenant`` — нет арендатора;
                ``command.invalid`` — команда структурно невалидна.
        """
        _require_tenant(raw)
        try:
            return BrainCommand.model_validate(raw)
        except ValidationError as exc:
            raise FaultError(
                new_fault("command.invalid", f"невалидная команда: {exc}")
            ) from exc


def _require_tenant(raw: Mapping[str, object]) -> None:
    """Требует непустой ``context.tenant_id`` во входящем сообщении.

    Raises:
        FaultError: ``context.missing_tenant``.
    """
    context = raw.get("context")
    tenant = context.get("tenant_id") if isinstance(context, dict) else None
    if not isinstance(tenant, str) or not tenant:
        raise_fault("context.missing_tenant", "входящее сообщение без tenant_id")
