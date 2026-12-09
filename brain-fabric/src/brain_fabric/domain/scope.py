"""TenantScope — скоуп арендатора (capability tenant-scoping, CH-002).

Скоуп сужается, но не расширяется: у скоупа нет операции расширения, попытка
сменить арендатора или перескоупить заполненное измерение отвергается.
Механизм принуждения хранилища (RLS — design.md CH-002) спрятан за скоуп-слоем.
"""

from typing import TYPE_CHECKING, Self

from pydantic import BaseModel, ConfigDict, Field

from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext


class TenantScope(BaseModel):
    """Иммутабельный скоуп доступа к данным.

    Инварианты:
        * ``tenant_id`` непуст — скоупа «все арендаторы» не существует;
        * производный скоуп получается только сужением (:meth:`narrow`);
        * смена арендатора (:meth:`with_tenant` с другим tenant) отвергается.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str = Field(min_length=1)
    organization_id: str | None = None
    domain_id: str | None = None
    environment_id: str | None = None

    @classmethod
    def for_tenant(cls, tenant_id: str) -> Self:
        """Создаёт скоуп арендатора на границе.

        Raises:
            FaultError: ``scope.missing_tenant`` — пустой ``tenant_id``.
        """
        if not tenant_id:
            raise_fault("scope.missing_tenant", "скоуп без tenant_id невозможен")
        return cls(tenant_id=tenant_id)

    @classmethod
    def from_context(cls, context: BrainContext) -> Self:
        """Выводит скоуп из BrainContext (tenant/org/domain/environment)."""
        return cls(
            tenant_id=context.tenant_id,
            organization_id=context.organization_id,
            domain_id=context.domain_id,
            environment_id=context.environment_id,
        )

    def narrow(
        self,
        *,
        organization_id: str | None = None,
        domain_id: str | None = None,
        environment_id: str | None = None,
    ) -> Self:
        """Сужает скоуп, заполняя пустые измерения.

        Передача значения для уже заполненного измерения с другим значением —
        попытка перескоупиться в сторону, а не сужение.

        Raises:
            FaultError: ``scope.escalation_denied`` — измерение уже заполнено
                другим значением.
        """
        updates: dict[str, str] = {}
        requested = {
            "organization_id": organization_id,
            "domain_id": domain_id,
            "environment_id": environment_id,
        }
        for dimension, value in requested.items():
            if value is None:
                continue
            current: str | None = getattr(self, dimension)
            if current is not None and current != value:
                raise_fault(
                    "scope.escalation_denied",
                    f"скоуп не расширяется: {dimension}={current!r} → {value!r}",
                )
            updates[dimension] = value
        return self.model_copy(update=updates)

    def with_tenant(self, tenant_id: str) -> Self:
        """Существует, чтобы поймать попытку смены арендатора.

        Возвращает self только для того же арендатора; любой другой —
        эскалация.

        Raises:
            FaultError: ``scope.escalation_denied`` — другой ``tenant_id``.
        """
        if tenant_id != self.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"смена арендатора запрещена: {self.tenant_id!r} → {tenant_id!r}",
            )
        return self
