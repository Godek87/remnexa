"""Референс append-only хранилища аудита (CH-003, in-memory).

Неизменяемость выражена конструкцией: у хранилища нет мутирующих операций
(UPDATE/DELETE API отсутствуют), а запись — frozen-модель. Эталонное
принуждение на уровне СУБД — ``postgres_audit`` (REVOKE + триггер-страж).
Запись и чтение скоупятся арендатором (CH-002): арендатор записи — из её
``BrainContext``, он обязан совпадать со скоупом.
"""

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from brain_fabric.domain.audit import AuditRecord
    from brain_fabric.domain.scope import TenantScope


class InMemoryAuditStore:
    """In-memory журнал аудита: только append и скоупленное чтение."""

    def __init__(self) -> None:
        """Создаёт пустой журнал."""
        self._records: list[AuditRecord] = []

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Дописывает запись аудита в скоупе её арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор записи не совпадает
                со скоупом.
        """
        checked = require_scope(scope)
        if record.context.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"запись аудита арендатора {record.context.tenant_id!r}"
                f" в скоупе {checked.tenant_id!r}",
            )
        self._records.append(record)
        return record

    def read(self, scope: TenantScope | None) -> list[AuditRecord]:
        """Возвращает записи аудита только своего арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return [
            record
            for record in self._records
            if record.context.tenant_id == checked.tenant_id
        ]
