"""Backend use cases OperationCase: права, lifecycle, CAS и durable receipt."""

import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.application.operation_case_ports import CaseCommand, CaseCommit
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.event import BrainEvent, Subject
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.operation_case import OperationCase, permits_transition
from brain_fabric.domain.provenance import BrainProvenance, ProvenanceVersions
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from collections.abc import Callable

    from brain_fabric.application.identity import IdentityStore, PermissionChecker
    from brain_fabric.application.operation_case_ports import OperationCaseStore
    from brain_fabric.domain.operation_case import (
        CaseCursor,
        CaseHistoryPage,
        CasePage,
        CaseSection,
    )


def utc_now() -> datetime:
    """Возвращает текущее время UTC для явно внедряемого Clock."""
    return datetime.now(UTC)


class OperationCaseService:
    """Контролируемый backend; context.permissions не является полномочием.

    Внутренний store предоставляет атомарный CAS/state/audit/outbox commit.
    Checker CH-021 проверяет права на момент вызова; порт не сериализует
    транзакцию case с конкурентным revoke роли. Следующая проверка видит
    отзыв. Ни одна операция сервиса не исполняет зарегистрированное действие.
    """

    def __init__(
        self,
        store: OperationCaseStore,
        permissions: PermissionChecker,
        identities: IdentityStore,
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        """Принимает scoped store, существующий RBAC и identity явно."""
        self._store = store
        self._permissions = permissions
        self._identities = identities
        self._clock = clock

    def execute(self, context: BrainContext, command: CaseCommand) -> OperationCase:
        """Применяет одну команду либо возвращает её исторический receipt.

        Raises:
            FaultError: denied, not_found, conflict, invalid или unavailable.
                Идентичный повтор проверяет текущие права, но не меняет revision.
        """
        self._authorize(context, "operation_case.write", command.case_id)
        scope = TenantScope.from_context(context)
        # Ресериализация исключает model_copy/model_construct bypass в nested DTO.
        command = CaseCommand.model_validate_json(command.model_dump_json())
        existing = self._store.receipt(scope, context.actor, command)
        if existing is not None:
            return existing
        previous = self._store.get(scope, command.case_id)
        self._validate_previous(previous, command)
        if command.details is not None:
            self._validate_owner(scope, command)
        case = self._build_case(context, command, previous)
        change = CaseCommit(
            command=command,
            case=case,
            audit=self._audit(case, previous, command),
            event=self._event(case, command),
        )
        return self._store.commit(scope, change)

    def get(self, context: BrainContext, case_id: str) -> OperationCase | None:
        """Возвращает разрешённый кейс, чужой/отсутствующий — None."""
        self._authorize(context, "operation_case.read", case_id)
        return self._store.get(TenantScope.from_context(context), case_id)

    def list_cases(
        self,
        context: BrainContext,
        *,
        cursor: CaseCursor | None = None,
        limit: int = 50,
    ) -> CasePage:
        """Читает ограниченную страницу кейсов только текущего tenant."""
        self._authorize(context, "operation_case.read", "queue")
        self._validate_page(limit)
        return self._store.list_cases(TenantScope.from_context(context), cursor, limit)

    def history(
        self,
        context: BrainContext,
        case_id: str,
        section: CaseSection,
        *,
        after_version: int = 0,
        limit: int = 50,
    ) -> CaseHistoryPage:
        """Читает Documents/Messages/Decisions/Outcome без разыменования ссылок."""
        self._authorize(context, "operation_case.read", case_id)
        self._validate_page(limit)
        if after_version < 0:
            raise_fault("operation_case.invalid", "отрицательный cursor revision")
        return self._store.history(
            TenantScope.from_context(context), case_id, section, after_version, limit
        )

    def audit(
        self,
        context: BrainContext,
        case_id: str,
        *,
        after_id: str = "",
        limit: int = 50,
    ) -> tuple[AuditRecord, ...]:
        """Читает Audit/Workflow по cursor последнего полученного id."""
        self._authorize(context, "operation_case.read", case_id)
        self._validate_page(limit)
        return self._store.audit(
            TenantScope.from_context(context), case_id, after_id, limit
        )

    def _authorize(
        self, context: BrainContext, permission: str, object_id: str
    ) -> None:
        """Проверяет текущий RBAC и атомарно записывает безопасный denied audit."""
        if self._permissions.check(context, permission).kind == "allow":
            return
        now = self._clock()
        self._store.denied(
            TenantScope.from_context(context),
            AuditRecord(
                id=f"{now.isoformat()}_{uuid4().hex}",
                context=context,
                actor=context.actor,
                object_type="operation_case",
                object_id=object_id,
                after={"permission": permission},
                result="denied",
                recorded_at=now,
            ),
        )
        raise_fault("operation_case.denied", "текущее полномочие отсутствует")

    def _validate_owner(self, scope: TenantScope, command: CaseCommand) -> None:
        """Owner должен существовать в scoped identity; grant не подразумевается."""
        details = command.details
        if details is None:
            return
        owner = details.owner
        if owner.kind == "principal":
            found = self._identities.get_principal(scope, owner.id) is not None
        else:
            found = self._identities.get_team(scope, owner.id) is not None
        if not found:
            raise_fault("operation_case.invalid", "owner не существует в tenant")

    @staticmethod
    def _validate_previous(
        previous: OperationCase | None, command: CaseCommand
    ) -> None:
        """Проверяет существование, revision и допустимость общего lifecycle."""
        if previous is None:
            if command.expected_version != 0:
                raise_fault("operation_case.not_found", "кейс не существует")
            return
        if previous.version != command.expected_version:
            raise_fault("operation_case.conflict", "revision изменилась")
        if previous.state in ("COMPLETED", "CANCELLED"):
            raise_fault("operation_case.conflict", "terminal case неизменяем")
        if command.next_state is not None and not permits_transition(
            previous.state, command.next_state
        ):
            raise_fault("operation_case.conflict", "переход lifecycle запрещён")

    def _build_case(
        self,
        context: BrainContext,
        command: CaseCommand,
        previous: OperationCase | None,
    ) -> OperationCase:
        """Строит новую revision с наследованием контекста и provenance."""
        now = self._clock()
        details = (
            command.details
            if command.details
            else (previous.details if previous is not None else None)
        )
        if details is None:
            raise_fault("operation_case.invalid", "создание требует details")
        context = BrainContext.model_validate(
            context.model_dump() | {"case_id": command.case_id}
        )
        provenance = BrainProvenance(
            source=f"operation_case:{context.tenant_id}:{command.case_id}",
            producer="brain_fabric.operation_case",
            inputs=(command.id,),
            created_at=now,
            versions=ProvenanceVersions(
                architecture_version=context.architecture_version,
                data_version=context.data_version,
                storage_version=context.storage_version,
            ),
        )
        return OperationCase(
            tenant_id=context.tenant_id,
            id=command.case_id,
            version=command.expected_version + 1,
            state=command.next_state or (previous.state if previous else "OPEN"),
            details=details,
            created_at=previous.created_at if previous else now,
            updated_at=now,
            context=context,
            provenance=provenance,
        )

    @staticmethod
    def _audit(
        case: OperationCase, previous: OperationCase | None, command: CaseCommand
    ) -> AuditRecord:
        """Записывает снимки состояния и provenance; entry — ограниченная ссылка."""
        after: dict[str, object] = {
            "case": case.model_dump(mode="json"),
            "provenance": case.provenance.model_dump(mode="json"),
        }
        if command.entry is not None:
            after["entry"] = command.entry.model_dump(mode="json")
        return AuditRecord(
            id=f"{case.updated_at.isoformat()}_{uuid4().hex}",
            context=case.context,
            actor=case.context.actor,
            object_type="operation_case",
            object_id=case.id,
            before=previous.model_dump(mode="json") if previous else None,
            after=after,
            result="success",
            recorded_at=case.updated_at,
        )

    @staticmethod
    def _event(case: OperationCase, command: CaseCommand) -> BrainEvent:
        """Создаёт versioned событие без полного чувствительного содержимого."""
        event_key = f"{case.tenant_id}\x00{case.id}\x00{case.version}"
        return BrainEvent(
            id="case_" + hashlib.sha256(event_key.encode()).hexdigest(),
            type="operation_case.changed",
            version=1,
            context=case.context,
            subject=Subject(type="operation_case", id=case.id),
            occurred_at=case.updated_at,
            observed_at=case.updated_at,
            payload={
                "case_id": case.id,
                "revision": case.version,
                "state": case.state,
                "command_id": command.id,
            },
            provenance=case.provenance,
        )

    @staticmethod
    def _validate_page(limit: int) -> None:
        """Запрещает неограниченные либо пустые страницы."""
        if not 1 <= limit <= 100:
            raise_fault("operation_case.invalid", "размер страницы вне 1..100")
