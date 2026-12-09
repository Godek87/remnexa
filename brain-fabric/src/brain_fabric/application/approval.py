"""ApprovalQueue: durable человеческие решения без action executor."""

from contextlib import contextmanager
from datetime import timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.application.approval_ports import ApprovalCommand, ApprovalSubmission
from brain_fabric.application.approval_records import (
    approval_commit,
    approval_provenance,
)
from brain_fabric.application.operation_case import utc_now
from brain_fabric.domain.approval import (
    ApprovalBinding,
    ApprovalDecision,
    ApprovalRequest,
    ApprovalValidity,
)
from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import FaultError, raise_fault
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from datetime import datetime

    from brain_fabric.application.approval_authority import ApprovalAuthority
    from brain_fabric.application.approval_ports import ApprovalStore
    from brain_fabric.domain.approval import (
        ApprovalCursor,
        ApprovalPage,
        ApprovalState,
    )
    from brain_fabric.domain.context import BrainContext


class ApprovalQueue:
    """Backend очередь: immutable binding, текущая authority и отдельная validity."""

    def __init__(
        self,
        store: ApprovalStore,
        authority: ApprovalAuthority,
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        """Принимает scoped store, доверенные проверки и Clock явно."""
        self._store = store
        self._authority = authority
        self._clock = clock

    def submit(
        self, context: BrainContext, submission: ApprovalSubmission
    ) -> ApprovalRequest:
        """Создаёт только PENDING запрос по trusted backend policy.

        Идентичный повтор возвращает историческое состояние после текущих
        прав requester. Этот receipt не является проверкой действительности.
        """
        with self._denials(context, submission.request_id):
            self._authority.permission(context, "approval.request")
            submission = ApprovalSubmission.model_validate(submission)
            scope = TenantScope.from_context(context)
            fingerprint = submission.fingerprint()
            receipt = self._store.receipt(
                scope, context.actor, submission.id, fingerprint
            )
            if receipt is not None:
                self._authority.permission(
                    context, receipt.definition.required_permission
                )
                return receipt
            validated, policy = self._authority.prepare(
                context, submission.case_id, submission.action, submission.input
            )
            now = self._clock()
            context = self._authority.as_actor(
                context, context.actor, submission.case_id
            )
            request = ApprovalRequest(
                id=submission.request_id,
                tenant_id=context.tenant_id,
                case_id=submission.case_id,
                requester=context.actor,
                definition=validated.definition,
                canonical_input=validated.canonical_input,
                input_digest=validated.input_digest,
                policy=policy,
                revision=1,
                created_at=now,
                updated_at=now,
                expires_at=now + timedelta(seconds=policy.ttl_seconds),
                context=context,
                provenance=approval_provenance(
                    submission.request_id, submission.id, now
                ),
            )
            return self._store.commit(
                scope,
                approval_commit(
                    request,
                    None,
                    command_id=submission.id,
                    fingerprint=fingerprint,
                    reason="Запрос согласования",
                    event_type="approval.requested",
                ),
            )

    def execute(
        self, context: BrainContext, command: ApprovalCommand
    ) -> ApprovalRequest:
        """Принимает одно решение/отзыв/истечение; не выполняет бизнес-действие.

        Raises:
            FaultError: denied/policy_denied/not_found/conflict/expired либо
                unavailable. Historical receipt возвращается до current-step
                проверки, после проверки текущих полномочий actor этого шага.
        """
        with self._denials(context, command.request_id):
            command = ApprovalCommand.model_validate(command)
            request = self._required(context, command.request_id)
            if command.operation in ("APPROVE", "REJECT"):
                self._authority.approver(context, request)
            else:
                self._authority.permission(context, "approval.revoke")
            scope = TenantScope.from_context(context)
            receipt = self._store.receipt(
                scope, context.actor, command.id, command.fingerprint()
            )
            if receipt is not None:
                return receipt
            self._check_revision(request, command)
            now = self._clock()
            changed, event_type = self._change(context, request, command, now)
            return self._store.commit(
                scope,
                approval_commit(
                    changed,
                    request,
                    command_id=command.id,
                    fingerprint=command.fingerprint(),
                    reason=command.reason,
                    event_type=event_type,
                ),
            )

    def get(self, context: BrainContext, request_id: str) -> ApprovalRequest | None:
        """Читает сохранённый факт; expiry/authority проверяет отдельный validity."""
        with self._denials(context, request_id):
            self._authority.permission(context, "approval.read")
            return self._store.get(TenantScope.from_context(context), request_id)

    def list_requests(
        self,
        context: BrainContext,
        *,
        cursor: ApprovalCursor | None = None,
        limit: int = 50,
    ) -> ApprovalPage:
        """Читает bounded страницу tenant очереди, без выдачи execution permit."""
        with self._denials(context, "queue"):
            self._authority.permission(context, "approval.read")
            return self._store.list_requests(
                TenantScope.from_context(context), cursor, limit
            )

    def audit(
        self,
        context: BrainContext,
        request_id: str,
        *,
        after_id: str = "",
        limit: int = 50,
    ) -> tuple[AuditRecord, ...]:
        """Возвращает bounded append-only историю решений с tenant scope."""
        with self._denials(context, request_id):
            self._authority.permission(context, "approval.read")
            return self._store.audit(
                TenantScope.from_context(context), request_id, after_id, limit
            )

    def validity(
        self, context: BrainContext, request_id: str, binding: ApprovalBinding
    ) -> ApprovalValidity:
        """Проверяет точный предполагаемый эффект на checked_at, без его исполнения.

        CH-043P обязан повторить проверку непосредственно перед эффектом.
        Сбой зависимости даёт FaultError, а не кешированное разрешение.
        """
        with self._denials(context, request_id):
            self._authority.permission(context, "approval.read")
            binding = ApprovalBinding.model_validate(binding)
            request = self._required(context, request_id)
            now = self._clock()
            reason = self._binding_reason(request, binding, now)
            if reason == "valid":
                try:
                    self._authority.current(context, request)
                    now = self._clock()
                    reason = self._binding_reason(request, binding, now)
                except FaultError as exc:
                    if exc.fault.type not in (
                        "approval.denied",
                        "approval.policy_denied",
                    ):
                        raise
                    now = self._clock()
                    reason = exc.fault.type
            return ApprovalValidity(
                request_id=request.id,
                valid=reason == "valid",
                reason=reason,
                checked_at=now,
                revision=request.revision,
            )

    def _change(
        self,
        context: BrainContext,
        request: ApprovalRequest,
        command: ApprovalCommand,
        now: datetime,
    ) -> tuple[ApprovalRequest, str]:
        """Строит следующую revision после expiry, current policy и step guard."""
        decisions = request.decisions
        if command.operation == "EXPIRE":
            if now < request.expires_at:
                raise_fault("approval.conflict", "срок ещё не истёк")
            state: ApprovalState = "EXPIRED"
            event_type = "approval.expired"
        else:
            if now >= request.expires_at:
                raise_fault("approval.expired", "срок approval истёк")
            if command.operation == "REVOKE":
                state, event_type = "REVOKED", "approval.revoked"
            else:
                self._authority.current(context, request)
                now = self._clock()
                if now >= request.expires_at:
                    raise_fault(
                        "approval.expired", "срок истёк во время authority check"
                    )
                decisions, state = self._decide(context, request, command, now)
                event_type = "approval.decided"
        context = self._authority.as_actor(context, context.actor, request.case_id)
        return ApprovalRequest.model_validate(
            request.model_dump()
            | {
                "state": state,
                "decisions": decisions,
                "revision": request.revision + 1,
                "updated_at": now,
                "context": context,
                "provenance": approval_provenance(request.id, command.id, now),
            }
        ), event_type

    @staticmethod
    def _decide(
        context: BrainContext,
        request: ApprovalRequest,
        command: ApprovalCommand,
        now: datetime,
    ) -> tuple[tuple[ApprovalDecision, ...], ApprovalState]:
        """Только текущий шаг может добавить ровно одно решение."""
        index = len(request.decisions)
        if request.state != "PENDING" or index >= len(request.policy.steps):
            raise_fault("approval.conflict", "цепочка уже завершена")
        if request.policy.steps[index].principal_id != context.actor:
            raise_fault("approval.denied", "actor не является текущим шагом")
        decision = ApprovalDecision(
            step=index,
            actor=context.actor,
            choice="APPROVE" if command.operation == "APPROVE" else "REJECT",
            reason=command.reason,
            decided_at=now,
        )
        state: ApprovalState = "PENDING"
        if decision.choice == "REJECT":
            state = "REJECTED"
        elif index + 1 == len(request.policy.steps):
            state = "APPROVED"
        return (*request.decisions, decision), state

    def _required(self, context: BrainContext, request_id: str) -> ApprovalRequest:
        """Чужой/отсутствующий id не раскрывает существование чужого tenant."""
        request = self._store.get(TenantScope.from_context(context), request_id)
        if request is None:
            raise_fault("approval.not_found", "запрос не существует в tenant")
        return request

    @staticmethod
    def _check_revision(request: ApprovalRequest, command: ApprovalCommand) -> None:
        """Ранняя проверка не заменяет атомарный CAS хранилища."""
        if request.revision != command.expected_revision:
            raise_fault("approval.conflict", "revision изменилась")
        if request.state not in ("PENDING", "APPROVED"):
            raise_fault("approval.conflict", "запрос терминален")

    @staticmethod
    def _binding_reason(
        request: ApprovalRequest, binding: ApprovalBinding, now: datetime
    ) -> str:
        """APPROVED проверяется на время и полный immutable effect binding."""
        if (
            binding.case_id != request.case_id
            or binding.requester != request.requester
            or binding.action != request.definition.reference
            or binding.input_digest != request.input_digest
        ):
            return "binding_mismatch"
        if now >= request.expires_at:
            return "expired"
        if request.state != "APPROVED":
            return request.state.lower()
        return "valid"

    @contextmanager
    def _denials(self, context: BrainContext, request_id: str) -> Iterator[None]:
        """Фиксирует только безопасный denied audit, не чужой payload/input."""
        try:
            yield
        except FaultError as exc:
            if exc.fault.type in (
                "approval.denied",
                "approval.policy_denied",
                "action.denied",
            ):
                now = self._clock()
                self._store.denied(
                    TenantScope.from_context(context),
                    AuditRecord(
                        id=f"{now.isoformat()}_{uuid4().hex}",
                        context=context,
                        actor=context.actor,
                        object_type="approval_request",
                        object_id=request_id,
                        after={"fault_type": exc.fault.type},
                        result="denied",
                        recorded_at=now,
                    ),
                )
            raise
