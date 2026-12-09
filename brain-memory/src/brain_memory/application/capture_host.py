"""Reference host-сервис связывает подтверждённый login и исходные события."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.activity import ActivityBatch, ActivityData

if TYPE_CHECKING:
    from collections.abc import Callable

    from brain_memory.application.activity import ActivityMemory
    from brain_memory.application.capture_ports import CaptureHostStore
    from brain_memory.domain.activity import ActivityInput, ActivityReceipt
    from brain_memory.domain.capture_host import HostConfig, HostSession

_LABELS = {
    "task.open",
    "task.save",
    "task.state",
    "task.form",
    "page.view",
    "capture.pause",
    "capture.resume",
}
_UI_TYPES = {
    "ui.page_viewed",
    "ui.element_activated",
    "ui.form_submitted",
    "ui.field_changed",
}


class CaptureHost:
    """Не принимает tenant или person от UI; полномочия остаются на сервере."""

    def __init__(
        self,
        config: HostConfig,
        store: CaptureHostStore,
        memory: Callable[[str], ActivityMemory],
    ) -> None:
        """Получает activity adapter через серверный credential lookup."""
        self.config, self.store, self.memory = config, store, memory

    def capture(
        self, session: HostSession, epoch: str, batch: ActivityBatch
    ) -> tuple[ActivityReceipt, ...]:
        """Сначала проверяет все формы и session, затем передаёт scoped оригиналы."""
        return self._capture(session, epoch, batch, self.config.browser_key)

    def capture_extension(
        self, session: HostSession, epoch: str, batch: ActivityBatch
    ) -> tuple[ActivityReceipt, ...]:
        """Use an opt-in producer; a web extension never receives its credential."""
        if self.config.extension_key is None:
            raise_fault("memory.denied", "extension capture is not configured")
        return self._capture(session, epoch, batch, self.config.extension_key)

    def _capture(
        self, session: HostSession, epoch: str, batch: ActivityBatch, key: str
    ) -> tuple[ActivityReceipt, ...]:
        """Validate observations and bind identity under the current session lock."""
        if session.member not in self.config.members or epoch != session.epoch:
            raise_fault("memory.denied", "capture session changed")
        member = self.config.members[session.member]
        items = []
        for item in batch.events:
            self._ui_allowed(item)
            if item.session_id != epoch or item.account_id is not None:
                raise_fault("memory.denied", "client cannot assign capture identity")
            mapped = item.model_copy(
                update={
                    "account_id": member.account_id,
                    "event_id": epoch + "-" + item.event_id,
                    "stream_id": epoch + "-" + item.stream_id,
                }
            )
            # Validate prefixed IDs too: model_copy does not validate.
            items.append(type(item).model_validate(mapped.model_dump()))
        with self.store.session_guard(session):
            return self.memory(key).ingest(ActivityBatch(events=tuple(items)))

    def _ui_allowed(self, item: ActivityInput) -> None:
        data = item.data
        if item.event_type not in _UI_TYPES or data.label not in _LABELS:
            raise_fault("memory.denied", "capture action not enabled")
        if data.detail is not None or data.exit_code is not None:
            raise_fault("memory.denied", "capture content excluded")
        if data.route is not None and data.route not in {"/", "/tasks", "/memory"}:
            raise_fault("memory.denied", "capture route excluded")
        if data.field is not None and data.field != "state":
            raise_fault("memory.denied", "capture field excluded")
        for value in (data.before, data.after):
            if value is not None and value not in {"open", "in_progress", "completed"}:
                raise_fault("memory.denied", "capture value excluded")
        if any(obj.kind != "task" for obj in item.objects):
            raise_fault("memory.denied", "capture object excluded")
        # Rebuild from a closed DTO; no DOM strings or arbitrary payload are retained.
        ActivityData.model_validate(data.model_dump())

    def relay(self) -> int:
        """Commit в host уже состоялся; сбой Memory оставляет durable outbox."""
        count = 0
        for event in self.store.pending():
            receipt = self.memory(self.config.backend_key).ingest(
                ActivityBatch(events=(event,))
            )[0]
            if receipt.status in {"accepted", "duplicate"}:
                self.store.delivered(event.event_id)
                count += 1
            elif receipt.status == "rejected":
                raise_fault(
                    "memory.conflict", "host outbox rejected; operator repair required"
                )
            else:
                break
        return count
