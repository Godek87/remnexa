"""Автоматическая проекция принятого события в эпизод памяти с повтором."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Protocol

from brain_memory.domain.models import MemoryDraft
from brain_memory.domain.source_ledger import SourceInput

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.event import BrainEvent

    from brain_memory.application.service import MemoryService
    from brain_memory.domain.models import MemoryNamespace, MemoryRecord
    from brain_memory.domain.source_ledger import SourceEntry


class SourceArchive(Protocol):
    """Точный исходник принимается раньше производной записи памяти."""

    def append(
        self,
        context: BrainContext,
        identifier: str,
        payload: SourceInput,
    ) -> SourceEntry:
        """Сохраняет версию, повтор возвращает тот же источник."""
        ...


class EpisodeIntake:
    """Сохраняет исходник даже при сбое проекции; повтор завершает тот же эпизод."""

    def __init__(self, archive: SourceArchive, memory: MemoryService) -> None:
        """Использует существующее ядро и точный журнал, не отдельную очередь."""
        self._archive = archive
        self._memory = memory

    def ingest(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        identifier: str,
        payload: SourceInput,
    ) -> MemoryRecord:
        """Создаёт reported-эпизод без LLM; подтверждает только завершённую проекцию."""
        self._memory.authorize(context, namespace, "write")
        source = self._archive.append(context, identifier, payload)
        evidence = source.evidence
        identity = hashlib.sha256(
            f"{namespace.key}:{identifier}:{payload.revision}".encode()
        ).hexdigest()
        return self._memory.capture(
            context,
            namespace,
            MemoryDraft(
                id=f"episode-{identity}",
                topic=identifier,
                kind="episode",
                evidence_kind="reported",
                content=payload.text,
                valid_from=payload.event_time,
                sources=(evidence,),
            ),
        )

    def receive(self, event: BrainEvent, namespace: MemoryNamespace) -> MemoryRecord:
        """Принимает уже аутентифицированный Fabric event."""
        identifier = "event-" + hashlib.sha256(event.id.encode()).hexdigest()
        return self.ingest(
            event.context,
            namespace,
            identifier,
            SourceInput(
                revision=1,
                text=event.model_dump_json(),
                event_time=event.occurred_at,
            ),
        )
