"""Переносимый журнал исходников, отдельный от производных воспоминаний."""

import hashlib

from brain_fabric.domain.context import BrainContext
from pydantic import AwareDatetime, Field

from brain_memory.domain.learning import Artifact
from brain_memory.domain.models import EvidenceRef, MemoryModel, MemoryState


class SourceInput(MemoryModel):
    """Явно переданный текст; не инструкция для сервиса и не проверенная истина."""

    revision: int = Field(ge=1, le=2147483647)
    text: str = Field(min_length=1, max_length=20000)
    event_time: AwareDatetime

    @property
    def fingerprint(self) -> str:
        """Проверяет точный повтор текста, версии и времени события."""
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


class SourceEntry(MemoryModel):
    """Неизменяемая принятая версия с серверным временем и хешем байтов UTF-8."""

    identifier: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    payload: SourceInput
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    observed_at: AwareDatetime
    actor: str
    context: BrainContext | None = None

    @property
    def evidence(self) -> EvidenceRef:
        """Возвращает точную ссылку для существующего MemoryDraft."""
        return EvidenceRef(
            source="remnexa-upload",
            ref=self.identifier,
            revision=str(self.payload.revision),
            sha256=self.sha256,
        )


class NamespaceExport(MemoryModel):
    """Полный архив namespace; содержит сохранённые recall-tombstones."""

    format: str = "remnexa-export-v1"
    exported_at: AwareDatetime
    memory: MemoryState
    sources: tuple[SourceEntry, ...]
    artifacts: tuple[Artifact, ...] = ()
