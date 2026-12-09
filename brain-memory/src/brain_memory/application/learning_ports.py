"""Добавочные порты проекций и семантики; прежние Memory ports неизменны."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.learning import (
        Artifact,
        Extraction,
        Fact,
        Job,
        JournalQuery,
        ModelUsage,
        QueryTerms,
    )
    from brain_memory.domain.source_ledger import SourceEntry, SourceInput


class SemanticMemory(Protocol):
    """Опциональная модель без полномочий на запись и исполнение действий."""

    @property
    def version(self) -> str:
        """Возвращает явную версию модели и экстрактора."""
        ...

    def extract(self, text: str) -> tuple[Extraction, ModelUsage]:
        """Извлекает только кандидаты с цитатами."""
        ...

    def expand(self, text: str) -> tuple[QueryTerms, ModelUsage]:
        """Расширяет запрос по смыслу, не пишет память."""
        ...


class ProjectionStore(Protocol):
    """Нормализованное производное хранилище одного доверенного namespace."""

    def put(self, artifact: Artifact, *, replace: bool = False) -> None:
        """Сохраняет идемпотентно; замена разрешена только для job состояния."""
        ...

    def get(self, identifier: str) -> Artifact | None:
        """Читает точный ID только своего namespace."""
        ...

    def page(
        self, kind: str, after: str = "", limit: int = 100
    ) -> tuple[Artifact, ...]:
        """Читает следующую ограниченную страницу."""
        ...

    def candidates(
        self, query: JournalQuery, terms: tuple[str, ...]
    ) -> tuple[Fact, ...]:
        """Фильтрует namespace, оба времени и версию источника до поиска."""
        ...

    def complete(self, job: Job, facts: tuple[Fact, ...]) -> None:
        """Фиксирует факты и окончание задания в одной транзакции."""
        ...


class JournalSources(Protocol):
    """Существующий Source Ledger с адресным чтением для фоновой обработки."""

    def append(
        self, context: BrainContext, identifier: str, payload: SourceInput
    ) -> SourceEntry:
        """Сохраняет оригинал и не изменяет ранее принятые версии."""
        ...

    def read(
        self, context: BrainContext, identifier: str, revision: int | None = None
    ) -> SourceEntry | None:
        """Проверяет права до чтения текущей или точной версии."""
        ...
