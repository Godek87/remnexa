"""HTTP-интеграция долгоживущего журнала, истории и проверяемых методов."""

# ruff: noqa: TC001, TC003 -- FastAPI читает эти аннотации в runtime.

from collections.abc import Callable
from typing import Annotated

from brain_fabric.domain.fault import raise_fault
from fastapi import Depends, FastAPI, HTTPException, Path
from pydantic import Field

from brain_memory.application.journal_reader import JournalReader
from brain_memory.application.learning import ExperienceMemory
from brain_memory.domain.learning import (
    Artifact,
    Fact,
    Job,
    JournalQuery,
    JournalReadout,
    Method,
    MethodChoice,
    Outcome,
    Resolution,
    normalized,
)
from brain_memory.domain.models import EvidenceRef, MemoryModel
from brain_memory.domain.source_ledger import SourceEntry, SourceInput
from brain_memory.interfaces.runtime import Access, CustomerRuntime

type SourceId = Annotated[str, Path(pattern=r"^[a-zA-Z0-9_-]{1,128}$")]


class Conditions(MemoryModel):
    """Условия новой задачи, сопоставляемые с проверенным опытом."""

    conditions: tuple[str, ...] = Field(min_length=1, max_length=16)


def register_learning(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Использует ту же авторизацию, что и существующий memory API."""
    _journal_routes(app, runtime, access)
    _search_routes(app, runtime, access)
    _method_routes(app, runtime, access)
    _resolution_routes(app, runtime, access)


def read(current: Access) -> None:
    """Проверяет действующее право чтения."""
    current.memory.authorize(current.context, current.namespace, "read")


def write(current: Access) -> None:
    """Проверяет оба полномочия перед изменением."""
    read(current)
    current.memory.authorize(current.context, current.namespace, "write")


def evidence(current: Access, source: EvidenceRef, quote: str = "") -> None:
    """Проверяет точный оригинал и цитату."""
    if source.source != "remnexa-upload" or not source.revision.isdecimal():
        raise_fault("memory.invalid", "invalid source revision")
    revision = int(source.revision)
    if not 1 <= revision <= 2147483647:
        raise_fault("memory.invalid", "invalid source revision")
    entry = current.ledger.read(current.context, source.ref, revision)
    if entry is None or entry.evidence != source or quote not in entry.payload.text:
        raise_fault("memory.denied", "exact evidence unavailable")


def _journal_routes(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Регистрирует операции journal."""
    prefix = "/v1/namespaces/{namespace}"

    @app.put(prefix + "/journal/{source_id}")
    def ingest(
        source_id: SourceId,
        payload: SourceInput,
        current: Annotated[Access, Depends(access)],
    ) -> Job:
        """Сохраняет исходник и публикует durable задание; модель работает отдельно."""
        return runtime.journal(current).ingest(
            current.context, current.namespace, source_id, payload
        )

    @app.post(prefix + "/process")
    def process(current: Annotated[Access, Depends(access)]) -> Job | None:
        """Обрабатывает одну запись; постоянный worker запускается через CLI."""
        return runtime.journal(current).process_once(current.context, current.namespace)

    @app.get(prefix + "/jobs")
    def jobs(
        current: Annotated[Access, Depends(access)], after: str = ""
    ) -> tuple[Artifact, ...]:
        """Показывает очередь, завершение и санитизированные ошибки."""
        read(current)
        return runtime.projections(current).page("job", after)

    @app.get(prefix + "/history")
    def history(
        current: Annotated[Access, Depends(access)],
        after_id: str = "",
        after_revision: int = 0,
    ) -> tuple[SourceEntry, ...]:
        """Читает страницу неизменяемых оригиналов, включая прежние версии."""
        read(current)
        return current.ledger.page(current.context, after_id, after_revision)

    @app.delete(prefix + "/sources/{source_id}")
    def erase(
        source_id: SourceId, current: Annotated[Access, Depends(access)]
    ) -> dict[str, str]:
        """Удаляет живые данные; backups остаются под политикой оператора."""
        current.memory.authorize(current.context, current.namespace, "forget")
        runtime.projections(current).erase(source_id)
        return {
            "status": "erased_from_live_store",
            "backups": "operator_retention_policy",
        }


def _search_routes(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Регистрирует операции search."""
    prefix = "/v1/namespaces/{namespace}"

    @app.post(prefix + "/search")
    def search(
        query: JournalQuery, current: Annotated[Access, Depends(access)]
    ) -> JournalReadout:
        """Возвращает исторические фрагменты с источниками и конфликтами."""
        read(current)
        if query.known_at > runtime.clock.now():
            raise HTTPException(422, "knowledge time is in the future")
        result = JournalReader(runtime.projections(current), runtime.model).search(
            query
        )
        # Точная версия проверяется после поиска: удаление не раскрывает кэш.
        valid: list[Fact] = []
        for fact in result.facts:
            entry = current.ledger.read(
                current.context, fact.source.ref, int(fact.source.revision)
            )
            if (
                entry is not None
                and entry.evidence == fact.source
                and fact.claim.quote in entry.payload.text
            ):
                valid.append(fact)
        read(current)
        if len(valid) != len(result.facts):
            # Отозванный оригинал не должен остаться даже в названиях конфликтов.
            return result.model_copy(
                update={
                    "facts": (),
                    "conflicts": (),
                    "degraded": True,
                    "insufficient_evidence": True,
                }
            )
        return result


def _method_routes(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Регистрирует операции method."""
    prefix = "/v1/namespaces/{namespace}"

    @app.post(prefix + "/methods")
    def propose(method: Method, current: Annotated[Access, Depends(access)]) -> Method:
        """Сохраняет кандидата; успешный исход ещё не подразумевается."""
        write(current)
        evidence(current, method.source)
        ExperienceMemory(
            runtime.projections(current), current.ledger, current.context
        ).propose(method)
        return method

    @app.post(prefix + "/outcomes")
    def outcome(item: Outcome, current: Annotated[Access, Depends(access)]) -> Outcome:
        """Принимает явную обратную связь с точной цитатой результата."""
        write(current)
        evidence(current, item.source, item.quote)
        ExperienceMemory(
            runtime.projections(current), current.ledger, current.context
        ).outcome(item)
        return item

    @app.post(prefix + "/methods/select")
    def choose(
        request: Conditions, current: Annotated[Access, Depends(access)]
    ) -> MethodChoice:
        """Проверяет применимость и отрицательный опыт в заданных условиях."""
        read(current)
        return ExperienceMemory(
            runtime.projections(current), current.ledger, current.context
        ).choose(request.conditions)


def _resolution_routes(
    app: FastAPI, runtime: CustomerRuntime, access: Callable[..., Access]
) -> None:
    """Регистрирует операции resolution."""
    prefix = "/v1/namespaces/{namespace}"

    @app.post(prefix + "/resolutions")
    def resolve(
        item: Resolution, current: Annotated[Access, Depends(access)]
    ) -> Resolution:
        """Сохраняет выбор оператора с основанием и серверным временем."""
        write(current)
        evidence(current, item.source)
        store = runtime.projections(current)
        selected = store.get(item.selected)
        if not isinstance(selected, Fact) or item.selected in item.rejected:
            raise HTTPException(422, "selected claim unavailable")
        for identifier in item.rejected:
            other = store.get(identifier)
            if not isinstance(other, Fact) or (
                normalized(selected.claim.subject),
                normalized(selected.claim.predicate),
            ) != (normalized(other.claim.subject), normalized(other.claim.predicate)):
                raise HTTPException(422, "claims concern different subjects")
        saved = item.model_copy(update={"recorded_at": runtime.clock.now()})
        store.put(saved)
        return saved
