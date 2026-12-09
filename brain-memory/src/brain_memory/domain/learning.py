"""Контракты журнала знаний и проверяемого опыта, независимые от модели."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, Field, TypeAdapter

from brain_memory.domain.models import EvidenceRef, MemoryModel


def normalized(value: str) -> str:
    """Нормализует явное имя сущности без выдуманного объединения синонимов."""
    return " ".join(value.casefold().split())


class Claim(MemoryModel):
    """Кандидат модели: цитата проверяема, истинность утверждения не гарантирована."""

    subject: str = Field(min_length=1, max_length=200)
    predicate: str = Field(min_length=1, max_length=200)
    value: str = Field(min_length=1, max_length=1000)
    quote: str = Field(min_length=1, max_length=2000)


class Extraction(MemoryModel):
    """Ограниченный структурированный результат извлечения."""

    claims: tuple[Claim, ...] = Field(max_length=24)


class QueryTerms(MemoryModel):
    """Семантическое расширение запроса, не ответ и не новые знания."""

    terms: tuple[str, ...] = Field(max_length=8)


class ModelAnswer(MemoryModel):
    """Short answer of the evaluation answerer; never stored as memory."""

    answer: str = Field(max_length=1000)


class ModelUsage(MemoryModel):
    """Измеренные токены и время; локальная энергия не объявляется бесплатной."""

    model: str
    model_digest: str | None = None
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    elapsed_ms: float = Field(default=0, ge=0)


class Fact(MemoryModel):
    """Проекция утверждения с точным оригиналом, временем и версией экстрактора."""

    kind: Literal["fact"] = "fact"
    identifier: str
    source: EvidenceRef
    claim: Claim
    event_at: AwareDatetime
    observed_at: AwareDatetime
    projected_at: AwareDatetime
    extractor: str
    epistemic: Literal["reported_candidate"] = "reported_candidate"


class Job(MemoryModel):
    """Видимое состояние обработки; очередь и lease принадлежат Fabric."""

    kind: Literal["job"] = "job"
    identifier: str
    source: EvidenceRef
    state: Literal["pending", "running", "completed", "failed", "cancelled"]
    attempts: int = 0
    lease_token: str | None = None
    updated_at: AwareDatetime
    error: str | None = None
    usage: ModelUsage | None = None
    fact_ids: tuple[str, ...] = ()


class Method(MemoryModel):
    """Версионированный кандидат метода; доверие выводится из исходов, не флага."""

    kind: Literal["method"] = "method"
    identifier: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    source: EvidenceRef
    task: str = Field(min_length=1, max_length=1000)
    plan: str = Field(min_length=1, max_length=4000)
    conditions: tuple[str, ...] = Field(min_length=1, max_length=16)
    previous: str | None = None


class Outcome(MemoryModel):
    """Явная обратная связь оператора; модель не вызывает этот контракт сама."""

    kind: Literal["outcome"] = "outcome"
    identifier: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    source: EvidenceRef
    method_id: str
    task: str = Field(min_length=1, max_length=1000)
    actions: tuple[str, ...] = Field(min_length=1, max_length=32)
    conditions: tuple[str, ...] = Field(min_length=1, max_length=16)
    result: Literal["passed", "failed"]
    verification: Literal["operator_feedback"] = "operator_feedback"
    quote: str = Field(min_length=1, max_length=2000)
    correction: str = Field(default="", max_length=2000)


class Resolution(MemoryModel):
    """Явное разрешение спора с основанием; исходные утверждения остаются."""

    kind: Literal["resolution"] = "resolution"
    identifier: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    source: EvidenceRef
    selected: str
    rejected: tuple[str, ...] = Field(min_length=1, max_length=32)
    reason: str = Field(min_length=1, max_length=2000)
    effective_at: AwareDatetime
    recorded_at: AwareDatetime


class Erasure(MemoryModel):
    """Минимальная квитанция удаления: без текста, защищает от старого replay."""

    kind: Literal["erasure"] = "erasure"
    identifier: str
    source_id: str
    at: AwareDatetime


type Artifact = Annotated[
    Fact | Job | Method | Outcome | Resolution | Erasure, Field(discriminator="kind")
]
ARTIFACT = TypeAdapter(Artifact)


class JournalQuery(MemoryModel):
    """Явные два времени, ограниченный контекст и необязательный semantic adapter."""

    text: str = Field(min_length=1, max_length=2000)
    valid_at: AwareDatetime
    known_at: AwareDatetime
    max_items: int = Field(default=12, ge=1, le=50)
    max_chars: int = Field(default=12000, ge=100, le=100000)
    semantic: bool = False
    graph_hops: int = Field(default=1, ge=0, le=2)


class JournalReadout(MemoryModel):
    """Доказательный контекст; фрагменты, конфликты и неполнота видны вызывающему."""

    facts: tuple[Fact, ...]
    conflicts: tuple[str, ...]
    channels: tuple[str, ...]
    usage: ModelUsage | None = None
    truncated: bool = False
    degraded: bool = False
    insufficient_evidence: bool = False
    candidate_limit: int = 500


class MethodChoice(MemoryModel):
    """Методы с подтверждённым исходом и отдельно запрещённые неудачные версии."""

    eligible: tuple[Method, ...]
    blocked_ids: tuple[str, ...]
    evidence: tuple[Outcome, ...]
    incomplete: bool = False
