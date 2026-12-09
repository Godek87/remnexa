"""BrainEvent — единый envelope события (capability brain-event).

Специализированных форматов событий не существует: любой runtime говорит одним
envelope. Источник истины схемы:
``brain-core/contracts/fabric/brain-event.schema.json``.
"""

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.provenance import BrainProvenance


class Subject(BaseModel):
    """Предмет события или команды: типизированная ссылка на сущность."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    type: str = Field(min_length=1)
    id: str = Field(min_length=1)


class BrainEvent(BaseModel):
    """Единый envelope события Brain Fabric.

    Инварианты:
        * несёт полный ``BrainContext`` — событие без контекста невалидно;
        * ``occurred_at`` (факт в мире) и ``observed_at`` (система увидела)
          существуют раздельно и не взаимозаменяемы;
        * ``payload`` непрозрачен для envelope — валидируется отдельно по
          реестру типов;
        * несёт ``BrainProvenance`` — событие и есть артефакт.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    type: str = Field(min_length=1)
    version: int = Field(ge=1)
    context: BrainContext
    subject: Subject
    occurred_at: AwareDatetime
    observed_at: AwareDatetime
    payload: dict[str, object]
    provenance: BrainProvenance
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
