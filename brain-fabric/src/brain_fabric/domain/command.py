"""BrainCommand — императивная команда между runtime (capability brain-command).

Источник истины схемы: ``brain-core/contracts/fabric/brain-command.schema.json``.
"""

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.event import Subject


class BrainCommand(BaseModel):
    """Императивное указание одному runtime от другого.

    Инварианты:
        * несёт полный ``BrainContext`` — команда без арендатора отвергается
          до исполнения;
        * ``idempotency_key`` обязателен: дважды доставленная команда с одним
          ключом не исполняется дважды (принуждение — в ``brain-run``).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    type: str = Field(min_length=1)
    version: int = Field(ge=1)
    context: BrainContext
    subject: Subject
    payload: dict[str, object]
    issued_at: AwareDatetime
    idempotency_key: str = Field(min_length=1)
