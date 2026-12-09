"""AuditRecord — запись аудита (capability audit-log, CH-003).

Каждое действие, меняющее состояние, порождает запись аудита. Запись
append-only: мутирующих операций у хранилищ аудита не существует по
конструкции (``infrastructure.audit_store``), эталонное принуждение — СУБД
(``infrastructure.postgres_audit``). Запись без ``tenant_id`` невозможна:
арендатора несёт полный ``BrainContext``.
"""

from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from brain_fabric.domain.context import BrainContext

type AuditResult = Literal["success", "denied", "fault"]


class AuditRecord(BaseModel):
    """Неизменяемая запись аудита.

    Инварианты:
        * несёт полный ``BrainContext`` — запись без ``tenant_id`` невозможна;
        * ``before``/``after`` — состояние до/после (снимки или дайджесты);
        * ``result`` — исход операции: успех / отказ / fault;
        * модель frozen — запись не меняется после создания.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    context: BrainContext
    actor: str = Field(min_length=1)
    object_type: str = Field(min_length=1)
    object_id: str = Field(min_length=1)
    before: dict[str, object] | None = None
    after: dict[str, object] | None = None
    result: AuditResult
    recorded_at: AwareDatetime
