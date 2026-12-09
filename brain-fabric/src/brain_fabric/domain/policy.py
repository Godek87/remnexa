"""PolicyDecision — решение политики до операции (capability policy-runtime).

Оценка политики происходит до трансформации, до действия и до чтения
(INV-DATA-010) — точки ``pre_transform`` / ``pre_action`` / ``pre_read``.
Решение — артефакт: несёт ``BrainProvenance``.
"""

from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from brain_fabric.domain.provenance import BrainProvenance
from brain_fabric.domain.scope import TenantScope

type PolicyDecisionKind = Literal["allow", "deny", "require_approval"]

type EvaluationPoint = Literal["pre_transform", "pre_action", "pre_read"]

# Скоупы политики (контракт CH-003): tenant и column реализованы,
# role / row / residency — слоты контракта, реализация в волнах 1 и 5.
type PolicyScopeKind = Literal["tenant", "role", "row", "column", "residency"]


class PolicyDecision(BaseModel):
    """Решение политики, вынесенное до операции.

    Инварианты:
        * решение одно из allow / deny / require_approval и несёт причину,
          идентификатор политики и оцененный скоуп;
        * ``excluded_columns`` перечисляет колонки, исключённые из операции
          (column-level запреты и PII) — факт исключения зафиксирован
          в решении;
        * решение — артефакт: несёт ``BrainProvenance``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    decision: PolicyDecisionKind
    reason: str = Field(min_length=1)
    policy_id: str = Field(min_length=1)
    evaluation_point: EvaluationPoint
    scope: TenantScope
    excluded_columns: tuple[str, ...] = ()
    provenance: BrainProvenance
    decided_at: AwareDatetime
