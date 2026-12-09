"""BrainRun — durable-операция с явными шагами (capability brain-run, CH-005).

Любая значимая операция (векторизация, reasoning, восстановление стореджа,
эксперимент MetaModel) представляется как ``BrainRun`` с явными шагами.
Определение run — данные (:class:`RunDefinition`); исполнитель живёт за
портом ``RunEngine`` (application-слой) — движок durability (DBOS как
reference implementation, ADR-0001 reopened v1.3) не протекает в доменный код.
"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, Field

from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from collections.abc import Callable

type RunType = Literal[
    "DataRun",
    "StorageRun",
    "CognitiveRun",
    "ModelRun",
    "InferenceRun",
    "PredictionRun",
    "OptimizationRun",
    "DecisionRun",
    "ActionRun",
    "RecoveryRun",
    "SimulationRun",
    "MetaModelRun",
    "AgentRun",
]
"""Таксономия run (план v1.3, Приложение E.2).

Core-типы (12) — фундамент Cognitive Runtime: ``DataRun``, ``StorageRun``,
``CognitiveRun``, ``ModelRun``, ``InferenceRun``, ``PredictionRun``,
``OptimizationRun``, ``DecisionRun``, ``ActionRun``, ``RecoveryRun``,
``SimulationRun``, ``MetaModelRun``.

``AgentRun`` — задокументированный optional extension вне core-таксономии:
значение остаётся валидным, но agents не фундамент Cognitive Runtime
(E.15 п.10), поэтому в перечень core-типов он не входит.
"""

type StepState = Literal["pending", "running", "completed", "compensated", "failed"]
type RunState = Literal["pending", "running", "completed", "compensated", "failed"]


class PermanentStepError(Exception):
    """Перманентный отказ шага: ретраи бессмысленны, требуется компенсация.

    Эффект шага возбуждает это исключение, когда повторное исполнение не
    имеет смысла; движок обязан исполнить компенсации завершённых шагов в
    обратном порядке и завершить run в состоянии ``compensated``.
    """


@dataclass(frozen=True, slots=True)
class RunStep:
    """Шаг run: чистый callable-эффект и опциональная компенсация.

    Контракт идемпотентности (граница at-least-once движка, бенчмарк CH-004,
    сценарий 2.5): эффект шага и его durable-чекпоинт не атомарны — прерванный
    посреди исполнения шаг после recovery исполняется заново целиком. Поэтому
    каждый шаг ОБЯЗАН быть идемпотентным (повторный вызов эффекта не даёт
    двойного результата) либо иметь явную компенсацию ``compensate``;
    длинные операции нарезаются на шаги-чекпоинты соразмерной длительности.

    Эффект и компенсация получают производный ``BrainContext`` с заполненным
    ``run_id`` — порождаемые ими события несут run_id.
    """

    name: str
    effect: Callable[[BrainContext], None]
    compensate: Callable[[BrainContext], None] | None = None

    def __post_init__(self) -> None:
        """Отвергает шаг без имени.

        Raises:
            FaultError: ``run.definition_invalid`` — пустое имя шага.
        """
        if not self.name:
            raise_fault("run.definition_invalid", "шаг run без имени невозможен")


@dataclass(frozen=True, slots=True)
class RunDefinition:
    """Декларативное определение run: тип из таксономии и явный список шагов.

    Определение — данные без знания о движке; несёт callables эффектов и
    компенсаций, поэтому это frozen dataclass, а не pydantic-модель.
    """

    type: RunType
    steps: tuple[RunStep, ...]

    def __post_init__(self) -> None:
        """Отвергает определение без шагов или с дублями имён.

        Raises:
            FaultError: ``run.definition_invalid`` — нет шагов либо имена
                шагов неуникальны.
        """
        if not self.steps:
            raise_fault("run.definition_invalid", "run без явных шагов невозможен")
        names = [step.name for step in self.steps]
        if len(names) != len(set(names)):
            raise_fault("run.definition_invalid", f"имена шагов неуникальны: {names!r}")


class StepStatus(BaseModel):
    """Состояние одного шага run."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    state: StepState


class BrainRun(BaseModel):
    """Состояние durable-операции: тип, полный контекст, шаги-состояния.

    Инварианты:
        * несёт полный ``BrainContext`` — run без ``tenant_id`` не создаётся
          (контекст без арендатора невалиден по конструкции);
        * ``context.run_id`` заполнен и равен ``run_id`` — события,
          порождённые внутри run, наследуют его;
        * иммутабелен — смена состояния порождает новую копию.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(min_length=1)
    type: RunType
    context: BrainContext
    idempotency_key: str = Field(min_length=1)
    state: RunState
    steps: tuple[StepStatus, ...]
