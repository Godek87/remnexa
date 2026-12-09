"""Порт RunEngine — исполнитель BrainRun за границей абстракции (CH-005).

Доменный и application-код зависят только от этого порта; текущий движок
durability (DBOS как reference implementation, ADR-0001 reopened v1.3)
живёт за адаптером в инфраструктурном слое
(``DbosRunEngine``), эталонная семантика — ``JournalRunEngine``. Контракт:
шаги исполняются по порядку, состояние сохраняется durable, при перманентном
отказе компенсации исполняются в обратном порядке; смена состояния run
порождает ``BrainEvent`` ``run.state_changed`` v1 — вызывающий обязан
опубликовать накопленные события (:meth:`RunEngine.drain_events`).
"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

from brain_fabric.application.propagation import new_event
from brain_fabric.domain.provenance import BrainProvenance

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.event import BrainEvent
    from brain_fabric.domain.run import BrainRun, RunDefinition, RunState


def run_id_for_key(idempotency_key: str) -> str:
    """Детерминированно выводит ``run_id`` из идемпотентного ключа.

    Один ключ — один run: дубль входного события с тем же ключом попадает в
    тот же run и не даёт двойного эффекта (у DBOS ``run_id`` становится
    workflow id — идемпотентность обеспечивает движок).
    """
    return f"run_{idempotency_key}"


def derive_run_context(parent: BrainContext, *, run_id: str) -> BrainContext:
    """Производит контекст run: ``run_id`` попадает в причинную цепочку.

    Все события и эффекты, порождаемые внутри run, несут этот контекст —
    и, следовательно, ``run_id``. Родитель не изменяется.
    """
    return parent.model_copy(update={"run_id": run_id})


def run_state_event(run: BrainRun) -> BrainEvent:
    """Строит событие ``run.state_changed`` v1 для смены состояния run.

    Контекст события — контекст run (несёт ``run_id``); вызывающий обязан
    опубликовать событие — тихой смены состояния не существует.
    """
    now = datetime.now(UTC)
    return new_event(
        context=run.context,
        type="run.state_changed",
        version=1,
        subject_type="brain_run",
        subject_id=run.run_id,
        payload={
            "run_id": run.run_id,
            "type": run.type,
            "state": run.state,
            "idempotency_key": run.idempotency_key,
            "steps": [
                {"name": status.name, "state": status.state} for status in run.steps
            ],
        },
        provenance=BrainProvenance(
            source=f"run:{run.run_id}",
            producer="brain_fabric.run_engine",
            inputs=(run.run_id,),
            created_at=now,
        ),
        occurred_at=now,
        observed_at=now,
    )


class RunEngine(Protocol):
    """Порт исполнителя BrainRun: submit / status / drain_events.

    Контракт:
        * ``submit`` исполняет шаги определения по порядку в производном
          контексте (:func:`derive_run_context`); при перманентном отказе
          (``PermanentStepError``) компенсации завершённых шагов исполняются
          в обратном порядке и run завершается в состоянии ``compensated``;
        * повторный ``submit`` с тем же идемпотентным ключом не даёт двойного
          эффекта и возвращает тот же ``run_id``;
        * состояние шагов сохраняется durable — после отказа процесса run
          возобновляется с первого незавершённого шага.
    """

    def submit(
        self,
        definition: RunDefinition,
        context: BrainContext,
        *,
        idempotency_key: str,
    ) -> str:
        """Исполняет run по определению; возвращает ``run_id``."""
        ...

    def status(self, run_id: str) -> RunState:
        """Возвращает состояние run по его идентификатору.

        Raises:
            FaultError: ``run.unknown_id`` — run с таким id не существует.
        """
        ...

    def drain_events(self) -> tuple[BrainEvent, ...]:
        """Отдаёт накопленные события ``run.state_changed`` и очищает буфер.

        Вызывающий обязан опубликовать полученные события.
        """
        ...
