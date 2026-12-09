"""Эталонный журнальный движок RunEngine (CH-005, перенос из бенчмарка CH-004).

In-memory адаптер порта ``RunEngine`` с семантикой ``JournalEngine``
бенчмарка: пропуск зажурналированных шагов при повторном исполнении,
идемпотентность по ключу (завершённый run не исполняется заново), саги —
компенсации в обратном порядке при перманентном отказе. Контрактные тесты
гоняются на нём и на ``DbosRunEngine`` — одни сценарии, два адаптера.
"""

from typing import TYPE_CHECKING

from brain_fabric.application.run_engine import (
    derive_run_context,
    run_id_for_key,
    run_state_event,
)
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.run import (
    BrainRun,
    PermanentStepError,
    RunState,
    StepState,
    StepStatus,
)
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.event import BrainEvent
    from brain_fabric.domain.run import RunDefinition
    from brain_fabric.infrastructure.run_store import RunStore


class JournalRunEngine:
    """In-memory журнальный движок: resume, идемпотентность, саги."""

    def __init__(self, *, store: RunStore) -> None:
        """Принимает скоупленное хранилище метаданных run явной зависимостью."""
        self._store = store
        self._journal: dict[str, list[int]] = {}
        self._runs: dict[str, BrainRun] = {}
        self._events: list[BrainEvent] = []

    def submit(
        self,
        definition: RunDefinition,
        context: BrainContext,
        *,
        idempotency_key: str,
    ) -> str:
        """Исполняет run синхронно, пропуская зажурналированные шаги.

        Завершённый (``completed``/``compensated``) run с тем же ключом не
        исполняется заново; run, упавший непостоянным отказом, при повторном
        submit возобновляется с первого незавершённого шага.

        Raises:
            Exception: неперманентный отказ шага пробрасывается после
                фиксации состояния ``failed`` — повторный submit возобновит
                run с места падения.
        """
        run_id = run_id_for_key(idempotency_key)
        existing = self._runs.get(run_id)
        if existing is not None and existing.state in {"completed", "compensated"}:
            return run_id
        bound = derive_run_context(context, run_id=run_id)
        done = self._journal.setdefault(run_id, [])
        run = self._transition(
            BrainRun(
                run_id=run_id,
                type=definition.type,
                context=bound,
                idempotency_key=idempotency_key,
                state="running",
                steps=self._statuses(definition, done),
            )
        )
        for index, step in enumerate(definition.steps):
            if index in done:
                continue
            try:
                step.effect(bound)
            except PermanentStepError:
                self._compensate(definition, bound, done)
                self._transition(
                    run.model_copy(
                        update={
                            "state": "compensated",
                            "steps": self._statuses(
                                definition, done, failed_at=index, compensated=True
                            ),
                        }
                    )
                )
                return run_id
            except Exception:
                self._transition(
                    run.model_copy(
                        update={
                            "state": "failed",
                            "steps": self._statuses(definition, done, failed_at=index),
                        }
                    )
                )
                raise
            done.append(index)
        self._transition(
            run.model_copy(
                update={
                    "state": "completed",
                    "steps": self._statuses(definition, done),
                }
            )
        )
        return run_id

    def status(self, run_id: str) -> RunState:
        """Возвращает состояние run по его идентификатору.

        Raises:
            FaultError: ``run.unknown_id`` — run с таким id не существует.
        """
        run = self._runs.get(run_id)
        if run is None:
            raise_fault("run.unknown_id", f"run {run_id!r} не существует")
        return run.state

    def drain_events(self) -> tuple[BrainEvent, ...]:
        """Отдаёт накопленные события ``run.state_changed`` и очищает буфер."""
        drained = tuple(self._events)
        self._events.clear()
        return drained

    def _compensate(
        self,
        definition: RunDefinition,
        bound: BrainContext,
        done: list[int],
    ) -> None:
        """Исполняет компенсации завершённых шагов в обратном порядке."""
        for index in reversed(done):
            compensate = definition.steps[index].compensate
            if compensate is not None:
                compensate(bound)

    def _transition(self, run: BrainRun) -> BrainRun:
        """Фиксирует состояние run: снапшот, скоупленный store, событие."""
        self._runs[run.run_id] = run
        self._store.record(TenantScope.from_context(run.context), run)
        self._events.append(run_state_event(run))
        return run

    @staticmethod
    def _statuses(
        definition: RunDefinition,
        done: list[int],
        *,
        failed_at: int | None = None,
        compensated: bool = False,
    ) -> tuple[StepStatus, ...]:
        """Строит состояния шагов из журнала и (опционально) отказавшего шага."""

        def state_for(index: int) -> StepState:
            if index == failed_at:
                return "failed"
            if index in done:
                return "compensated" if compensated else "completed"
            return "pending"

        return tuple(
            StepStatus(name=step.name, state=state_for(index))
            for index, step in enumerate(definition.steps)
        )
