"""Адаптер DBOS за портом RunEngine (CH-005, design.md вариант 2; ADR-0001).

DBOS — библиотека в процессе с декораторами и глобальным launch; адаптер
прячет этот стиль за портом ``RunEngine``: доменные определения run остаются
данными, декораторы применяются к обобщённым обёрткам при создании адаптера,
а не при импорте. ``dbos`` — опциональная зависимость (extra ``dbos``):
импорт ленивый, внутри ``__init__`` — модуль без установленного dbos не
ломает импорт пакета.

Политика ``app_version`` (закрывает открытый вопрос design.md):
    * версия определений run передаётся в адаптер ЯВНО (``app_version``) и
      выставляется движку через ``DBOSConfig["application_version"]`` —
      авто-хэш кода DBOS не используется, чтобы версия не менялась от
      несущественных правок обёрток;
    * recovery при ``launch()`` подхватывает только PENDING-run СВОЕЙ версии
      (семантика DBOS 2.31, проверена бенчмарком CH-004): процесс с той же
      ``app_version`` и теми же зарегистрированными определениями доводит
      прерванные run до конца автоматически;
    * деплой при живых run: несовместимое изменение определений = новая
      ``app_version``; исполнитель старой версии держат запущенным до
      осушения (drain) его PENDING-run — run между версиями не мигрируют.

Границы адаптера:
    * один адаптер на процесс (DBOS глобален); ``launch()`` — до первого
      ``submit``, ``destroy()`` — при остановке;
    * определения run регистрируются при создании адаптера и обязаны быть
      теми же в процессе recovery;
    * буфер ``drain_events`` локален процессу: события переходов, чекпоинты
      которых сделал упавший процесс, при recovery не переиздаются.
"""

from typing import TYPE_CHECKING

from brain_fabric.application.run_engine import (
    derive_run_context,
    run_id_for_key,
    run_state_event,
)
from brain_fabric.domain.context import BrainContext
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
    from collections.abc import Callable, Mapping

    from dbos import DBOS, WorkflowHandle

    from brain_fabric.domain.event import BrainEvent
    from brain_fabric.domain.run import RunDefinition
    from brain_fabric.infrastructure.run_store import RunStore

_FAILED_STATUSES: frozenset[str] = frozenset(
    {"ERROR", "CANCELLED", "MAX_RECOVERY_ATTEMPTS_EXCEEDED"}
)


class DbosRunEngine:
    """Адаптер порта ``RunEngine`` поверх DBOS Transact (ADR-0001)."""

    def __init__(
        self,
        *,
        system_database_url: str,
        definitions: Mapping[str, RunDefinition],
        run_store: RunStore,
        app_version: str,
        name: str = "brain-fabric",
    ) -> None:
        """Конфигурирует DBOS и регистрирует обёртки шагов/воркфлоу.

        Args:
            system_database_url: DSN PostgreSQL (system database DBOS живёт
                в схеме ``dbos`` той же БД).
            definitions: реестр определений run по стабильным ключам; в
                процессе recovery обязаны быть зарегистрированы те же
                определения под теми же ключами.
            run_store: скоупленное хранилище метаданных run (``brain_runs``).
            app_version: явная версия определений run (политика — в
                докстринге модуля).
            name: имя приложения в DBOS.
        """
        from dbos import DBOS, DBOSConfig, SetWorkflowID
        from dbos import error as dbos_error

        self._definitions = dict(definitions)
        self._keys = {definition: key for key, definition in self._definitions.items()}
        self._run_store = run_store
        self._events: list[BrainEvent] = []
        self._dbos = DBOS
        self._set_workflow_id = SetWorkflowID
        self._nonexistent_error: type[Exception] = (
            dbos_error.DBOSNonExistentWorkflowError
        )

        config: DBOSConfig = {
            "name": name,
            "system_database_url": system_database_url,
            "application_version": app_version,
            "run_admin_server": False,
            "log_level": "WARNING",
        }
        DBOS(config=config)
        self._workflow = self._register_workflow(DBOS)

    def _register_workflow(
        self, dbos: type[DBOS]
    ) -> Callable[[str, dict[str, object], str], str]:
        """Регистрирует обобщённые durable-обёртки шагов и воркфлоу в DBOS.

        Декораторы применяются здесь, при создании адаптера, а не при импорте
        модуля — доменные определения run остаются данными.
        """

        @dbos.step()
        def run_step_effect(
            definition_key: str, index: int, context_data: dict[str, object]
        ) -> None:
            """Durable-эффект шага ``index`` определения ``definition_key``."""
            step = self._definitions[definition_key].steps[index]
            step.effect(BrainContext.model_validate(context_data))

        @dbos.step()
        def run_step_compensation(
            definition_key: str, index: int, context_data: dict[str, object]
        ) -> None:
            """Durable-компенсация шага ``index``."""
            compensate = self._definitions[definition_key].steps[index].compensate
            if compensate is not None:
                compensate(BrainContext.model_validate(context_data))

        @dbos.step()
        def record_run_state(
            definition_key: str,
            context_data: dict[str, object],
            idempotency_key: str,
            state: RunState,
            executed: int,
            failed_at: int | None,
        ) -> None:
            """Durable-фиксация состояния run: ``brain_runs`` + событие."""
            self._record_state(
                definition_key,
                context_data,
                idempotency_key,
                state,
                executed,
                failed_at,
            )

        @dbos.workflow()
        def brain_run_workflow(
            definition_key: str,
            context_data: dict[str, object],
            idempotency_key: str,
        ) -> str:
            """Обобщённый durable-воркфлоу: шаги по порядку, саги руками."""
            workflow_id = dbos.workflow_id
            if workflow_id is None:
                msg = "нет контекста воркфлоу DBOS"
                raise RuntimeError(msg)
            return self._execute_run(
                definition_key,
                context_data,
                idempotency_key,
                run_id=workflow_id,
                effect=run_step_effect,
                compensation=run_step_compensation,
                record=record_run_state,
            )

        return brain_run_workflow

    def _execute_run(
        self,
        definition_key: str,
        context_data: dict[str, object],
        idempotency_key: str,
        *,
        run_id: str,
        effect: Callable[[str, int, dict[str, object]], None],
        compensation: Callable[[str, int, dict[str, object]], None],
        record: Callable[
            [str, dict[str, object], str, RunState, int, int | None], None
        ],
    ) -> str:
        """Тело воркфлоу: шаги по порядку, при перманентном отказе — сага.

        Вызывается только из durable-воркфлоу; ``effect`` / ``compensation`` /
        ``record`` — зарегистрированные DBOS-шаги (чекпоинт на каждом вызове).
        """
        definition = self._definitions[definition_key]
        bound = derive_run_context(
            BrainContext.model_validate(context_data), run_id=run_id
        )
        bound_data = bound.model_dump(mode="json")
        record(definition_key, bound_data, idempotency_key, "running", 0, None)
        executed = 0
        try:
            for index in range(len(definition.steps)):
                effect(definition_key, index, bound_data)
                executed = index + 1
        except PermanentStepError:
            for index in reversed(range(executed)):
                compensation(definition_key, index, bound_data)
            record(
                definition_key,
                bound_data,
                idempotency_key,
                "compensated",
                executed,
                executed,
            )
            return "compensated"
        except Exception:
            record(
                definition_key,
                bound_data,
                idempotency_key,
                "failed",
                executed,
                executed,
            )
            raise
        record(definition_key, bound_data, idempotency_key, "completed", executed, None)
        return "completed"

    def launch(self) -> None:
        """Запускает DBOS; recovery PENDING-run своей ``app_version`` — здесь."""
        self._dbos.launch()

    def destroy(self) -> None:
        """Останавливает DBOS и освобождает глобальное состояние движка."""
        self._dbos.destroy()

    def definition(self, key: str) -> RunDefinition:
        """Возвращает зарегистрированное определение run по ключу.

        Raises:
            FaultError: ``run.definition_invalid`` — ключ не зарегистрирован.
        """
        definition = self._definitions.get(key)
        if definition is None:
            raise_fault(
                "run.definition_invalid",
                f"определение {key!r} не зарегистрировано в адаптере",
            )
        return definition

    def submit(
        self,
        definition: RunDefinition,
        context: BrainContext,
        *,
        idempotency_key: str,
    ) -> str:
        """Исполняет run durable-воркфлоу DBOS; возвращает ``run_id``.

        ``run_id`` детерминирован из ключа и становится workflow id DBOS:
        дубль с тем же ключом получает сохранённый результат, эффекты
        исполняются ровно один раз (бенчмарк CH-004, сценарий 2.2).

        Raises:
            FaultError: ``run.definition_invalid`` — определение не
                зарегистрировано в адаптере.
        """
        key = self._keys.get(definition)
        if key is None:
            raise_fault(
                "run.definition_invalid",
                "определение не зарегистрировано в адаптере DBOS",
            )
        run_id = run_id_for_key(idempotency_key)
        with self._set_workflow_id(run_id):
            self._workflow(key, context.model_dump(mode="json"), idempotency_key)
        return run_id

    def status(self, run_id: str) -> RunState:
        """Возвращает состояние run по статусу воркфлоу DBOS.

        Воркфлоу с исполненной сагой завершается в DBOS успехом с результатом
        ``"compensated"`` (бенчмарк CH-004, заметка 6) — различаем по
        сохранённому результату.

        Raises:
            FaultError: ``run.unknown_id`` — run с таким id не существует.
        """
        try:
            handle: WorkflowHandle[str] = self._dbos.retrieve_workflow(run_id)
            workflow_status = handle.get_status().status
        except self._nonexistent_error:
            raise_fault("run.unknown_id", f"run {run_id!r} не существует")
        if workflow_status == "SUCCESS":
            result: str = handle.get_result()
            return "compensated" if result == "compensated" else "completed"
        if workflow_status in _FAILED_STATUSES:
            return "failed"
        return "running"

    def wait(self, run_id: str) -> RunState:
        """Блокирующе ждёт терминального состояния run (включая recovery).

        Raises:
            FaultError: ``run.unknown_id`` — run с таким id не существует.
            Exception: исходное исключение run, завершившегося отказом.
        """
        try:
            handle: WorkflowHandle[str] = self._dbos.retrieve_workflow(run_id)
        except self._nonexistent_error:
            raise_fault("run.unknown_id", f"run {run_id!r} не существует")
        result: str = handle.get_result()
        return "compensated" if result == "compensated" else "completed"

    def drain_events(self) -> tuple[BrainEvent, ...]:
        """Отдаёт накопленные события ``run.state_changed`` и очищает буфер.

        Буфер локален процессу: переходы, чекпоинты которых сделаны до
        падения, при recovery не переиздаются (см. докстринг модуля).
        """
        drained = tuple(self._events)
        self._events.clear()
        return drained

    def _record_state(
        self,
        definition_key: str,
        context_data: dict[str, object],
        idempotency_key: str,
        state: RunState,
        executed: int,
        failed_at: int | None,
    ) -> None:
        """Строит снапшот BrainRun, пишет его в store и копит событие."""
        definition = self._definitions[definition_key]
        context = BrainContext.model_validate(context_data)
        run_id = context.run_id
        if run_id is None:
            msg = "контекст run без run_id"
            raise RuntimeError(msg)
        compensated = state == "compensated"

        def state_for(index: int) -> StepState:
            if index == failed_at:
                return "failed"
            if index < executed:
                return "compensated" if compensated else "completed"
            return "pending"

        run = BrainRun(
            run_id=run_id,
            type=definition.type,
            context=context,
            idempotency_key=idempotency_key,
            state=state,
            steps=tuple(
                StepStatus(name=step.name, state=state_for(index))
                for index, step in enumerate(definition.steps)
            ),
        )
        self._run_store.record(TenantScope.from_context(context), run)
        self._events.append(run_state_event(run))
