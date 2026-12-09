"""Тесты 3.1 / 3.4 / 3.5 / 3.6 CH-005: сценарии спек-дельты brain-run.

Живые DBOS-сценарии с реальным SIGKILL (3.2 / 3.3) —
``tests/integration/test_run_dbos.py``; здесь семантика порта ``RunEngine``
на эталонном журнальном движке и параметризация одних сценарных тестов по
двум движкам (3.6: смена движка не меняет доменный код).
"""

import getpass
import os
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest

if TYPE_CHECKING:
    from collections.abc import Callable

from brain_fabric import (
    BrainContext,
    FaultError,
    InMemoryRunStore,
    JournalRunEngine,
    PermanentStepError,
    RunDefinition,
    RunEngine,
    RunStep,
    RunType,
    TenantScope,
    create_root_context,
)

DBOS_DSN = os.environ.get(
    "BRAIN_FABRIC_DBOS_DSN",
    f"postgresql://{getpass.getuser()}@localhost:5432/bench",
)

Ledger = list[tuple[str, int, str | None]]


def _context() -> BrainContext:
    return create_root_context(tenant_id="tenant_run", actor="runtime")


def _definition(
    ledger: Ledger,
    *,
    run_type: RunType = "DataRun",
    total_steps: int = 6,
    fail_at: int | None = None,
) -> RunDefinition:
    """Эталонное определение run: эффекты и компенсации пишут в леджер."""

    def make_effect(step: int) -> Callable[[BrainContext], None]:
        def effect(context: BrainContext) -> None:
            if step == fail_at:
                msg = f"шаг {step} отказал перманентно"
                raise PermanentStepError(msg)
            ledger.append(("step", step, context.run_id))

        return effect

    def make_compensation(step: int) -> Callable[[BrainContext], None]:
        def compensate(context: BrainContext) -> None:
            ledger.append(("comp", step, context.run_id))

        return compensate

    return RunDefinition(
        type=run_type,
        steps=tuple(
            RunStep(
                name=f"step_{step}",
                effect=make_effect(step),
                compensate=make_compensation(step),
            )
            for step in range(1, total_steps + 1)
        ),
    )


@pytest.mark.parametrize(
    "run_type",
    [
        # Новый core-тип таксономии v1.3 (Приложение E.2).
        "InferenceRun",
        # AgentRun — валидный optional extension вне core (E.15 п.10).
        "AgentRun",
    ],
)
def test_run_carries_context_and_type(run_type: RunType) -> None:
    """Scenario 3.1: BrainRun несёт тип, полный контекст и явные шаги.

    Тип берётся как из core-таксономии (``InferenceRun``), так и из
    задокументированного расширения (``AgentRun``) — оба валидны.
    """
    ledger: Ledger = []
    store = InMemoryRunStore()
    engine = JournalRunEngine(store=store)
    context = _context()
    definition = _definition(ledger, run_type=run_type, total_steps=2)

    run_id = engine.submit(definition, context, idempotency_key="ingest-1")

    run = store.get(TenantScope.from_context(context), run_id)
    assert run is not None
    assert run.type == run_type
    assert run.context.tenant_id == "tenant_run"
    assert run.context.run_id == run_id
    assert [status.name for status in run.steps] == ["step_1", "step_2"]
    # run_id попадает в BrainContext порождаемых событий (и в эффекты шагов).
    events = engine.drain_events()
    assert events
    assert all(event.type == "run.state_changed" for event in events)
    assert all(event.context.run_id == run_id for event in events)
    assert all(bound_run_id == run_id for _, _, bound_run_id in ledger)


def test_duplicate_input_event_does_not_double_effects() -> None:
    """Scenario 3.4: дубль запуска с тем же идемпотентным ключом — эффекты один раз."""
    ledger: Ledger = []
    engine = JournalRunEngine(store=InMemoryRunStore())
    definition = _definition(ledger)

    first = engine.submit(definition, _context(), idempotency_key="dup-key")
    second = engine.submit(definition, _context(), idempotency_key="dup-key")

    assert first == second
    assert [step for kind, step, _ in ledger if kind == "step"] == [1, 2, 3, 4, 5, 6]
    assert engine.status(first) == "completed"


def test_permanent_failure_compensates_in_reverse() -> None:
    """Scenario 3.5: перманентный отказ шага 5 → компенсации 4→3→2→1, compensated."""
    ledger: Ledger = []
    store = InMemoryRunStore()
    engine = JournalRunEngine(store=store)
    context = _context()
    definition = _definition(ledger, fail_at=5)

    run_id = engine.submit(definition, context, idempotency_key="saga-key")

    assert [step for kind, step, _ in ledger if kind == "step"] == [1, 2, 3, 4]
    assert [step for kind, step, _ in ledger if kind == "comp"] == [4, 3, 2, 1]
    # Run завершается в состоянии compensated, а не зависает.
    assert engine.status(run_id) == "compensated"
    run = store.get(TenantScope.from_context(context), run_id)
    assert run is not None
    assert run.state == "compensated"
    assert [status.state for status in run.steps] == [
        "compensated",
        "compensated",
        "compensated",
        "compensated",
        "failed",
        "pending",
    ]


def test_unknown_run_id_is_a_fault() -> None:
    """Дополнение: статус несуществующего run — структурированный fault."""
    engine = JournalRunEngine(store=InMemoryRunStore())
    with pytest.raises(FaultError) as excinfo:
        engine.status("run_no_such")
    assert excinfo.value.fault.type == "run.unknown_id"


def _dbos_engine(
    definition: RunDefinition,
) -> tuple[RunEngine, Callable[[], None]]:
    """DBOS-движок для 3.6; пропуск без живого PostgreSQL или без dbos."""
    pytest.importorskip("dbos", reason="dbos не установлен — DBOS-часть 3.6 пропущена")
    from brain_fabric import BRAIN_RUNS_SCHEMA_SQL, DbosRunEngine, PostgresRunStore

    try:
        with psycopg.connect(DBOS_DSN, autocommit=True) as conn:
            conn.execute(BRAIN_RUNS_SCHEMA_SQL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — DBOS-часть 3.6 пропущена")
    engine = DbosRunEngine(
        system_database_url=DBOS_DSN,
        definitions={"scenario": definition},
        run_store=PostgresRunStore(DBOS_DSN),
        app_version="brain-fabric-test-3-6",
    )
    engine.launch()

    def cleanup() -> None:
        engine.destroy()
        with psycopg.connect(DBOS_DSN, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS brain_runs")

    return engine, cleanup


@pytest.mark.parametrize(
    "engine_kind",
    ["journal", pytest.param("dbos", marks=pytest.mark.integration)],
)
def test_engine_swap_does_not_change_domain_code(engine_kind: str) -> None:
    """Scenario 3.6: одно доменное определение run — два адаптера движка."""
    ledger: Ledger = []
    # Доменное определение не знает движка: строится до выбора адаптера.
    definition = _definition(ledger, run_type="StorageRun")

    def cleanup() -> None:
        return None

    engine: RunEngine
    if engine_kind == "journal":
        engine = JournalRunEngine(store=InMemoryRunStore())
    else:
        engine, cleanup = _dbos_engine(definition)
    try:
        run_id = engine.submit(
            definition,
            _context(),
            idempotency_key=f"swap-{engine_kind}-{uuid4().hex[:8]}",
        )
        assert engine.status(run_id) == "completed"
        executed = [step for kind, step, _ in ledger if kind == "step"]
        assert executed == [1, 2, 3, 4, 5, 6]
        assert all(bound_run_id == run_id for _, _, bound_run_id in ledger)
        events = engine.drain_events()
        assert all(event.context.run_id == run_id for event in events)
    finally:
        cleanup()
