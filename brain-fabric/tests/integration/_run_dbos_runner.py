"""Раннер живых DBOS-сценариев CH-005: исполнитель BrainRun subprocess'ом.

Запускается тестами ``test_run_dbos.py`` тем же интерпретатором::

    python tests/integration/_run_dbos_runner.py run --run-key K [--slow-step N]
    python tests/integration/_run_dbos_runner.py resume --run-key K

Эффект каждого шага — INSERT в таблицу ``brain_run_probe`` (таблица тестов,
не DBOS); вердикты строит тест по probe-леджеру. «Медленный» шаг спит ДО
своего эффекта — это детерминированное окно для внешнего SIGKILL, когда
предыдущий шаг уже зачекпоинчен (гонка из бенчмарка CH-004, сюрприз 1).

Режим ``resume`` не исполняет run заново: ``DBOS.launch()`` внутри
``DbosRunEngine.launch()`` сам находит PENDING-run своей ``app_version``
и перезапускает его; раннер только ждёт терминального состояния и печатает
его в stdout.
"""

import argparse
import os
import time
from typing import TYPE_CHECKING

import psycopg

if TYPE_CHECKING:
    from collections.abc import Callable

from brain_fabric import (
    BrainContext,
    DbosRunEngine,
    PostgresRunStore,
    RunDefinition,
    RunStep,
    create_root_context,
    run_id_for_key,
)

DSN_ENV_VAR = "BRAIN_FABRIC_DBOS_DSN"
APP_VERSION = "brain-fabric-run-dbos-v1"
DEFINITION_KEY = "probe"
TOTAL_STEPS = 6

PROBE_DDL = """\
CREATE TABLE IF NOT EXISTS brain_run_probe (
    id bigserial PRIMARY KEY,
    run_id text NOT NULL,
    step integer NOT NULL,
    kind text NOT NULL DEFAULT 'step',
    ts timestamptz NOT NULL DEFAULT now()
)"""


def _dsn() -> str:
    """DSN базы из окружения.

    Raises:
        RuntimeError: переменная окружения не установлена.
    """
    dsn = os.environ.get(DSN_ENV_VAR)
    if not dsn:
        msg = f"переменная {DSN_ENV_VAR} не установлена"
        raise RuntimeError(msg)
    return dsn


def _probe_definition(slow_step: int | None, slow_seconds: float) -> RunDefinition:
    """Определение 6-шагового StorageRun: эффекты пишут в brain_run_probe."""

    def make_effect(step: int) -> Callable[[BrainContext], None]:
        def effect(context: BrainContext) -> None:
            if step == slow_step:
                time.sleep(slow_seconds)  # сон ДО эффекта: окно для SIGKILL
            with psycopg.connect(_dsn()) as conn:
                conn.execute(
                    "INSERT INTO brain_run_probe (run_id, step) VALUES (%s, %s)",
                    (context.run_id, step),
                )

        return effect

    return RunDefinition(
        type="StorageRun",
        steps=tuple(
            RunStep(name=f"step_{step}", effect=make_effect(step))
            for step in range(1, TOTAL_STEPS + 1)
        ),
    )


def _make_engine(slow_step: int | None, slow_seconds: float) -> DbosRunEngine:
    """Строит движок с зарегистрированным probe-определением и запускает его."""
    dsn = _dsn()
    with psycopg.connect(dsn) as conn:
        conn.execute(PROBE_DDL)
    engine = DbosRunEngine(
        system_database_url=dsn,
        definitions={DEFINITION_KEY: _probe_definition(slow_step, slow_seconds)},
        run_store=PostgresRunStore(dsn),
        app_version=APP_VERSION,
    )
    engine.launch()
    return engine


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    """Разбирает CLI-аргументы раннера."""
    parser = argparse.ArgumentParser(prog="run_dbos_runner", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="исполнить BrainRun")
    run.add_argument("--run-key", required=True)
    run.add_argument("--slow-step", type=int, default=None)
    run.add_argument("--slow-seconds", type=float, default=8.0)

    resume = commands.add_parser("resume", help="дождаться recovery run")
    resume.add_argument("--run-key", required=True)
    resume.add_argument("--slow-step", type=int, default=None)
    resume.add_argument("--slow-seconds", type=float, default=8.0)

    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Точка входа раннера: печатает терминальное состояние run в stdout."""
    args = _parse_args(argv)
    engine = _make_engine(args.slow_step, args.slow_seconds)
    try:
        if args.command == "run":
            context = create_root_context(tenant_id="tenant_run", actor="dbos-runner")
            definition = engine.definition(DEFINITION_KEY)
            run_id = engine.submit(definition, context, idempotency_key=args.run_key)
            print(f"{run_id} {engine.status(run_id)}")
        else:
            run_id = run_id_for_key(args.run_key)
            print(f"{run_id} {engine.wait(run_id)}")
    finally:
        engine.destroy()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
