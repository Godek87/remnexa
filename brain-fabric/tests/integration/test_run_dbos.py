"""Живые сценарии 3.2 / 3.3 CH-005 на реальном DBOS (subprocess + SIGKILL).

Каждый тест запускает настоящий процесс-исполнитель
(``tests/integration/_run_dbos_runner.py``), реально убивает его ``SIGKILL``
и выносит вердикт по леджеру эффектов ``brain_run_probe`` в PostgreSQL —
паттерн оркестратора бенчмарка CH-004. Требуют живой PostgreSQL (БД bench)
и установленный dbos; без них пропускаются. После тестов свои таблицы
удаляются; схему ``dbos`` можно оставить.
"""

import getpass
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest

if TYPE_CHECKING:
    from collections.abc import Iterator

DSN = os.environ.get(
    "BRAIN_FABRIC_DBOS_DSN",
    f"postgresql://{getpass.getuser()}@localhost:5432/bench",
)
RUNNER = Path(__file__).resolve().parent / "_run_dbos_runner.py"

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def dbos_db() -> Iterator[str]:
    pytest.importorskip(
        "dbos", reason="dbos не установлен — живые DBOS-тесты пропущены"
    )
    from _run_dbos_runner import PROBE_DDL

    from brain_fabric import BRAIN_RUNS_SCHEMA_SQL

    try:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(BRAIN_RUNS_SCHEMA_SQL)
            conn.execute(PROBE_DDL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — живые DBOS-тесты пропущены")
    yield DSN
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS brain_run_probe")
        conn.execute("DROP TABLE IF EXISTS brain_runs")


def _spawn(*args: str) -> subprocess.Popen[bytes]:
    env = {**os.environ, "BRAIN_FABRIC_DBOS_DSN": DSN}
    command = [sys.executable, str(RUNNER), *args]
    return subprocess.Popen(  # noqa: S603 -- доверенная команда: наш раннер, sys.executable
        command,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _kill(process: subprocess.Popen[bytes]) -> None:
    os.kill(process.pid, signal.SIGKILL)
    process.wait(timeout=10.0)


def _wait_exit(process: subprocess.Popen[bytes], *, timeout: float) -> str:
    stdout, stderr = process.communicate(timeout=timeout)
    if process.returncode != 0:
        tail = stderr.decode(errors="replace")[-2000:]
        msg = f"раннер завершился с кодом {process.returncode}: {tail}"
        raise RuntimeError(msg)
    return stdout.decode()


def _probe_steps(run_id: str) -> list[int]:
    with psycopg.connect(DSN) as conn:
        rows = conn.execute(
            "SELECT step FROM brain_run_probe"
            " WHERE run_id = %s AND kind = 'step' ORDER BY id",
            (run_id,),
        ).fetchall()
    return [row[0] for row in rows]


def _wait_for_step(run_id: str, step: int, *, timeout: float = 45.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if step in _probe_steps(run_id):
            return
        time.sleep(0.05)
    msg = f"шаг {step} run {run_id} не появился за {timeout}s"
    raise TimeoutError(msg)


def _kill_and_resume(run_key: str, *, kill_after_step: int) -> tuple[str, str]:
    """SIGKILL после шага N (шаг N+1 «медленный»), рестарт; (run_id, state)."""
    process = _spawn(
        "run",
        "--run-key",
        run_key,
        "--slow-step",
        str(kill_after_step + 1),
        "--slow-seconds",
        "8.0",
    )
    run_id = f"run_{run_key}"
    try:
        _wait_for_step(run_id, kill_after_step)
        time.sleep(1.5)  # шаг N зачекпоинчен; следующий шаг спит до эффекта
    finally:
        _kill(process)
    resumed = _spawn("resume", "--run-key", run_key)
    stdout = _wait_exit(resumed, timeout=90.0)
    printed_run_id, state = stdout.split()
    assert printed_run_id == run_id
    return run_id, state


def test_kill_after_step_4_resumes_from_step_5(dbos_db: str) -> None:
    """Scenario 3.2: SIGKILL после шага 4 из 6 → завершает 5–6, без повторов 1–4."""
    run_id, state = _kill_and_resume(f"kill-{uuid4().hex[:8]}", kill_after_step=4)
    assert state == "completed"
    assert _probe_steps(run_id) == [1, 2, 3, 4, 5, 6]


def test_run_survives_process_restart(dbos_db: str) -> None:
    """Scenario 3.3: рестарт процесса — run доходит до конца, статус по run_id."""
    from brain_fabric import PostgresRunStore, TenantScope

    run_id, state = _kill_and_resume(f"restart-{uuid4().hex[:8]}", kill_after_step=2)
    assert state == "completed"
    # Состояние run читается с тем же run_id — из brain_runs со скоупом.
    store = PostgresRunStore(dbos_db)
    run = store.get(TenantScope.for_tenant("tenant_run"), run_id)
    assert run is not None
    assert run.run_id == run_id
    assert run.state == "completed"
