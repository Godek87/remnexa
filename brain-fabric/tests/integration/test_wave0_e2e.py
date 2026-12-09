"""Скелетный e2e-тест выхода из волны 0 (CH-006, задача 5.1).

Один сквозной сценарий склеивает все контракты волны 0 живьём — контекст,
событие, транспорт, аудит, run durability::

    create_root_context → new_event                     (полный контекст)
        → runtime A: serialize_envelope / context_to_headers
        → сетевой хоп (голые байты + заголовки)
        → runtime B: deserialize_envelope + BoundaryValidator
                     + context_from_headers             (причинная цепочка цела)
        → PostgresAuditStore.append                     (живой append-only аудит)
        → DbosRunEngine subprocess'ом → SIGKILL → recovery (durable BrainRun)

Фиктивные runtime — минимальные функции в самом тесте; продуктовый код не
трогается. Durable-часть переиспользует раннер ``_run_dbos_runner.py`` (CH-005)
ДОСЛОВНО по образцу ``test_run_dbos.py``: реальный subprocess, реальный
``SIGKILL``, вердикт по probe-леджеру и ``brain_runs``.

Требует живой PostgreSQL и установленный dbos:

* аудит — БД ``fabric`` (роль ``brain_app``, паттерн ``test_audit_postgres.py``);
* run durability — БД ``bench`` (паттерн ``test_run_dbos.py``).

Без доступной БД или dbos тесты пропускаются; свои таблицы удаляются после.
"""

import getpass
import os
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
import pytest

from brain_fabric import (
    AuditRecord,
    BoundaryValidator,
    BrainContext,
    BrainEvent,
    BrainProvenance,
    EventTypeRegistry,
    PostgresAuditStore,
    PostgresRunStore,
    TenantScope,
    context_from_headers,
    context_to_headers,
    create_root_context,
    deserialize_envelope,
    new_event,
    run_id_for_key,
    serialize_envelope,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

# Аудит живёт в БД fabric (роль приложения без UPDATE/DELETE) — как в CH-003.
AUDIT_ADMIN_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
AUDIT_APP_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)
# Run durability живёт в БД bench (system database DBOS) — как в CH-005.
DBOS_DSN = os.environ.get(
    "BRAIN_FABRIC_DBOS_DSN",
    f"postgresql://{getpass.getuser()}@localhost:5432/bench",
)
RUNNER = Path(__file__).resolve().parent / "_run_dbos_runner.py"

# Тип события волны 0, известный границе runtime B.
EVENT_TYPE = "order.placed"
EVENT_VERSION = 1

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def wave0_db() -> Iterator[tuple[str, str]]:
    """Готовит обе БД (аудит fabric + run bench); отдаёт (audit_app, dbos)."""
    pytest.importorskip("dbos", reason="dbos не установлен — e2e-тест волны 0 пропущен")
    from _run_dbos_runner import PROBE_DDL

    from brain_fabric import BRAIN_RUNS_SCHEMA_SQL
    from brain_fabric.infrastructure.postgres_audit import AUDIT_SCHEMA_SQL

    try:
        with psycopg.connect(AUDIT_ADMIN_DSN, autocommit=True) as conn:
            conn.execute(AUDIT_SCHEMA_SQL)
        with psycopg.connect(DBOS_DSN, autocommit=True) as conn:
            conn.execute(BRAIN_RUNS_SCHEMA_SQL)
            conn.execute(PROBE_DDL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — e2e-тест волны 0 пропущен")
    yield AUDIT_APP_DSN, DBOS_DSN
    with psycopg.connect(AUDIT_ADMIN_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS audit_records")
        conn.execute("DROP FUNCTION IF EXISTS audit_records_immutable_guard()")
    with psycopg.connect(DBOS_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS brain_run_probe")
        conn.execute("DROP TABLE IF EXISTS brain_runs")


# --- Runtime A: происхождение и отправка события через сетевую границу ------


def _origin_event(tenant: str) -> BrainEvent:
    """Runtime A: событие с полным BrainContext и BrainProvenance."""
    correlation_id = f"corr_{uuid4().hex}"
    context = create_root_context(
        tenant_id=tenant,
        actor="svc_orders",
        organization_id="org_acme",
        domain_id="sales",
        correlation_id=correlation_id,
    )
    now = datetime.now(UTC)
    return new_event(
        context=context,
        type=EVENT_TYPE,
        version=EVENT_VERSION,
        subject_type="order",
        subject_id="o-1001",
        payload={"amount": 42, "currency": "EUR"},
        provenance=BrainProvenance(
            source="edge:orders-api",
            producer="runtime_a",
            created_at=now,
        ),
        occurred_at=now,
        observed_at=now,
    )


def _emit(event: BrainEvent) -> tuple[bytes, dict[str, str]]:
    """Runtime A: сериализует событие в wire-байты и транспортные заголовки."""
    return serialize_envelope(event), context_to_headers(event.context)


# --- Runtime B: приём, валидация на границе, восстановление контекста -------


def _receive(
    wire: bytes, headers: Mapping[str, str], validator: BoundaryValidator
) -> tuple[BrainEvent, BrainContext]:
    """Runtime B: десериализует, валидирует границу, восстанавливает контекст.

    Возвращает валидированное событие и контекст, восстановленный из
    транспортных заголовков независимо от тела — оба должны совпасть.
    """
    raw = deserialize_envelope(wire)
    event = validator.validate_event(raw.model_dump(mode="json"))
    header_context = context_from_headers(headers)
    return event, header_context


def _audit_reception(dsn: str, event: BrainEvent) -> AuditRecord:
    """Runtime B: фиксирует приём события в живом append-only аудите."""
    store = PostgresAuditStore(dsn)
    scope = TenantScope.from_context(event.context)
    record = AuditRecord(
        id=f"aud_{uuid4().hex}",
        context=event.context,
        actor=event.context.actor,
        object_type=event.type,
        object_id=event.subject.id,
        before=None,
        after={
            "received_by": "runtime_b",
            "correlation_id": event.context.correlation_id,
        },
        result="success",
        recorded_at=datetime.now(UTC),
    )
    return store.append(scope, record)


# --- Durable BrainRun subprocess'ом (паттерн test_run_dbos.py) --------------


def _spawn(*args: str) -> subprocess.Popen[bytes]:
    """Запускает раннер CH-005 отдельным процессом с DSN базы run."""
    env = {**os.environ, "BRAIN_FABRIC_DBOS_DSN": DBOS_DSN}
    command = [sys.executable, str(RUNNER), *args]
    return subprocess.Popen(  # noqa: S603 -- доверенная команда: наш раннер, sys.executable
        command,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _kill(process: subprocess.Popen[bytes]) -> None:
    """Реально убивает процесс SIGKILL и ждёт его завершения."""
    os.kill(process.pid, signal.SIGKILL)
    process.wait(timeout=10.0)


def _wait_exit(process: subprocess.Popen[bytes], *, timeout: float) -> str:
    """Дожидается штатного завершения раннера и возвращает его stdout.

    Raises:
        RuntimeError: раннер завершился ненулевым кодом.
    """
    stdout, stderr = process.communicate(timeout=timeout)
    if process.returncode != 0:
        tail = stderr.decode(errors="replace")[-2000:]
        msg = f"раннер завершился с кодом {process.returncode}: {tail}"
        raise RuntimeError(msg)
    return stdout.decode()


def _probe_steps(run_id: str) -> list[int]:
    """Читает исполненные шаги run из probe-леджера в порядке исполнения."""
    with psycopg.connect(DBOS_DSN) as conn:
        rows = conn.execute(
            "SELECT step FROM brain_run_probe"
            " WHERE run_id = %s AND kind = 'step' ORDER BY id",
            (run_id,),
        ).fetchall()
    return [row[0] for row in rows]


def _wait_for_step(run_id: str, step: int, *, timeout: float = 45.0) -> None:
    """Ждёт появления шага в probe-леджере.

    Raises:
        TimeoutError: шаг не появился за отведённое время.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if step in _probe_steps(run_id):
            return
        time.sleep(0.05)
    msg = f"шаг {step} run {run_id} не появился за {timeout}s"
    raise TimeoutError(msg)


def _spawn_run_kill_resume(run_key: str, *, kill_after_step: int) -> tuple[str, str]:
    """Порождает run из ключа события, убивает SIGKILL, поднимает; (run_id, state).

    Раннер CH-005 порождает 6-шаговый BrainRun; SIGKILL приходит, когда шаг
    ``kill_after_step`` уже зачекпоинчен, а следующий («медленный») спит до
    своего эффекта — детерминированное окно (бенчмарк CH-004, сюрприз 1).
    """
    process = _spawn(
        "run",
        "--run-key",
        run_key,
        "--slow-step",
        str(kill_after_step + 1),
        "--slow-seconds",
        "8.0",
    )
    run_id = run_id_for_key(run_key)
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


def test_wave0_event_flows_through_two_runtimes_audit_and_durable_run(
    wave0_db: tuple[str, str],
) -> None:
    """Задача 5.1: событие с полным контекстом → 2 runtime → аудит → durable run.

    Один сквозной путь волны 0: событие рождается в runtime A с полным
    контекстом, пересекает сетевую границу транспортным envelope/заголовками,
    runtime B валидирует его на границе и восстанавливает контекст без потери
    причинной цепочки (correlation/causation через хоп), фиксирует приём в
    живом append-only аудите PostgreSQL и порождает BrainRun через DBOS,
    который переживает SIGKILL процесса и доходит до конца.
    """
    audit_dsn, _ = wave0_db
    tenant = f"tenant_wave0_{uuid4().hex[:8]}"

    # 1. Runtime A: событие с полным контекстом и провенансом.
    event = _origin_event(tenant)
    assert event.context.causation_id is None  # корень причинной цепочки
    assert event.context.correlation_id is not None

    # 2. Сетевой хоп: голые байты + транспортные заголовки.
    wire, headers = _emit(event)

    # 2b. Runtime B: граница + восстановление контекста; причинная цепочка цела.
    registry = EventTypeRegistry()
    registry.register(EVENT_TYPE, version=EVENT_VERSION)
    received, header_context = _receive(wire, headers, BoundaryValidator(registry))
    assert received.id == event.id
    assert received.context == event.context  # ни одно поле не потеряно
    assert header_context == event.context  # заголовки восстанавливают тот же контекст
    assert received.context.correlation_id == event.context.correlation_id
    assert received.context.trace_id == event.context.trace_id

    # 3. Приём фиксируется в живом append-only аудите PostgreSQL.
    stored = _audit_reception(audit_dsn, received)
    scope = TenantScope.for_tenant(tenant)
    persisted = PostgresAuditStore(audit_dsn).read(scope)
    assert any(
        r.id == stored.id
        and r.result == "success"
        and r.object_id == "o-1001"
        and r.context.correlation_id == event.context.correlation_id
        for r in persisted
    )

    # 4. Событие порождает BrainRun, восстанавливаемый после SIGKILL.
    #    Ключ run выведен из причинной цепочки события (correlation_id) —
    #    идемпотентность связывает хоп и durable-операцию.
    run_key = f"wave0-{event.context.correlation_id}"
    run_id, state = _spawn_run_kill_resume(run_key, kill_after_step=3)
    assert run_id == run_id_for_key(run_key)
    assert state == "completed"
    assert _probe_steps(run_id) == [1, 2, 3, 4, 5, 6]

    # Состояние run durable и читается по тому же run_id из brain_runs.
    run = PostgresRunStore(DBOS_DSN).get(TenantScope.for_tenant("tenant_run"), run_id)
    assert run is not None
    assert run.run_id == run_id
    assert run.state == "completed"
