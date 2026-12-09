"""Тест 3.2 CH-008: недоступная позиция даёт BEST_EFFORT с перечнем пропусков.

Ровно один тест на Scenario «Недоступная позиция даёт BEST_EFFORT с перечнем
пропусков» спек-дельты enterprise-epoch (привязка — в докстринге). Координатор
собирает позиции двух источников; поставщик одного *падает* — его позиция
записывается как ``missing``, epoch создаётся с классом ``BEST_EFFORT``, а
перечень пропусков (``imprecise``) виден в манифесте без дополнительных запросов
(ADR-0005: молчаливой деградации не существует). Живой инфраструктуры тест не
требует — оба поставщика фейковые.

Контрольные тесты fix-раунда 1: зависший провайдер не вешает ``create_epoch``
(возврат за ~таймаут, позиция ``missing``); пустой скоуп → типизированный
``epoch.missing``, а не сырой ``ValidationError``. Fix-раунд 2: скоуп epoch —
единый источник истины из реестра (``SourceRegistry.scope``), не аргумент.
"""

import time
from datetime import UTC, datetime
from itertools import count

import pytest
from brain_fabric import (
    BrainProvenance,
    FaultError,
    InMemoryAuditStore,
    TenantScope,
    create_root_context,
)

from brain_data import (
    EpochCoordinator,
    EpochKind,
    EpochPosition,
    InMemoryEpochStore,
    InMemorySourceStore,
    SourceManifest,
    SourceRegistry,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


class _StepClock:
    """Часы, выдающие возрастающие моменты — окно среза становится наблюдаемым."""

    def __init__(self, start: datetime) -> None:
        self._start = start
        self._ticks = count()

    def now(self) -> datetime:
        from datetime import timedelta

        return self._start + timedelta(seconds=next(self._ticks))


class _StaticSecretStore:
    def get(self, credential_ref: str) -> str:
        return f"secret:{credential_ref}"


class _OkProvider:
    """Поставщик, снимающий точную позицию (источник доступен)."""

    @property
    def kind(self) -> EpochKind:
        return "mysql_binlog"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        return EpochPosition(
            source_id=manifest.source_id,
            kind="mysql_binlog",
            value="binlog.000042:1234",
            accuracy="exact",
        )


class _FailingProvider:
    """Поставщик, чей источник недоступен — снятие поднимает ошибку."""

    @property
    def kind(self) -> EpochKind:
        return "pg_lsn"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        msg = "источник недоступен"
        raise ConnectionError(msg)


def _manifest(source_id: str, kind: str) -> SourceManifest:
    return SourceManifest(
        source_id=source_id,
        tenant_id="tenant_be",
        kind=kind,  # type: ignore[arg-type]
        mode="READ_ONLY",
        credential_ref=f"{source_id}_ref",
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T1,
        ),
    )


def test_unavailable_position_yields_best_effort_with_missing_listed() -> None:
    """Scenario: Недоступная позиция даёт BEST_EFFORT с перечнем пропусков.

    WHEN при создании epoch позиция одного источника недоступна — THEN epoch
    создаётся с классом ``BEST_EFFORT`` — AND манифест перечисляет недоступную
    позицию как ``missing`` — AND класс и перечень видны потребителю без
    дополнительных запросов.
    """
    ctx = create_root_context(tenant_id="tenant_be", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest("src_pg", "postgresql"))
    registry.register(_manifest("src_mysql", "mysql"))

    store = InMemoryEpochStore()
    coordinator = EpochCoordinator(
        registry=registry,
        providers={
            "postgresql": _FailingProvider(),  # источник PG недоступен
            "mysql": _OkProvider(),  # источник MySQL доступен
        },
        secrets=_StaticSecretStore(),
        store=store,
        clock=_StepClock(T1),
        per_source_timeout_seconds=5.0,
    )

    epoch = coordinator.create_epoch()

    # Класс виден в манифесте без доп. запросов.
    assert epoch.epoch_class == "BEST_EFFORT"

    # Обе позиции присутствуют; недоступная — как missing без значения.
    by_source = {p.source_id: p for p in epoch.positions}
    assert set(by_source) == {"src_pg", "src_mysql"}
    assert by_source["src_pg"].accuracy == "missing"
    assert by_source["src_pg"].value is None
    assert by_source["src_pg"].kind == "pg_lsn"
    assert by_source["src_mysql"].accuracy == "exact"
    assert by_source["src_mysql"].value == "binlog.000042:1234"

    # Перечень пропусков виден свойством манифеста (без доп. запросов).
    assert [p.source_id for p in epoch.imprecise] == ["src_pg"]

    # Epoch сохранён и цел (недоступный источник его не заблокировал).
    stored = store.read(TenantScope.for_tenant("tenant_be"))
    assert [e.id for e in stored] == [epoch.id]


def test_all_positions_exact_yields_strict() -> None:
    """Контроль: все позиции точны → класс ``STRICT`` (тест 3.2 не вакуумен).

    Доказывает, что ``BEST_EFFORT`` порождается именно недоступностью, а не
    возникает всегда.
    """
    ctx = create_root_context(tenant_id="tenant_be", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest("src_mysql", "mysql"))

    coordinator = EpochCoordinator(
        registry=registry,
        providers={"mysql": _OkProvider()},
        secrets=_StaticSecretStore(),
        store=InMemoryEpochStore(),
        clock=_StepClock(T1),
        per_source_timeout_seconds=5.0,
    )
    epoch = coordinator.create_epoch()
    assert epoch.epoch_class == "STRICT"
    assert epoch.imprecise == ()


class _HangingProvider:
    """Поставщик, чей вызов зависает дольше таймаута координатора."""

    def __init__(self, sleep_seconds: float) -> None:
        self._sleep_seconds = sleep_seconds

    @property
    def kind(self) -> EpochKind:
        return "pg_lsn"

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        time.sleep(self._sleep_seconds)
        return EpochPosition(
            source_id=manifest.source_id,
            kind="pg_lsn",
            value="0/1",
            accuracy="lower_bound",
        )


def test_hung_provider_yields_missing_within_timeout() -> None:
    """Контроль (fix-раунд 1): зависший провайдер не вешает ``create_epoch``.

    Провайдер спит дольше таймаута → ``create_epoch`` возвращается за ~таймаут
    (не ждёт возврата блокирующего вызова: явное управление executor'ом,
    ``shutdown(wait=False, cancel_futures=True)``), позиция — ``missing``.
    Зависший поток провайдера может пережить ``create_epoch``, но не блокирует
    его — граница гарантии зафиксирована в докстринге координатора.
    """
    ctx = create_root_context(tenant_id="tenant_be", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest("src_pg", "postgresql"))

    coordinator = EpochCoordinator(
        registry=registry,
        providers={"postgresql": _HangingProvider(sleep_seconds=1.5)},
        secrets=_StaticSecretStore(),
        store=InMemoryEpochStore(),
        clock=_StepClock(T1),
        per_source_timeout_seconds=0.2,
    )

    started = time.monotonic()
    epoch = coordinator.create_epoch()
    elapsed = time.monotonic() - started

    # Вернулся за ~таймаут, а не за время сна провайдера (1.5s).
    assert elapsed < 1.0

    # Просроченный источник — missing; epoch создан, не заблокирован.
    assert epoch.epoch_class == "BEST_EFFORT"
    (position,) = epoch.positions
    assert position.accuracy == "missing"
    assert position.value is None
    assert position.kind == "pg_lsn"


def test_empty_scope_is_rejected_with_epoch_missing() -> None:
    """Контроль (fix-раунд 1): пустой скоуп → типизированный ``epoch.missing``.

    Нет зарегистрированных источников — epoch не из чего создать: отказ до
    конструирования модели (не сырой ``ValidationError`` pydantic).
    """
    ctx = create_root_context(tenant_id="tenant_be", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    coordinator = EpochCoordinator(
        registry=registry,
        providers={},
        secrets=_StaticSecretStore(),
        store=InMemoryEpochStore(),
        clock=_StepClock(T1),
        per_source_timeout_seconds=5.0,
    )
    with pytest.raises(FaultError) as excinfo:
        coordinator.create_epoch()
    assert excinfo.value.fault.type == "epoch.missing"


def test_epoch_tenant_derived_from_registry_scope() -> None:
    """Контроль (fix-раунд 2): скоуп epoch — единый источник истины из реестра.

    ``create_epoch`` не принимает скоуп аргументом: ``tenant_id`` epoch и скоуп
    сохранения выводятся из скоупа реестра (``SourceRegistry.scope``) — позиции
    арендатора A не могут быть сохранены как epoch арендатора B по построению.
    Epoch виден только в скоупе арендатора реестра; чужой скоуп его не видит.
    """
    ctx = create_root_context(tenant_id="tenant_be", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )
    registry.register(_manifest("src_mysql", "mysql"))

    store = InMemoryEpochStore()
    coordinator = EpochCoordinator(
        registry=registry,
        providers={"mysql": _OkProvider()},
        secrets=_StaticSecretStore(),
        store=store,
        clock=_StepClock(T1),
        per_source_timeout_seconds=5.0,
    )
    epoch = coordinator.create_epoch()

    # Арендатор epoch — арендатор реестра, не внешний аргумент.
    assert epoch.tenant_id == registry.scope.tenant_id == "tenant_be"

    # Сохранён в скоупе реестра; чужому арендатору неотличим от отсутствия.
    assert [e.id for e in store.read(registry.scope)] == [epoch.id]
    assert store.read(TenantScope.for_tenant("tenant_other")) == []
