"""Тест 3.5 CH-008: «вчера 14:00» разрешается в ближайший epoch ≤ T.

Ровно один тест на Scenario «"Вчера 14:00" разрешается в конкретный epoch»
спек-дельты enterprise-epoch (привязка — в докстринге). ``resolve_epoch``
возвращает ближайший epoch с моментом создания не позже указанного T; момент
раньше первого epoch — явное «нет» (``None``), а не подмена ближайшим будущим.
Скоуп разрешения выводится из реестра координатора (fix-раунд 2: единый
источник истины скоупа). Живой инфраструктуры тест не требует.
"""

from datetime import UTC, datetime

from brain_fabric import (
    BrainProvenance,
    InMemoryAuditStore,
    TenantScope,
    create_root_context,
)

from brain_data import (
    EnterpriseEpoch,
    EpochCoordinator,
    EpochPosition,
    InMemoryEpochStore,
    InMemorySourceStore,
    SourceRegistry,
)


class _FixedClock:
    def __init__(self, moment: datetime) -> None:
        self._moment = moment

    def now(self) -> datetime:
        return self._moment


def _epoch(epoch_id: str, created_at: datetime) -> EnterpriseEpoch:
    return EnterpriseEpoch(
        id=epoch_id,
        tenant_id="tenant_r",
        epoch_class="STRICT",
        window_start=created_at,
        window_end=created_at,
        positions=(
            EpochPosition(
                source_id="src_pg",
                kind="pg_lsn",
                value="0/16B6C50",
                accuracy="exact",
            ),
        ),
        provenance=BrainProvenance(
            source=f"epoch:{epoch_id}",
            producer="brain-data",
            inputs=("src_pg",),
            created_at=created_at,
        ),
    )


def _coordinator(store: InMemoryEpochStore) -> EpochCoordinator:
    # resolve_epoch читает store в скоупе реестра — прочие порты не задействованы.
    clock = _FixedClock(datetime(2026, 9, 1, tzinfo=UTC))
    registry = SourceRegistry(
        context=create_root_context(tenant_id="tenant_r", actor="data_admin"),
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=clock,
    )
    return EpochCoordinator(
        registry=registry,
        providers={},
        secrets=None,  # type: ignore[arg-type]
        store=store,
        clock=clock,
        per_source_timeout_seconds=5.0,
    )


def test_temporal_intent_resolves_to_nearest_epoch_at_or_before() -> None:
    """Scenario: «Вчера 14:00» разрешается в конкретный epoch.

    WHEN запрошено разрешение момента T, и существуют epoch до и после T — THEN
    возвращается ближайший epoch с временем создания ≤ T — AND для момента
    раньше первого epoch возвращается явное «нет epoch», а не более поздний.
    """
    scope = TenantScope.for_tenant("tenant_r")
    store = InMemoryEpochStore()
    early = datetime(2026, 8, 31, 10, 0, 0, tzinfo=UTC)
    noon = datetime(2026, 8, 31, 14, 0, 0, tzinfo=UTC)  # «вчера 14:00»
    late = datetime(2026, 9, 1, 9, 0, 0, tzinfo=UTC)
    store.append(scope, _epoch("epc_early", early))
    store.append(scope, _epoch("epc_late", late))

    coordinator = _coordinator(store)

    # Момент T между двумя epoch → ближайший ≤ T (более ранний, не будущий).
    resolved = coordinator.resolve_epoch(noon)
    assert resolved is not None
    assert resolved.id == "epc_early"

    # Ровно на моменте создания epoch → этот epoch (граница включена).
    assert coordinator.resolve_epoch(early) is not None
    assert coordinator.resolve_epoch(early).id == "epc_early"  # type: ignore[union-attr]

    # Момент раньше первого epoch → явное «нет», а не более поздний.
    before_first = datetime(2026, 8, 31, 9, 0, 0, tzinfo=UTC)
    assert coordinator.resolve_epoch(before_first) is None
