"""Тест 3.2 CH-010: материализация на прошлый epoch без клона отвергается.

Ровно один тест на Scenario «Материализация на прошлый epoch без клона
отвергается» спек-дельты dataset-materialization (привязка — в докстринге).
Клон-материализатор (CH-009a) не подключён (``clone=None``) — попытка
переиграть историю на ранее созданный epoch отвергается ``BrainFault`` типа
``dataset.epoch_not_current``, и отказ явно называет недостающую способность
(клон-материализатор). Юнит: живой источник не нужен — отказ до какого-либо
чтения.
"""

from datetime import UTC, datetime

import pytest
from brain_fabric import (
    BrainProvenance,
    FaultError,
    InMemoryAuditStore,
    create_root_context,
)

from brain_data import (
    DatasetCatalogService,
    DatasetMaterializer,
    DatasetSelector,
    EnterpriseEpoch,
    EpochPosition,
    InMemoryDatasetCatalogStore,
    SourceManifest,
    SourceRegistry,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


class _FixedClock:
    def now(self) -> datetime:
        return T1


class _StaticSecretStore:
    def get(self, credential_ref: str) -> str:
        return "postgresql://unused"


def _past_epoch(tenant: str) -> EnterpriseEpoch:
    return EnterpriseEpoch(
        id="epc_past_1",
        tenant_id=tenant,
        epoch_class="STRICT",
        window_start=T1,
        window_end=T1,
        positions=(
            EpochPosition(
                source_id="src_pg",
                kind="pg_lsn",
                value="0/16B6C50",
                accuracy="exact",
            ),
        ),
        provenance=BrainProvenance(
            source="epoch:epc_past_1",
            producer="brain-data",
            inputs=("src_pg",),
            created_at=T1,
        ),
    )


class _UnusedReader:
    def read(self, selector: object, secret: str) -> object:  # pragma: no cover
        msg = "чтение не должно происходить: отказ до обращения к источнику"
        raise AssertionError(msg)


class _UnusedWriter:
    def write(self, manifest: object, rows: object) -> object:  # pragma: no cover
        msg = "запись не должна происходить"
        raise AssertionError(msg)


class _UnusedCoordinator:
    def create_epoch(self) -> object:  # pragma: no cover
        msg = "создание epoch не должно происходить"
        raise AssertionError(msg)


def test_materialize_on_past_epoch_rejected_names_clone() -> None:
    """Scenario: Материализация на прошлый epoch без клона отвергается.

    WHEN запрошена материализация на ранее созданный epoch, а клон-источник
    недоступен (brain-storage не подключён) — THEN операция отвергается с
    BrainFault типа ``dataset.epoch_not_current`` — AND отказ явно называет
    недостающую способность (клон-материализатор).
    """
    ctx = create_root_context(tenant_id="tenant_a", actor="data_admin")
    registry = SourceRegistry(
        context=ctx,
        store=_InMemorySourceStoreStub(),
        audit=InMemoryAuditStore(),
        clock=_FixedClock(),
    )
    catalog = DatasetCatalogService(
        context=ctx,
        store=InMemoryDatasetCatalogStore(),
        audit=InMemoryAuditStore(),
        clock=_FixedClock(),
    )
    materializer = DatasetMaterializer(
        registry=registry,
        coordinator=_UnusedCoordinator(),  # type: ignore[arg-type]
        reader=_UnusedReader(),  # type: ignore[arg-type]
        writer=_UnusedWriter(),  # type: ignore[arg-type]
        catalog=catalog,
        secrets=_StaticSecretStore(),
        clock=_FixedClock(),
        clone=None,
    )
    selector = DatasetSelector(source_id="src_pg", table="orders")
    epoch = _past_epoch("tenant_a")

    with pytest.raises(FaultError) as excinfo:
        materializer.materialize_at(selector, epoch)

    assert excinfo.value.fault.type == "dataset.epoch_not_current"
    assert "clone-materializer" in excinfo.value.fault.message
    assert "CH-009a" in excinfo.value.fault.message


class _InMemorySourceStoreStub:
    """Минимальный source-стор: тест не регистрирует источник (отказ раньше)."""

    def save(
        self, scope: object, manifest: SourceManifest
    ) -> SourceManifest:  # pragma: no cover
        return manifest

    def get(
        self, scope: object, source_id: str
    ) -> SourceManifest | None:  # pragma: no cover
        return None

    def query(self, scope: object) -> list[SourceManifest]:  # pragma: no cover
        return []
