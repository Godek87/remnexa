"""Тест 3.4 CH-008: историческое вычисление без epoch отвергается (INV-DATA-004).

Ровно один тест на Scenario «Вычисление без epoch отвергается» спек-дельты
enterprise-epoch (привязка — в докстринге). INV-DATA-004: историческое
вычисление пинит версию — оно обязано ссылаться на конкретный epoch; отсутствие
epoch — явный ``epoch.missing``, а не подстановка «сейчас».
"""

from datetime import UTC, datetime

import pytest
from brain_fabric import BrainProvenance, FaultError

from brain_data import EnterpriseEpoch, EpochPosition, require_epoch

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


def test_historical_computation_without_epoch_is_rejected() -> None:
    """Scenario: Вычисление без epoch отвергается (INV-DATA-004).

    WHEN запрошено историческое вычисление без указания epoch — THEN запрос
    отвергается с BrainFault типа ``epoch.missing``.
    """
    with pytest.raises(FaultError) as excinfo:
        require_epoch(None)
    assert excinfo.value.fault.type == "epoch.missing"


def test_require_epoch_returns_epoch_when_present() -> None:
    """Контроль: при наличии epoch гейт пропускает его без отказа.

    Доказывает, что ``epoch.missing`` порождается именно отсутствием epoch, а
    не срабатывает всегда (тест 3.4 не вакуумен).
    """
    epoch = EnterpriseEpoch(
        id="epc_1",
        tenant_id="tenant_a",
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
            source="epoch:epc_1",
            producer="brain-data",
            inputs=("src_pg",),
            created_at=T1,
        ),
    )
    assert require_epoch(epoch) is epoch
