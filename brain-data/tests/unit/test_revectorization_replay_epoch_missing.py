"""Тест 6.10 CH-015: реплей без указанного epoch отвергается.

Привязка — Scenario «Реплей без указанного epoch отвергается» (Req
«Историческая ревекторизация — отдельная реплей-версия», spec.md CH-015).
INV-DATA-004: историческое вычисление обязано ссылаться на конкретный epoch —
«сейчас» молча не подставляется; ни одна реплей-версия не регистрируется.
"""

from __future__ import annotations

import pytest
from _revectorization_fixtures import (
    COLLECTION,
    MODEL_ID,
    SOURCE_ID,
    STRATEGY,
    build_harness,
    make_epoch,
    make_request,
)
from brain_fabric import FaultError

from brain_data import DatasetSelector, ProjectionSpec


def test_replay_without_resolvable_epoch_is_rejected() -> None:
    """Scenario: реплей без указанного epoch отвергается.

    WHEN запрошена историческая ревекторизация без разрешимого epoch (ни
    ``as_of``, ни зафиксированный epoch T) — THEN операция отвергается с
    ``BrainFault`` (``epoch.missing`` / ``revectorization.replay_epoch_missing``)
    — «сейчас» молча не подставляется (INV-DATA-004) — AND ни одна
    реплей-версия не регистрируется.
    """
    harness = build_harness()
    selector = DatasetSelector(source_id=SOURCE_ID, table="orders")
    spec = ProjectionSpec(
        dataset_id="ds_epoch_t",
        projection_type="vector",
        parameters={"projection_id": f"{COLLECTION}_replay", "strategy": STRATEGY},
    )

    # Запрос без epoch_id → revectorization.replay_epoch_missing.
    with pytest.raises(FaultError) as no_epoch_id:
        harness.service.replay(
            selector=selector,
            spec=spec,
            epoch=make_epoch("epc_T"),
            epoch_model_id=MODEL_ID,
            request=make_request("historical_replay_requested"),
            context=harness.context,
        )
    assert no_epoch_id.value.fault.type == "revectorization.replay_epoch_missing"

    # Запрос с epoch_id, но без разрешимого epoch T → epoch.missing (CH-008).
    with pytest.raises(FaultError) as no_epoch:
        harness.service.replay(
            selector=selector,
            spec=spec,
            epoch=None,
            epoch_model_id=MODEL_ID,
            request=make_request("point_in_time_requested", epoch_id="epc_T"),
            context=harness.context,
        )
    assert no_epoch.value.fault.type == "epoch.missing"

    # Ни одна реплей-версия не зарегистрирована (эталон CH-014 честно пуст).
    with pytest.raises(FaultError) as unresolved:
        harness.pointer.replay(harness.scope, "epc_T")
    assert unresolved.value.fault.type == "search.epoch_unresolved"
