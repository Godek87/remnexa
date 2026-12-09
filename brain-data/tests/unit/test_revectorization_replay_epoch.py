"""Тест 6.9 CH-015: реплей из epoch T даёт версию, отличимую от текущей.

Привязка — Scenario «Реплей из epoch T даёт версию, отличимую от текущей»
(Req «Историческая ревекторизация — отдельная реплей-версия», spec.md CH-015).
Живой реплей (§30 п.6–8): ``require_epoch`` → датасет, пиненный на T (CH-010)
→ пайплайн ``full`` над снапшотом T моделью ТОЙ эпохи → ``register_replay``
(INSERT, рулинг 4) — две различимые версии сосуществуют, текущая видимая не
затронута. Снимает тупик ``search.epoch_unresolved`` эталона CH-014.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _revectorization_fixtures import (
    COLLECTION,
    MODEL_ID,
    SOURCE_ID,
    STRATEGY,
    build_harness,
    build_initial,
    make_dataset,
    make_epoch,
    make_request,
)

from brain_data import DatasetSelector, IndexVersion, ProjectionSpec

if TYPE_CHECKING:
    from pathlib import Path

pytest.importorskip("pyarrow")


def test_replay_from_epoch_t_creates_distinct_coexisting_version(
    tmp_path: Path,
) -> None:
    """Scenario: реплей из epoch T даёт версию, отличимую от текущей.

    WHEN запрошена ревекторизация из прошлого epoch T (снапшот датасета версии
    T, модель эпохи T) — THEN создаётся реплей-версия индекса,
    зарегистрированная под ``epoch_id=T``, с ``index_version``, отличным от
    текущей видимой версии — AND текущая видимая версия (``visible``) не
    затронута — обе версии сосуществуют и различимы (§30 п.8).
    """
    harness = build_harness()
    # Текущее состояние: проекция ТЕКУЩЕЙ моделью v2, версия опубликована.
    harness.model_versions[MODEL_ID] = "v2"
    artifact = build_initial(harness, tmp_path)
    current = IndexVersion(
        index_version="idx-current",
        backend="inmem",
        collection=COLLECTION,
        model_ref=artifact.model,
        lineage=("snapshot:epc_1",),
    )
    harness.pointer.publish(harness.scope, current)

    # Прошлый epoch T: датасет версии T (2 записи) и модель ТОЙ эпохи (v1).
    epoch_model = "stub-embed-epoch"
    harness.model_versions[epoch_model] = "v1"
    dataset_t = make_dataset(
        tmp_path,
        dataset_id="ds_epoch_t",
        epoch_id="epc_T",
        rows=(
            (1, "alice", "loves orders", "alice@example.com"),
            (2, "bob", "hates orders", "bob@example.com"),
        ),
    )
    harness.datasets["ds_epoch_t"] = dataset_t
    harness.materializer.datasets["epc_T"] = dataset_t

    replay_version = harness.service.replay(
        selector=DatasetSelector(source_id=SOURCE_ID, table="orders"),
        spec=ProjectionSpec(
            dataset_id="ds_epoch_t",
            projection_type="vector",
            parameters={
                "projection_id": f"{COLLECTION}_replay",
                "strategy": STRATEGY,
            },
        ),
        epoch=make_epoch("epc_T"),
        epoch_model_id=epoch_model,
        request=make_request("historical_replay_requested", epoch_id="epc_T"),
        context=harness.context,
    )

    # Реплей-версия зарегистрирована под epoch T и отличима от текущей.
    assert replay_version.index_version != current.index_version
    assert harness.pointer.replay(harness.scope, "epc_T") == replay_version
    assert "epoch:epc_T" in replay_version.lineage
    assert "snapshot:epc_T" in replay_version.lineage

    # Реплей пересчитан моделью ЭПОХИ (v1), не текущей (v2) — сопоставимость.
    assert replay_version.model_ref.model_version == "v1"
    replay_records = harness.backend.records(f"{COLLECTION}_replay")
    assert len(replay_records) == 2
    assert all(
        record.source_version.snapshot_id == "epc_T" for record in replay_records
    )

    # Текущая видимая версия не затронута — обе сосуществуют (рулинг 4:
    # register_replay = INSERT, не publish).
    assert harness.pointer.visible(harness.scope) == current
    assert harness.backend.count(COLLECTION) == 3
