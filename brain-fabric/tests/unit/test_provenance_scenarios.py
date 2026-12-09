"""Тесты 4.12–4.13 CH-001: сценарии спек-дельты brain-provenance."""

from datetime import UTC, datetime

import pytest

from brain_fabric import (
    BrainProvenance,
    FaultError,
    InMemoryArtifactStore,
)

T1 = datetime(2026, 8, 31, 12, 0, 0, tzinfo=UTC)


def _provenance(source: str, inputs: list[str]) -> BrainProvenance:
    return BrainProvenance(
        source=source,
        producer="vectorization-runtime",
        inputs=inputs,
        created_at=T1,
    )


def test_artifact_without_provenance_is_rejected() -> None:
    """Scenario 4.12: артефакт без провенанса отвергается на слое записи."""
    store = InMemoryArtifactStore()
    with pytest.raises(FaultError) as excinfo:
        store.write(artifact_id="vec_1", kind="vector", provenance=None)
    assert excinfo.value.fault.type == "provenance.missing"
    assert store.get("vec_1") is None


def test_artifact_resolves_to_source_and_break_is_marked() -> None:
    """Scenario 4.13: обход provenance ведёт к источнику; разрыв помечается."""
    store = InMemoryArtifactStore()
    store.write(
        artifact_id="row_1",
        kind="record",
        provenance=_provenance("mysql://erp/orders", []),
    )
    store.write(
        artifact_id="dataset_1",
        kind="dataset",
        provenance=_provenance("dataset-materialization", ["row_1"]),
    )
    store.write(
        artifact_id="vec_1",
        kind="vector",
        provenance=_provenance("vectorization", ["dataset_1"]),
    )
    resolution = store.resolve_to_source("vec_1")
    assert resolution.complete
    assert resolution.chain == ("vec_1", "dataset_1", "row_1")
    assert resolution.source == "mysql://erp/orders"

    store.write(
        artifact_id="vec_orphan",
        kind="vector",
        provenance=_provenance("vectorization", ["dataset_missing"]),
    )
    broken = store.resolve_to_source("vec_orphan")
    assert not broken.complete
    assert "dataset_missing" in broken.missing
