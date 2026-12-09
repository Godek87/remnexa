"""Общие фабрики тестовых данных CH-001."""

from datetime import UTC, datetime

import pytest

from brain_fabric import BrainContext, BrainProvenance, create_root_context


@pytest.fixture
def provenance() -> BrainProvenance:
    return BrainProvenance(
        source="mysql_cdc",
        producer="data-platform",
        inputs=[],
        created_at=datetime(2026, 8, 31, 12, 0, 0, tzinfo=UTC),
    )


@pytest.fixture
def root_context() -> BrainContext:
    return create_root_context(tenant_id="tenant_1", actor="webhook")
