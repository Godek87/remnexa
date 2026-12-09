from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

from brain_memory.infrastructure.postgres import PostgresMemoryStore
from tests.customer_support import Customer

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from brain_memory.application.ports import MemoryStore


@pytest.fixture
def pg_store() -> Iterator[PostgresMemoryStore]:
    with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
        admin.execute("SELECT pg_advisory_xact_lock(75681394020)")
        admin.execute("GRANT USAGE, CREATE ON SCHEMA public TO brain_app")
    store = PostgresMemoryStore(
        ScopedPostgres("postgresql://brain_app@localhost:5432/fabric")
    )
    port: MemoryStore = store
    assert port is store
    yield store


@pytest.fixture
def customer(tmp_path: Path) -> Iterator[Customer]:
    current = Customer(tmp_path / "customer")
    try:
        yield current
    finally:
        current.client.close()
        current.cleanup()
