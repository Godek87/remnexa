import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from brain_fabric.domain.fault import FaultError
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

from brain_memory.application.service import MemoryService
from brain_memory.infrastructure.postgres import PostgresMemoryStore
from tests.support import Harness

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration


def test_m05_postgres_durability(tmp_path: Path, pg_store: PostgresMemoryStore) -> None:
    with pytest.raises(FaultError) as unavailable:
        PostgresMemoryStore(
            ScopedPostgres(
                "postgresql://brain_app@127.0.0.1:1/fabric?connect_timeout=1"
            )
        )
    assert unavailable.value.fault.type == "memory.unavailable"
    h = Harness(tmp_path, pg_store, tenant=f"memory-it-{uuid4().hex}")
    pg_store.initialize(h.namespace)
    try:
        h.capture(h.draft("a"))
        h.capture(h.draft("a"))
        code = """
import sys
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_memory.domain.models import MemoryNamespace
from brain_memory.infrastructure.postgres import PostgresMemoryStore
store = PostgresMemoryStore(ScopedPostgres('postgresql://brain_app@localhost:5432/fabric'))
state = store.load(MemoryNamespace.model_validate_json(sys.argv[1]))
assert len(state.records) == 1 and state.generation == 1
print(state.records[0].draft.id)
"""
        result = subprocess.run(  # noqa: S603 — fixed Python code, argv only, no shell
            [sys.executable, "-c", code, h.namespace.model_dump_json()],
            capture_output=True,
            text=True,
            check=True,
        )
        assert result.stdout.strip() == "a"
        fresh = PostgresMemoryStore(
            ScopedPostgres("postgresql://brain_app@localhost:5432/fabric")
        )
        service = MemoryService(fresh, h.permissions, h.verifier, h.clock)

        def correct(identifier: str) -> bool:
            try:
                service.capture(
                    h.context,
                    h.namespace,
                    h.draft(identifier, content=identifier, supersedes=("a",)),
                )
            except FaultError as exc:
                assert exc.fault.type == "memory.conflict"
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as pool:
            assert sorted(pool.map(correct, ["b", "c"])) == [False, True]
        state = fresh.load(h.namespace)
        assert len(state.records) == 2 and len(state.receipts) == 2
        assert len(h.recall()) == 1
        # Unsupported stored schema fails closed, never silently reinitializes.
        with ScopedPostgres("postgresql://brain_app@localhost:5432/fabric").connection(
            h.namespace.scope
        ) as conn:
            body = state.model_dump()
            body["schema_version"] = 99
            conn.execute(
                "UPDATE brain_memory_state_v1 SET body=%s::jsonb "
                "WHERE namespace_key=%s",
                (json.dumps(body, default=str), h.namespace.key),
            )
        with pytest.raises(FaultError, match="несовместимое"):
            fresh.load(h.namespace)
    finally:
        with ScopedPostgres("postgresql://brain_app@localhost:5432/fabric").connection(
            h.namespace.scope
        ) as conn:
            conn.execute(
                "DELETE FROM brain_memory_state_v1 WHERE namespace_key=%s",
                (h.namespace.key,),
            )
