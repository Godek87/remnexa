from __future__ import annotations

import json
import re
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import FaultError

from brain_memory.domain.learning import JournalQuery
from brain_memory.domain.source_ledger import SourceInput
from brain_memory.infrastructure.customer_identity import CustomerPermissions
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.http import create_app
from brain_memory.interfaces.runtime import CustomerRuntime

if TYPE_CHECKING:
    from brain_fabric.application.identity import PermissionChecker

DOCS = Path(__file__).resolve().parents[2] / "docs"


def test_delivery_surface(tmp_path: Path) -> None:
    config = load_config(DOCS / "examples/server-config.json")
    runtime = CustomerRuntime(config, FileSecretStore(tmp_path))
    schema = create_app(runtime).openapi()
    snapshot = json.loads((DOCS / "openapi.json").read_text())
    assert snapshot == schema
    actual = {
        (method.upper(), path)
        for path, operations in schema["paths"].items()
        for method in operations
    }
    documented = set(
        re.findall(
            r"\| `(GET|PUT|POST|DELETE)` \| `([^`]+)` \|",
            (DOCS / "API_REFERENCE.md").read_text(),
        )
    )
    assert documented == actual
    assert not any(path.startswith("/mcp") for _, path in actual)
    assert schema["components"]["securitySchemes"]["MemoryAPIKey"]["type"] == "http"


def test_delivery_config(tmp_path: Path) -> None:
    config = load_config(DOCS / "examples/server-config.json")
    runtime = CustomerRuntime(config, FileSecretStore(tmp_path))
    permissions: PermissionChecker = CustomerPermissions(config)
    namespace = config.namespaces["acme-project"]
    reader = BrainContext(
        **namespace.scope.model_dump(),
        operation_id="doc-contract",
        trace_id="1" * 32,
        actor="remnexa.assistant",
    )
    assert permissions.check(reader, namespace.permission("read")).kind == "allow"
    assert permissions.check(reader, namespace.permission("write")).kind != "allow"
    with pytest.raises(FaultError):
        runtime.access("assistant", "other-project")
    writer = BrainContext(
        **namespace.scope.model_dump(),
        operation_id="doc-contract",
        trace_id="1" * 32,
        actor="remnexa.backend",
    )
    assert permissions.check(writer, namespace.permission("write")).kind == "allow"
    assert permissions.check(writer, namespace.permission("forget")).kind != "allow"
    assert not config.keys["assistant"].can_export
    assert not config.keys["backend"].can_export
    owner = BrainContext(
        **namespace.scope.model_dump(),
        operation_id="doc-contract",
        trace_id="1" * 32,
        actor="remnexa.owner",
    )
    assert permissions.check(owner, namespace.permission("forget")).kind == "allow"
    assert config.keys["owner"].can_export
    other = config.namespaces["other-project"]
    assert other.scope.tenant_id != namespace.scope.tenant_id
    assert permissions.check(reader, other.permission("read")).kind != "allow"
    source = SourceInput.model_validate_json(
        (DOCS / "examples/source.json").read_text()
    )
    query = JournalQuery.model_validate_json(
        (DOCS / "examples/search.json").read_text()
    )
    assert source.event_time <= query.valid_at
    assert len(source.text.encode()) <= 4000
