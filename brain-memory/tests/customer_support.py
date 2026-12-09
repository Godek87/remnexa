from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import httpx
import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.event_transport_schema import install_event_transport
from fastapi.testclient import TestClient

from brain_memory.domain.learning import Claim, Extraction, ModelUsage, QueryTerms
from brain_memory.domain.models import MemoryNamespace
from brain_memory.domain.source_ledger import SourceEntry, SourceInput
from brain_memory.infrastructure.local_model import LocalModelConfig
from brain_memory.interfaces.cli import issue_key, private_file
from brain_memory.interfaces.config import KeyGrant, ServerConfig
from brain_memory.interfaces.http import create_app
from brain_memory.interfaces.runtime import CustomerRuntime

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.application.learning_ports import SemanticMemory


class ExactModel:
    @property
    def version(self) -> str:
        return "isolated-test-extractor-not-quality-evidence"

    def extract(self, text: str) -> tuple[Extraction, ModelUsage]:
        subject, predicate, value = text.split("|", 2)
        return Extraction(
            claims=(
                Claim(subject=subject, predicate=predicate, value=value, quote=text),
            )
        ), ModelUsage(model=self.version)

    def expand(self, text: str) -> tuple[QueryTerms, ModelUsage]:
        return QueryTerms(terms=(text,)), ModelUsage(model=self.version)


class Customer:
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        directory.mkdir()
        (directory / "secrets").mkdir()
        unique = uuid4().hex
        self.scope = TenantScope(tenant_id="memory-test-" + unique)
        ns = MemoryNamespace(scope=self.scope, owner="alice", workspace="project")
        other = MemoryNamespace(
            scope=TenantScope(tenant_id="other-" + unique),
            owner="bob",
            workspace="other",
        )
        self.config = ServerConfig(
            namespaces={"work": ns, "other": other},
            keys={
                "owner": KeyGrant(
                    credential_ref="owner-hash",
                    grants={"work": ("read", "write", "forget")},
                    can_export=True,
                ),
                "reader": KeyGrant(
                    credential_ref="reader-hash", grants={"work": ("read",)}
                ),
                "other": KeyGrant(
                    credential_ref="other-hash",
                    grants={"other": ("read", "write", "forget")},
                ),
            },
            requests_per_minute=10000,
            local_model=LocalModelConfig(model="qwen3.5:4b-q4_K_M"),
        )
        private_file(directory / "config.json", self.config.model_dump_json())
        private_file(
            directory / "secrets/database",
            "postgresql://brain_app@localhost:5432/fabric",
        )
        for key in self.config.keys:
            issue_key(directory, key, directory / (key + ".token"))
        with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
            # Independent module runs share this catalog row, unlike tenant data.
            admin.execute("SELECT pg_advisory_xact_lock(75681394020)")
            admin.execute("GRANT USAGE, CREATE ON SCHEMA public TO brain_app")
            install_event_transport(
                admin, schema=self.config.transport_schema, app_role="brain_app"
            )
        self.runtime = self.restart()
        self.runtime.initialize()
        self.access = self.runtime.access("owner", "work")
        self.store = self.runtime.projections(self.access)
        self.client = TestClient(create_app(self.runtime))
        self.model: SemanticMemory = ExactModel()

    def restart(self) -> CustomerRuntime:
        return CustomerRuntime(self.config, FileSecretStore(self.directory / "secrets"))

    def headers(self, key: str = "owner") -> dict[str, str]:
        return {
            "Authorization": "Bearer "
            + (self.directory / (key + ".token")).read_text().strip()
        }

    def source(
        self, identifier: str, text: str = "Alice|location|Berlin", revision: int = 1
    ) -> SourceEntry:
        return self.access.ledger.append(
            self.access.context,
            identifier,
            SourceInput(
                revision=revision,
                text=text,
                event_time=datetime(2020, 1, 1, tzinfo=UTC),
            ),
        )

    def call(
        self, method: str, path: str, body: object = None, key: str = "owner"
    ) -> httpx.Response:
        response = self.client.request(
            method, "/v1/namespaces/work" + path, json=body, headers=self.headers(key)
        )
        assert isinstance(response, httpx.Response)
        return response

    def draft(
        self, identifier: str = "fact-one", source_id: str = "source-one"
    ) -> dict[str, object]:
        source = self.source(source_id)
        return {
            "id": identifier,
            "topic": "location",
            "content": source.payload.text,
            "sources": [source.evidence.model_dump()],
            "valid_from": source.payload.event_time.isoformat(),
        }

    def query(self) -> dict[str, object]:
        return {
            "valid_at": datetime.now(UTC).isoformat(),
            "known_at": datetime.now(UTC).isoformat(),
            "max_chars": 100000,
        }

    def cleanup(self) -> None:
        # Only rows belonging to this fixture; transport keeps its immutable audit.
        with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
            for tenant in (
                self.scope.tenant_id,
                self.config.namespaces["other"].scope.tenant_id,
            ):
                admin.execute(
                    "DELETE FROM brain_memory_projection_v1 WHERE tenant_id=%s",
                    (tenant,),
                )
                admin.execute(
                    "DELETE FROM remnexa_sources_v1 WHERE tenant_id=%s", (tenant,)
                )
                admin.execute(
                    "DELETE FROM brain_memory_state_v1 WHERE tenant_id=%s", (tenant,)
                )


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()
