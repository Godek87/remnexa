"""Infrastructure-слой Brain Fabric: транспорт, сериализация, хранилища."""

from brain_fabric.infrastructure.artifacts import InMemoryArtifactStore
from brain_fabric.infrastructure.audit_store import InMemoryAuditStore
from brain_fabric.infrastructure.dbos_run_engine import DbosRunEngine
from brain_fabric.infrastructure.journal_run_engine import JournalRunEngine
from brain_fabric.infrastructure.postgres_audit import (
    AUDIT_SCHEMA_SQL,
    PostgresAuditStore,
)
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.run_store import (
    BRAIN_RUNS_SCHEMA_SQL,
    InMemoryRunStore,
    PostgresRunStore,
    RunStore,
)
from brain_fabric.infrastructure.scoped_store import (
    InMemoryScopedStore,
    InMemoryScopedVectorIndex,
    ScopedRecord,
    SearchOutcome,
    require_scope,
)
from brain_fabric.infrastructure.serialization import (
    canonical_json_bytes,
    deserialize_envelope,
    serialize_envelope,
)
from brain_fabric.infrastructure.transport import (
    BAGGAGE_HEADER,
    BRAIN_CONTEXT_HEADER,
    TRACEPARENT_HEADER,
    context_from_headers,
    context_to_headers,
)

__all__ = [
    "AUDIT_SCHEMA_SQL",
    "BAGGAGE_HEADER",
    "BRAIN_CONTEXT_HEADER",
    "BRAIN_RUNS_SCHEMA_SQL",
    "TRACEPARENT_HEADER",
    "DbosRunEngine",
    "InMemoryArtifactStore",
    "InMemoryAuditStore",
    "InMemoryRunStore",
    "InMemoryScopedStore",
    "InMemoryScopedVectorIndex",
    "JournalRunEngine",
    "PostgresAuditStore",
    "PostgresRunStore",
    "RunStore",
    "ScopedPostgres",
    "ScopedRecord",
    "SearchOutcome",
    "canonical_json_bytes",
    "context_from_headers",
    "context_to_headers",
    "deserialize_envelope",
    "require_scope",
    "serialize_envelope",
]
