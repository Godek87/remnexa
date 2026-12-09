"""Claim embeddings in a brain-data vector backend, mapped back under FORCE RLS.

The backend (pgvector by default, Qdrant optional) only holds vectors; which
claim a vector belongs to lives in ``remnexa_claim_vector_v1`` in the
namespace. Every vector id is written to an outbox before upsert, so a crash,
a lost lease or an erasure always leaves a record the sweep will delete.
"""

from __future__ import annotations

import hashlib
import uuid
from typing import TYPE_CHECKING, Final, Protocol

from brain_data.domain.vectorization import (
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

from brain_memory.domain.work import LeaseLostError, WorkError
from brain_memory.infrastructure.claim_schema import ready
from brain_memory.infrastructure.claim_store import retire_vectors
from brain_memory.infrastructure.work_store import complete_in

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_data.application.vector_backend import VectorBackend
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.claim_search import ClaimKey, ClaimQuery
    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.domain.work import WorkLease

OVERFETCH: Final = 4
SWEEP_GRACE_SECONDS: Final = 3600
SWEEP_BATCH: Final = 500
VECTOR_SCHEMA: Final = "claim-vector-v1"


class Embedder(Protocol):
    """Local embedding model."""

    model_id: str

    def embed(self, texts: Sequence[str]) -> tuple[tuple[float, ...], ...]:
        """One vector per text, in order."""


class PostgresClaimVectors:
    """Indexes one document version's claims; nominates by cosine similarity."""

    def __init__(
        self,
        scoped: ScopedPostgres,
        namespace: MemoryNamespace,
        backend: VectorBackend,
        embedder: Embedder,
    ) -> None:
        """Bind namespace, tenant-scoped backend and the embedding model."""
        self.scoped, self.ns, self.backend, self.embedder = (
            scoped,
            namespace,
            backend,
            embedder,
        )
        self.scope = (namespace.scope.tenant_id, namespace.key)
        model = hashlib.sha256(embedder.model_id.encode()).hexdigest()[:16]
        self.collection = f"remnexa_claimvec_{model}"

    def nominate(self, query: ClaimQuery, limit: int) -> Sequence[ClaimKey]:
        """Nearest claims of this namespace, best first."""
        ready(self.scoped, self.ns)
        (vector,) = self.embedder.embed([query.text])
        hits = self.backend.search(
            self.collection, vector, limit * OVERFETCH, metric="cosine"
        )
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                "SELECT vector_id::text,document_id,ordinal "
                "FROM remnexa_claim_vector_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND collection=%s "
                "AND vector_id=ANY(%s::uuid[])",
                (*self.scope, self.collection, [hit.backend_id for hit in hits]),
            ).fetchall()
        mapped = {row[0]: (row[1], row[2]) for row in rows}
        keys = [mapped[hit.backend_id] for hit in hits if hit.backend_id in mapped]
        return tuple(keys[:limit])

    def index(self, lease: WorkLease) -> int:
        """Embed the leased version's claims; mapping commits fenced by the lease."""
        ready(self.scoped, self.ns)
        document, version = lease.item.subject, lease.item.version
        with self.scoped.connection(self.ns.scope) as conn:
            claims = conn.execute(
                "SELECT ordinal,claim FROM remnexa_claim_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND document_id=%s AND document_version=%s "
                "ORDER BY ordinal",
                (*self.scope, document, version),
            ).fetchall()
        if not claims:
            raise WorkError("source_changed", retryable=False)
        ids = [self._vector_id(document, row[0], row[1]) for row in claims]
        vectors = self.embedder.embed([row[1] for row in claims])
        self._outbox(ids)
        self.backend.upsert(
            self.collection,
            [
                self._record(vector_id, document, version, row[0], vector)
                for vector_id, row, vector in zip(ids, claims, vectors, strict=True)
            ],
        )
        self.backend.build_index(self.collection)
        with self.scoped.connection(self.ns.scope) as conn:
            if not complete_in(conn, self.scope, lease):
                raise LeaseLostError
            retire_vectors(conn, self.scope, document)
            for vector_id, row in zip(ids, claims, strict=True):
                conn.execute(
                    "INSERT INTO remnexa_claim_vector_v1 VALUES(%s,%s,%s,%s,%s,%s)",
                    (*self.scope, vector_id, self.collection, document, row[0]),
                )
            conn.execute(
                "DELETE FROM remnexa_claim_vector_outbox_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND collection=%s AND vector_id=ANY(%s::uuid[])",
                (*self.scope, self.collection, ids),
            )
        return len(ids)

    def sweep(self, grace_seconds: int = SWEEP_GRACE_SECONDS) -> int:
        """Delete unmapped outbox vectors from the backend, then the outbox rows."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                "SELECT o.vector_id::text FROM remnexa_claim_vector_outbox_v1 o "
                "WHERE o.tenant_id=%s AND o.namespace_key=%s AND o.collection=%s "
                "AND o.created_at < clock_timestamp() - make_interval(secs=>%s) "
                "AND NOT EXISTS(SELECT 1 FROM remnexa_claim_vector_v1 m WHERE "
                "m.tenant_id=o.tenant_id AND m.namespace_key=o.namespace_key "
                "AND m.collection=o.collection AND m.vector_id=o.vector_id) "
                "ORDER BY o.created_at LIMIT %s",
                (*self.scope, self.collection, grace_seconds, SWEEP_BATCH),
            ).fetchall()
        ids = [row[0] for row in rows]
        if not ids:
            return 0
        self.backend.delete(self.collection, ids)
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "DELETE FROM remnexa_claim_vector_outbox_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND collection=%s AND vector_id=ANY(%s::uuid[])",
                (*self.scope, self.collection, ids),
            )
        return len(ids)

    def _outbox(self, ids: Sequence[str]) -> None:
        with self.scoped.connection(self.ns.scope) as conn:
            for vector_id in ids:
                conn.execute(
                    "INSERT INTO remnexa_claim_vector_outbox_v1"
                    "(tenant_id,namespace_key,vector_id,collection) "
                    "VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    (*self.scope, vector_id, self.collection),
                )

    def _vector_id(self, document: str, ordinal: int, text: str) -> str:
        parts = (*self.scope, self.collection, document, str(ordinal), text)
        digest = hashlib.sha256("\x1f".join(parts).encode()).digest()
        return str(uuid.UUID(bytes=digest[:16]))

    def _record(
        self,
        vector_id: str,
        document: str,
        version: str,
        ordinal: int,
        vector: tuple[float, ...],
    ) -> VectorRecord:
        return VectorRecord(
            vector_id=vector_id,
            values=vector,
            source=VectorSource(
                system="brain-memory",
                database="customer",
                table="remnexa_claim_v1",
                primary_key={
                    "namespace_key": self.scope[1],
                    "document_id": document,
                    "ordinal": str(ordinal),
                },
            ),
            source_version=VectorSourceVersion(snapshot_id=version),
            transformation=VectorTransformation(
                strategy="claim", chunker_version=VECTOR_SCHEMA
            ),
            embedding=VectorEmbedding(
                model_id=self.embedder.model_id,
                model_version=self.embedder.model_id,
                dimension=len(vector),
            ),
        )
