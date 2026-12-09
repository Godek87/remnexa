"""Snapshot reads of document claims under FORCE RLS, joined to the originals."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING

from psycopg import IsolationLevel

from brain_memory.domain.claim_search import Citation, ConfirmedClaim, tsquery_terms
from brain_memory.infrastructure.claim_schema import ready

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.claim_search import ClaimKey, ClaimQuery
    from brain_memory.domain.content import ContentBinding
    from brain_memory.domain.models import MemoryNamespace

# Visibility "(%s OR ...)": all objects, or the asset's objects within the grant.
_LEXICAL = (
    "SELECT c.document_id,c.ordinal FROM remnexa_claim_v1 c,"
    " to_tsquery('simple',%s) q WHERE c.tenant_id=%s AND c.namespace_key=%s"
    " AND (cardinality(%s::text[])=0 OR c.document_id=ANY(%s))"
    " AND to_tsvector('simple',c.claim) @@ q"
    " AND EXISTS(SELECT 1 FROM remnexa_assets_v1 a WHERE a.tenant_id=c.tenant_id"
    " AND a.namespace_key=c.namespace_key AND a.identifier=c.document_id"
    " AND (%s OR a.object_keys<@%s::text[]))"
    " ORDER BY ts_rank_cd(to_tsvector('simple',c.claim),q) DESC,"
    " c.document_id,c.ordinal LIMIT %s"
)
_CONFIRM = (
    "SELECT c.document_id,c.ordinal,c.claim,c.spans,c.attributed,c.valid_from,"
    "c.valid_until,c.document_version FROM remnexa_claim_v1 c "
    "JOIN remnexa_assets_v1 a ON a.tenant_id=c.tenant_id "
    "AND a.namespace_key=c.namespace_key AND a.identifier=c.document_id "
    "WHERE c.tenant_id=%s AND c.namespace_key=%s "
    "AND (c.document_id,c.ordinal) IN (SELECT * FROM unnest(%s::text[],%s::int[])) "
    "AND a.state='ready' AND a.manifest->>'sha256'=c.document_version"
    " AND (%s OR a.object_keys<@%s::text[])"
)
_COUNTS = (
    "SELECT (SELECT count(*) FROM remnexa_claim_v1 c WHERE c.tenant_id=%s"
    " AND c.namespace_key=%s AND (cardinality(%s::text[])=0"
    " OR c.document_id=ANY(%s))"
    " AND EXISTS(SELECT 1 FROM remnexa_assets_v1 a WHERE a.tenant_id=c.tenant_id"
    " AND a.namespace_key=c.namespace_key AND a.identifier=c.document_id"
    " AND (%s OR a.object_keys<@%s::text[]))),"
    "(SELECT count(*) FROM remnexa_assets_v1 a WHERE a.tenant_id=%s"
    " AND a.namespace_key=%s AND a.identifier=ANY(%s)"
    " AND (%s OR a.object_keys<@%s::text[]))"
)
_DOCUMENTS = (
    "SELECT a.identifier FROM remnexa_assets_v1 a WHERE a.tenant_id=%s"
    " AND a.namespace_key=%s AND a.identifier=ANY(%s)"
    " AND (%s OR a.object_keys<@%s::text[])"
)
type Visibility = tuple[bool, list[str]]


class _View:
    def __init__(
        self, conn: psycopg.Connection, scope: tuple[str, str], seen: Visibility
    ) -> None:
        self.conn, self.scope, self.seen = conn, scope, seen

    def lexical(self, query: ClaimQuery, limit: int) -> Sequence[ClaimKey]:
        terms = tsquery_terms(query.text)
        if not terms:
            return ()
        docs = list(query.documents)
        rows = self.conn.execute(
            _LEXICAL, (terms, *self.scope, docs, docs, *self.seen, limit)
        ).fetchall()
        return tuple((row[0], row[1]) for row in rows)

    def visible(self, documents: set[str]) -> set[str]:
        if not documents:
            return set()
        rows = self.conn.execute(
            _DOCUMENTS, (*self.scope, sorted(documents), *self.seen)
        ).fetchall()
        return {row[0] for row in rows}

    def confirm(self, keys: Sequence[ClaimKey]) -> Mapping[ClaimKey, ConfirmedClaim]:
        if not keys:
            return {}
        rows = self.conn.execute(
            _CONFIRM,
            (
                *self.scope,
                [key[0] for key in keys],
                [key[1] for key in keys],
                *self.seen,
            ),
        ).fetchall()
        return {
            (row[0], row[1]): ConfirmedClaim(
                document_id=row[0],
                ordinal=row[1],
                text=row[2],
                citation=Citation(
                    document_id=row[0],
                    document_version=row[7],
                    spans=tuple((start, end) for start, end in row[3]),
                ),
                attributed=row[4],
                valid_from=row[5],
                valid_until=row[6],
            )
            for row in rows
        }

    def scope_counts(self, documents: tuple[str, ...]) -> tuple[int, int]:
        docs = list(documents)
        row = self.conn.execute(
            _COUNTS,
            (*self.scope, docs, docs, *self.seen, *self.scope, docs, *self.seen),
        ).fetchone()
        return (row[0], row[1]) if row else (0, 0)


class PostgresClaimReader:
    """Every read of one search shares a repeatable-read, read-only snapshot."""

    def __init__(
        self,
        scoped: ScopedPostgres,
        namespace: MemoryNamespace,
        binding: ContentBinding | None = None,
    ) -> None:
        """Bind tenant, namespace and the caller's object scope (None: operator)."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)
        self.seen: Visibility = (
            (True, [])
            if binding is None
            else (binding.all_objects, [o.key for o in binding.objects])
        )

    @contextmanager
    def snapshot(self) -> Iterator[_View]:
        """Commit the scope GUC, then read inside one snapshot."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            conn.commit()
            conn.isolation_level = IsolationLevel.REPEATABLE_READ
            conn.read_only = True
            yield _View(conn, self.scope, self.seen)
