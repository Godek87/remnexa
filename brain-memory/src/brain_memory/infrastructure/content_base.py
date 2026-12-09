"""Shared scoped SQL primitives for original-content adapters."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric import BrainProvenance, new_event
from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.content import NAMESPACE_BYTES, AssetInput, AssetStatus
from brain_memory.domain.models import EvidenceRef

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.activity import ObjectRef
    from brain_memory.domain.content import ContentBinding
    from brain_memory.domain.models import MemoryNamespace


class ContentDatabase:
    """Bind namespace, producer and object permissions before executing SQL."""

    def __init__(
        self,
        scoped: ScopedPostgres,
        namespace: MemoryNamespace,
        binding: ContentBinding,
    ) -> None:
        """Accept trusted composition-root values, not client scope metadata."""
        self.scoped, self.ns, self.binding = scoped, namespace, binding
        self.scope = (namespace.scope.tenant_id, namespace.key)
        self.visibility = (binding.all_objects, [o.key for o in binding.objects])

    def _lock(self, conn: psycopg.Connection) -> None:
        conn.execute(
            (
                "INSERT INTO remnexa_content_budget_v1 VALUES(%s,%s,0) ON "
                "CONFLICT DO NOTHING"
            ),
            self.scope,
        )
        conn.execute(
            (
                "SELECT reserved FROM remnexa_content_budget_v1 WHERE "
                "tenant_id=%s AND namespace_key=%s FOR UPDATE"
            ),
            self.scope,
        ).fetchone()

    def _reserve(self, conn: psycopg.Connection, amount: int) -> None:
        row = conn.execute(
            (
                "UPDATE remnexa_content_budget_v1 SET reserved=reserved+%s "
                "WHERE tenant_id=%s AND namespace_key=%s AND reserved+%s<=%s "
                "RETURNING reserved"
            ),
            (amount, *self.scope, amount, NAMESPACE_BYTES),
        ).fetchone()
        if row is None:
            raise_fault("memory.limit", "content reservation exceeds namespace budget")

    def _allowed(self, objects: tuple[ObjectRef, ...]) -> None:
        if not self.binding.all_objects and not {o.key for o in objects} <= {
            o.key for o in self.binding.objects
        }:
            raise_fault("memory.denied", "content object unavailable")

    def _producer(self) -> str:
        if self.binding.producer is None:
            raise_fault("memory.denied", "content producer binding required")
        return self.binding.producer

    def _asset(
        self, conn: psycopg.Connection, identifier: str, *, writing: bool = False
    ) -> AssetStatus:
        row = conn.execute(
            (
                "SELECT manifest,state,recorded_at,producer FROM "
                "remnexa_assets_v1 WHERE tenant_id=%s AND namespace_key=%s "
                "AND identifier=%s AND (%s OR object_keys<@%s::text[]) AND "
                "state<>'erased'"
            ),
            (*self.scope, identifier, *self.visibility),
        ).fetchone()
        if row is None:
            raise_fault("memory.denied", "original unavailable")
        if writing and row[3] != self._producer():
            raise_fault("memory.denied", "original belongs to another producer")
        manifest = AssetInput.model_validate(row[0])
        received = conn.execute(
            (
                "SELECT part_index FROM remnexa_asset_chunks_v1 WHERE "
                "tenant_id=%s AND namespace_key=%s AND identifier=%s ORDER BY "
                "part_index"
            ),
            (*self.scope, identifier),
        ).fetchall()
        complete = row[1] == "ready"
        return AssetStatus(
            identifier=identifier,
            manifest=manifest,
            state=row[1],
            received=tuple(int(r[0]) for r in received),
            recorded_at=row[2],
            processing="text_manifest_ready"
            if complete and manifest.is_text
            else "unavailable"
            if complete
            else "waiting_for_original",
            evidence=EvidenceRef(
                source="remnexa-asset",
                ref=identifier,
                revision="1",
                sha256=manifest.sha256,
            )
            if complete
            else None,
        )

    def _ready_asset(self, conn: psycopg.Connection, identifier: str) -> AssetStatus:
        result = self._asset(conn, identifier)
        if result.state != "ready":
            raise_fault("memory.conflict", "original is not complete")
        return result

    def _intent(
        self,
        conn: psycopg.Connection,
        context: BrainContext,
        kind: str,
        source: EvidenceRef,
    ) -> None:
        now = datetime.now(UTC)
        pointer = new_event(
            context=context,
            type="memory.content.ready",
            version=1,
            subject_type="memory_content",
            subject_id=source.ref,
            payload={
                "namespace_key": self.ns.key,
                "kind": kind,
                "source": source.model_dump(mode="json"),
                "semantic_processing": "not_performed",
            },
            provenance=BrainProvenance(
                source="brain-memory", producer="content-v1", created_at=now
            ),
            occurred_at=now,
            observed_at=now,
        ).model_copy(
            update={
                "id": self.ns.key
                + "-"
                + kind
                + "-"
                + source.ref
                + "-"
                + source.revision
            }
        )
        conn.execute(
            (
                "INSERT INTO remnexa_content_intents_v1 "
                "VALUES(%s,%s,%s,%s,%s,false,%s::jsonb) ON CONFLICT DO "
                "NOTHING"
            ),
            (*self.scope, pointer.id, kind, source.ref, pointer.model_dump_json()),
        )
