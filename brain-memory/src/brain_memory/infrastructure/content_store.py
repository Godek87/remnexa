"""Content evidence, erasure and durable pointer adapter."""

from __future__ import annotations

from typing import TYPE_CHECKING

import psycopg
from brain_fabric.domain.event import BrainEvent
from brain_fabric.domain.fault import FaultError, raise_fault
from psycopg import sql

from brain_memory.domain.content import ContentQuote, TextPart

if TYPE_CHECKING:
    from brain_memory.domain.models import EvidenceRef, Freshness
from brain_memory.infrastructure.claim_store import erase as erase_claims
from brain_memory.infrastructure.content_messages import PostgresMessages
from brain_memory.infrastructure.transcript_schema import erase as erase_speech


class PostgresContent(PostgresMessages):
    """Complete ContentStore adapter with bounded reads and tombstone erasure."""

    def erase(self, kind: str, identifier: str) -> None:
        """Erase live originals; offline backups require separate reconciliation."""
        if kind not in {"asset", "message"}:
            raise_fault("memory.invalid", "unknown original kind")
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            if kind == "message":
                self._erase_message(conn, identifier, check_access=True)
                return
            row = conn.execute(
                (
                    "SELECT state FROM remnexa_assets_v1 WHERE tenant_id=%s "
                    "AND namespace_key=%s AND identifier=%s AND (%s OR "
                    "object_keys<@%s::text[])"
                ),
                (*self.scope, identifier, *self.visibility),
            ).fetchone()
            if row is None:
                raise_fault("memory.denied", "original unavailable")
            if row[0] == "erased":
                return
            asset = self._asset(conn, identifier)
            # Page dependencies without loading years of message history into RAM.
            while True:
                dependent = conn.execute(
                    (
                        "SELECT identifier FROM remnexa_message_assets_v1 "
                        "WHERE tenant_id=%s AND namespace_key=%s AND "
                        "asset_id=%s LIMIT 100"
                    ),
                    (*self.scope, identifier),
                ).fetchall()
                if not dependent:
                    break
                for item in dependent:
                    self._erase_message(conn, str(item[0]), check_access=False)
            self._delete(conn, "remnexa_asset_chunks_v1", identifier)
            self._delete(conn, "remnexa_text_parts_v1", identifier)
            self._delete_intents(conn, "asset", identifier)
            conn.execute(
                (
                    "UPDATE remnexa_assets_v1 SET "
                    "state='erased',manifest=NULL WHERE tenant_id=%s AND "
                    "namespace_key=%s AND identifier=%s"
                ),
                (*self.scope, identifier),
            )
            erase_claims(conn, self.scope, identifier)
            speech_bytes = erase_speech(conn, self.scope, identifier)
            self._reserve(conn, -asset.manifest.size - speech_bytes)

    def _erase_message(
        self, conn: psycopg.Connection, identifier: str, *, check_access: bool
    ) -> None:
        row = conn.execute(
            (
                "SELECT erased FROM remnexa_messages_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s AND (%s OR "
                "object_keys<@%s::text[])"
            ),
            (
                *self.scope,
                identifier,
                self.binding.all_objects or not check_access,
                self.visibility[1],
            ),
        ).fetchone()
        if row is None:
            raise_fault("memory.denied", "message unavailable")
        if row[0]:
            return
        size = conn.execute(
            (
                "SELECT coalesce(sum(byte_count),0) FROM "
                "remnexa_message_revisions_v1 WHERE tenant_id=%s AND "
                "namespace_key=%s AND identifier=%s"
            ),
            (*self.scope, identifier),
        ).fetchone()
        if size is None:
            raise_fault("memory.unavailable", "message size unavailable")
        self._delete(conn, "remnexa_message_revisions_v1", identifier)
        self._delete(conn, "remnexa_message_assets_v1", identifier)
        self._delete_intents(conn, "message", identifier)
        conn.execute(
            (
                "UPDATE remnexa_messages_v1 SET erased=true WHERE "
                "tenant_id=%s AND namespace_key=%s AND identifier=%s"
            ),
            (*self.scope, identifier),
        )
        self._reserve(conn, -int(size[0]))

    def _delete(self, conn: psycopg.Connection, table: str, identifier: str) -> None:
        conn.execute(
            sql.SQL(
                "DELETE FROM {} WHERE tenant_id=%s AND namespace_key=%s "
                "AND identifier=%s"
            ).format(sql.Identifier(table)),
            (*self.scope, identifier),
        )

    def _delete_intents(
        self, conn: psycopg.Connection, kind: str, identifier: str
    ) -> None:
        conn.execute(
            (
                "DELETE FROM remnexa_content_intents_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND kind=%s AND identifier=%s"
            ),
            (*self.scope, kind, identifier),
        )

    def verify(self, source: EvidenceRef) -> Freshness:
        """Resolve each evidence kind explicitly; never guess revision parsing."""
        try:
            if source.source == "remnexa-asset":
                original = self.status(source.ref).evidence
            elif (
                source.source == "remnexa-message"
                and source.revision.isascii()
                and source.revision.isdecimal()
                and len(source.revision) <= 10
                and 1 <= int(source.revision) <= 2147483647
            ):
                original = self.read_message(source.ref, int(source.revision)).evidence
            else:
                return "unknown"
        except FaultError as exc:
            if exc.fault.type == "memory.denied":
                return "denied"
            raise
        return "current" if original == source else "stale"

    def quote(self, request: ContentQuote) -> bool:
        """Match the requested interval against the original, eliminating overlap."""
        if self.verify(request.source) != "current":
            return False
        source = request.source
        if source.source == "remnexa-message":
            item = self.read_message(source.ref, int(source.revision)).payload
            if item.text is not None:
                return item.text[request.start : request.end] == request.quote
            if item.text_asset is None:
                return False
            return self.quote(request.model_copy(update={"source": item.text_asset}))
        with self.scoped.connection(self.ns.scope) as conn:
            self._ready_asset(conn, source.ref)
            rows = conn.execute(
                (
                    "SELECT body FROM remnexa_text_parts_v1 WHERE "
                    "tenant_id=%s AND namespace_key=%s AND identifier=%s AND "
                    "start_offset<%s AND end_offset>%s ORDER BY part_index "
                    "LIMIT 64"
                ),
                (*self.scope, source.ref, request.end, request.start),
            ).fetchall()
        position = request.start
        text = ""
        for row in rows:
            part = TextPart.model_validate(row[0])
            if part.start > position:
                return False
            end = min(part.end, request.end)
            if end > position:
                text += part.text[position - part.start : end - part.start]
                position = end
        return position == request.end and text == request.quote

    def pending(self) -> tuple[BrainEvent, ...]:
        """Read scoped pointer metadata only, under an operator process grant."""
        if not self.binding.all_objects:
            raise_fault("memory.denied", "publication requires namespace object scope")
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                (
                    "SELECT body FROM remnexa_content_intents_v1 WHERE "
                    "tenant_id=%s AND namespace_key=%s AND NOT published "
                    "ORDER BY event_id LIMIT 100"
                ),
                self.scope,
            ).fetchall()
        return tuple(BrainEvent.model_validate(row[0]) for row in rows)

    def published(self, event_id: str) -> None:
        """Keep erased intents absent when old pointers retry."""
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                (
                    "UPDATE remnexa_content_intents_v1 SET published=true "
                    "WHERE tenant_id=%s AND namespace_key=%s AND event_id=%s"
                ),
                (*self.scope, event_id),
            )
