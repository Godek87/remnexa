"""Immutable message revisions and explicit original-asset dependencies."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.content import MessageInput, MessageOriginal, digest
from brain_memory.infrastructure.content_assets import PostgresAssets

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.domain.context import BrainContext


class PostgresMessages(PostgresAssets):
    """Record a source report without treating its author as authenticated identity."""

    def message(
        self, context: BrainContext, identifier: str, payload: MessageInput
    ) -> MessageOriginal:
        """Persist one revision together with dependencies and durable pointer."""
        self._allowed(payload.objects)
        producer = self._producer()
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            latest = self._message_head(conn, identifier, payload)
            if payload.revision <= latest:
                old = self._message(conn, identifier, payload.revision)
                if old.payload != payload:
                    raise_fault("memory.conflict", "revision has different content")
                return old
            if payload.revision != latest + 1:
                raise_fault("memory.conflict", "message revision gap")
            if latest:
                self._same_message(
                    self._message(conn, identifier, latest).payload, payload
                )
            self._attachments(conn, identifier, payload)
            original = MessageOriginal(
                identifier=identifier,
                producer=producer,
                actor=context.actor,
                recorded_at=datetime.now(UTC),
                payload=payload,
            )
            body = original.model_dump_json()
            self._reserve(conn, len(body.encode()))
            conn.execute(
                (
                    "INSERT INTO remnexa_message_revisions_v1 "
                    "VALUES(%s,%s,%s,%s,%s,%s::jsonb,%s)"
                ),
                (
                    *self.scope,
                    identifier,
                    payload.revision,
                    digest(payload.model_dump_json().encode()),
                    body,
                    len(body.encode()),
                ),
            )
            conn.execute(
                (
                    "UPDATE remnexa_messages_v1 SET latest=%s WHERE "
                    "tenant_id=%s AND namespace_key=%s AND identifier=%s"
                ),
                (payload.revision, *self.scope, identifier),
            )
            self._intent(conn, context, "message", original.evidence)
            return original

    def _message_head(
        self, conn: psycopg.Connection, identifier: str, payload: MessageInput
    ) -> int:
        row = conn.execute(
            (
                "SELECT latest,erased,producer,object_keys FROM "
                "remnexa_messages_v1 WHERE tenant_id=%s AND namespace_key=%s "
                "AND identifier=%s"
            ),
            (*self.scope, identifier),
        ).fetchone()
        keys = [o.key for o in payload.objects]
        if row is not None:
            if row[1] or row[2] != self._producer() or set(row[3]) != set(keys):
                raise_fault(
                    "memory.conflict", "message identity, producer or access changed"
                )
            return int(row[0])
        conn.execute(
            "INSERT INTO remnexa_messages_v1 VALUES(%s,%s,%s,%s,%s,0,false)",
            (*self.scope, identifier, self._producer(), keys),
        )
        return 0

    @staticmethod
    def _same_message(before: MessageInput, after: MessageInput) -> None:
        fields = ("conversation_id", "thread_id", "author", "actor_kind", "sent_at")
        if any(getattr(before, key) != getattr(after, key) for key in fields):
            raise_fault("memory.conflict", "edit changes stable message identity")
        previous = before.edited_at or before.sent_at
        if after.edited_at is None or after.edited_at < previous:
            raise_fault("memory.conflict", "edit timestamp moves backwards")

    def _attachments(
        self, conn: psycopg.Connection, identifier: str, payload: MessageInput
    ) -> None:
        refs = payload.attachments + (
            (payload.text_asset,) if payload.text_asset else ()
        )
        for ref in refs:
            if ref.source != "remnexa-asset":
                raise_fault("memory.invalid", "attachments require immutable assets")
            asset = self._ready_asset(conn, ref.ref)
            if ref != asset.evidence or not {o.key for o in asset.manifest.objects} <= {
                o.key for o in payload.objects
            }:
                raise_fault(
                    "memory.denied", "attachment evidence or object scope differs"
                )
            if payload.text_asset == ref and not asset.manifest.is_text:
                raise_fault("memory.invalid", "message text requires a text asset")
            conn.execute(
                (
                    "INSERT INTO remnexa_message_assets_v1 "
                    "VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING"
                ),
                (*self.scope, identifier, ref.ref),
            )
        if payload.reply_to is not None:
            if payload.reply_to == identifier:
                raise_fault("memory.invalid", "message cannot reply to itself")
            target = self._message(conn, payload.reply_to, 1)
            if target.payload.conversation_id != payload.conversation_id:
                raise_fault("memory.invalid", "reply belongs to another conversation")

    def _message(
        self, conn: psycopg.Connection, identifier: str, revision: int
    ) -> MessageOriginal:
        row = conn.execute(
            (
                "SELECT r.body FROM remnexa_message_revisions_v1 r JOIN "
                "remnexa_messages_v1 m "
                "USING(tenant_id,namespace_key,identifier) WHERE "
                "r.tenant_id=%s AND r.namespace_key=%s AND r.identifier=%s "
                "AND r.revision=%s AND NOT m.erased AND (%s OR "
                "m.object_keys<@%s::text[])"
            ),
            (*self.scope, identifier, revision, *self.visibility),
        ).fetchone()
        if row is None:
            raise_fault("memory.denied", "message revision unavailable")
        return MessageOriginal.model_validate(row[0])

    def read_message(self, identifier: str, revision: int) -> MessageOriginal:
        """Return the exact authorized revision, including historical edits."""
        with self.scoped.connection(self.ns.scope) as conn:
            return self._message(conn, identifier, revision)
