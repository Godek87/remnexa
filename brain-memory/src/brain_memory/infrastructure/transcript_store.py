"""Immutable transcript revisions and lexical lookup through current asset ACL."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import FaultError, raise_fault

from brain_memory.domain.content import digest
from brain_memory.domain.speech import SpeechResult
from brain_memory.domain.transcripts import Transcript, TranscriptEdit, TranscriptHit
from brain_memory.infrastructure.content_base import ContentDatabase

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.models import EvidenceRef, Freshness


class PostgresTranscripts(ContentDatabase):
    """Reuse scoped content connections, locks, object bindings and byte budget."""

    def _read(
        self, conn: psycopg.Connection, asset_id: str, revision: int
    ) -> Transcript:
        self._ready_asset(conn, asset_id)
        row = conn.execute(
            "SELECT body FROM remnexa_transcripts_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND asset_id=%s AND revision=%s",
            (*self.scope, asset_id, revision),
        ).fetchone()
        if row is None:
            raise_fault("memory.denied", "transcript unavailable")
        return Transcript.model_validate(row[0])

    def read(self, asset_id: str, revision: int) -> Transcript:
        """Read one exact revision after checking the original is still visible."""
        with self.scoped.connection(self.ns.scope) as conn:
            return self._read(conn, asset_id, revision)

    def _latest(self, conn: psycopg.Connection, asset_id: str) -> int:
        row = conn.execute(
            "SELECT coalesce(max(revision),0) FROM remnexa_transcripts_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s AND asset_id=%s",
            (*self.scope, asset_id),
        ).fetchone()
        return int(row[0]) if row else 0

    def _append(
        self,
        conn: psycopg.Connection,
        context: BrainContext,
        transcript: Transcript,
        fingerprint: str | None = None,
    ) -> None:
        body = transcript.model_dump_json()
        self._reserve(conn, len(body.encode()))
        conn.execute(
            "INSERT INTO remnexa_transcripts_v1 VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb,%s)",
            (
                *self.scope,
                transcript.asset_id,
                transcript.revision,
                transcript.request_id,
                fingerprint,
                body,
                len(body.encode()),
            ),
        )
        self._intent(conn, context, "transcript", transcript.evidence)

    def correct(
        self, context: BrainContext, asset_id: str, edit: TranscriptEdit
    ) -> Transcript:
        """Append source-owner corrections with an expected revision and exact retry."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            self._asset(conn, asset_id, writing=True)
            fingerprint = digest(edit.model_dump_json().encode())
            prior = conn.execute(
                "SELECT body,edit_fingerprint FROM remnexa_transcripts_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s AND request_id=%s",
                (*self.scope, edit.request_id),
            ).fetchone()
            if prior:
                item = Transcript.model_validate(prior[0])
                if item.asset_id != asset_id or prior[1] != fingerprint:
                    raise_fault("memory.conflict", "correction identifier already used")
                return item
            if conn.execute(
                "SELECT 1 FROM remnexa_speech_jobs_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s",
                (*self.scope, edit.request_id),
            ).fetchone():
                raise_fault(
                    "memory.conflict", "correction identifier is a speech request"
                )
            if self._latest(conn, asset_id) != edit.expected_revision:
                raise_fault("memory.conflict", "transcript revision changed")
            original = self._read(conn, asset_id, edit.expected_revision)
            result = SpeechResult.model_validate(
                original.result.model_copy(
                    update={"segments": edit.segments}
                ).model_dump()
            )
            transcript = Transcript(
                asset_id=asset_id,
                revision=edit.expected_revision + 1,
                result=result,
                recorded_at=datetime.now(UTC),
                actor=context.actor,
                origin="source_correction",
                request_id=edit.request_id,
            )
            self._append(conn, context, transcript, fingerprint)
            return transcript

    def search(self, query: str, after: str) -> tuple[TranscriptHit, ...]:
        """Search latest visible revisions by literal substring; no semantic claim."""
        if not 2 <= len(query) <= 128 or "\x00" in query:
            raise_fault("memory.invalid", "search requires 2 to 128 characters")
        with self.scoped.connection(self.ns.scope) as conn:
            # A bounded page of matched assets; stable asset cursor for later pages.
            rows = conn.execute(
                "SELECT t.body FROM remnexa_transcripts_v1 t "
                "JOIN remnexa_assets_v1 a USING(tenant_id,namespace_key) "
                "WHERE t.tenant_id=%s AND t.namespace_key=%s "
                "AND a.identifier=t.asset_id "
                "AND a.state='ready' AND (%s OR a.object_keys<@%s::text[]) "
                "AND t.asset_id>%s AND t.revision=(SELECT max(v.revision) FROM "
                "remnexa_transcripts_v1 v WHERE v.tenant_id=t.tenant_id AND "
                "v.namespace_key=t.namespace_key AND v.asset_id=t.asset_id) "
                "AND EXISTS(SELECT 1 FROM "
                "jsonb_array_elements(t.body->'result'->'segments') s "
                "WHERE strpos(lower(s->>'text'),lower(%s))>0) "
                "ORDER BY t.asset_id LIMIT 10",
                (*self.scope, *self.visibility, after, query),
            ).fetchall()
        hits = []
        for row in rows:
            transcript = Transcript.model_validate(row[0])
            for index, segment in enumerate(transcript.result.segments):
                if query.lower() in segment.text.lower():
                    hits.append(
                        TranscriptHit(
                            transcript=transcript.evidence,
                            audio=transcript.result.source,
                            segment_index=index,
                            segment=segment,
                        )
                    )
                    break
        return tuple(hits)

    def verify(self, source: EvidenceRef) -> Freshness:
        """Corrections supersede freshness without silently rewriting old evidence."""
        if (
            source.source != "remnexa-transcript"
            or not source.revision.isascii()
            or not source.revision.isdecimal()
            or len(source.revision) > 10
            or not 1 <= int(source.revision) <= 2147483647
        ):
            return "unknown"
        try:
            with self.scoped.connection(self.ns.scope) as conn:
                item = self._read(conn, source.ref, int(source.revision))
                latest = self._latest(conn, source.ref)
        except FaultError as exc:
            if exc.fault.type == "memory.denied":
                return "denied"
            raise
        return (
            "current"
            if item.evidence == source and item.revision == latest
            else "stale"
        )
