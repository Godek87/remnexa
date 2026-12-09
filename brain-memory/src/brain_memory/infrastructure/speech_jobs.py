"""Fenced PostgreSQL speech work; inference runs outside database transactions."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.domain.fault import raise_fault
from pydantic import ValidationError

from brain_memory.domain.speech import SpeechInput
from brain_memory.domain.transcripts import (
    SpeechJob,
    SpeechLease,
    SpeechRequest,
    Transcript,
)
from brain_memory.infrastructure.transcript_store import PostgresTranscripts

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.speech import SpeechResult


class PostgresSpeech(PostgresTranscripts):
    """Bounded jobs with explicit retries; workers cannot widen original access."""

    def request(self, identifier: str, payload: SpeechRequest) -> SpeechJob:
        """Persist a request for a ready original belonging to this producer."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            original = self._asset(conn, payload.asset_id, writing=True)
            if original.evidence is None:
                raise_fault("memory.conflict", "audio original is not complete")
            try:
                request = SpeechInput.model_validate(
                    {
                        "source": original.evidence,
                        "media_type": original.manifest.media_type,
                        "size": original.manifest.size,
                        "language": payload.language,
                    }
                )
            except ValidationError:
                raise_fault("memory.invalid", "unsupported audio format or size")
            prior = conn.execute(
                "SELECT body FROM remnexa_speech_jobs_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s",
                (*self.scope, identifier),
            ).fetchone()
            if prior:
                job = SpeechJob.model_validate(prior[0])
                if job.request != request:
                    raise_fault(
                        "memory.conflict", "speech request identifier already used"
                    )
                return job
            if conn.execute(
                "SELECT 1 FROM remnexa_transcripts_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND request_id=%s",
                (*self.scope, identifier),
            ).fetchone():
                raise_fault("memory.conflict", "speech request identifier already used")
            count = conn.execute(
                "SELECT count(*) FROM (SELECT 1 FROM remnexa_speech_jobs_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s LIMIT 1000) q",
                self.scope,
            ).fetchone()
            if count and count[0] >= 1000:
                raise_fault("memory.limit", "speech request budget exhausted")
            job = SpeechJob(
                identifier=identifier, request=request, status="queued", attempts=0
            )
            conn.execute(
                "INSERT INTO remnexa_speech_jobs_v1 "
                "(tenant_id,namespace_key,identifier,asset_id,producer,body,status) "
                "VALUES(%s,%s,%s,%s,%s,%s::jsonb,'queued')",
                (
                    *self.scope,
                    identifier,
                    payload.asset_id,
                    self._producer(),
                    job.model_dump_json(),
                ),
            )
            return job

    def _job(self, conn: psycopg.Connection, identifier: str) -> SpeechJob:
        row = conn.execute(
            "SELECT body FROM remnexa_speech_jobs_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND identifier=%s",
            (*self.scope, identifier),
        ).fetchone()
        if row is None:
            raise_fault("memory.denied", "speech request unavailable")
        job = SpeechJob.model_validate(row[0])
        self._ready_asset(conn, job.request.source.ref)
        return job

    def job(self, identifier: str) -> SpeechJob:
        """Require current original visibility even for old processing statuses."""
        with self.scoped.connection(self.ns.scope) as conn:
            return self._job(conn, identifier)

    def retry(self, identifier: str) -> SpeechJob:
        """Requeue only a failed owner request, at most three inference attempts."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            job = self._job(conn, identifier)
            self._asset(conn, job.request.source.ref, writing=True)
            if job.status not in {"failed", "unavailable"} or job.attempts >= 3:
                raise_fault("memory.conflict", "speech request cannot be retried")
            job = job.model_copy(update={"status": "queued", "error": None})
            self._write(conn, job)
            return job

    def _write(self, conn: psycopg.Connection, job: SpeechJob) -> None:
        conn.execute(
            "UPDATE remnexa_speech_jobs_v1 SET body=%s::jsonb,status=%s,"
            "attempts=%s WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s",
            (
                job.model_dump_json(),
                job.status,
                job.attempts,
                *self.scope,
                job.identifier,
            ),
        )

    def claim(self) -> SpeechLease | None:
        """Claim one job or recover its expired lease, without an unbounded worker."""
        if not self.binding.all_objects:
            raise_fault(
                "memory.denied", "speech worker requires namespace object scope"
            )
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            row = conn.execute(
                "SELECT body FROM remnexa_speech_jobs_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND (status='queued' OR "
                "(status='processing' AND lease_until<clock_timestamp())) "
                "ORDER BY identifier LIMIT 1 FOR UPDATE",
                self.scope,
            ).fetchone()
            if row is None:
                return None
            job = SpeechJob.model_validate(row[0])
            self._ready_asset(conn, job.request.source.ref)
            if job.attempts >= 3:
                self._write(
                    conn, job.model_copy(update={"status": "failed", "error": "failed"})
                )
                return None
            job = job.model_copy(
                update={"status": "processing", "attempts": job.attempts + 1}
            )
            token = uuid4().hex
            self._write(conn, job)
            conn.execute(
                "UPDATE remnexa_speech_jobs_v1 SET lease=%s,"
                "lease_until=clock_timestamp()+interval '15 minutes' "
                "WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s",
                (token, *self.scope, job.identifier),
            )
            return SpeechLease(job=job, token=token)

    def _fence(self, conn: psycopg.Connection, lease: SpeechLease) -> SpeechJob:
        row = conn.execute(
            "SELECT body FROM remnexa_speech_jobs_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND identifier=%s AND lease=%s "
            "AND lease_until>clock_timestamp()",
            (*self.scope, lease.job.identifier, lease.token),
        ).fetchone()
        if row is None:
            raise_fault("memory.conflict", "speech lease expired or source erased")
        job = SpeechJob.model_validate(row[0])
        original = self._ready_asset(conn, job.request.source.ref)
        if original.evidence != job.request.source:
            raise_fault("memory.conflict", "speech original changed")
        return job

    def finish(
        self, context: BrainContext, lease: SpeechLease, result: SpeechResult
    ) -> Transcript:
        """Commit one source-linked revision and pointer under the current lease."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            job = self._fence(conn, lease)
            if (
                result.source != job.request.source
                or result.language != job.request.language
            ):
                raise_fault(
                    "memory.invalid", "speech result does not match the original"
                )
            if job.status == "completed" and job.revision is not None:
                prior = self._read(conn, result.source.ref, job.revision)
                if prior.result != result:
                    raise_fault("memory.conflict", "completed speech result changed")
                return prior
            if job.status != "processing":
                raise_fault("memory.conflict", "speech request is not processing")
            transcript = Transcript(
                asset_id=result.source.ref,
                revision=self._latest(conn, result.source.ref) + 1,
                result=result,
                recorded_at=datetime.now(UTC),
                actor=context.actor,
                origin="asr",
                request_id=job.identifier,
            )
            self._append(conn, context, transcript)
            self._write(
                conn,
                job.model_copy(
                    update={
                        "status": "completed",
                        "revision": transcript.revision,
                        "error": None,
                    }
                ),
            )
            return transcript

    def fail(self, lease: SpeechLease, code: str) -> None:
        """Record a sanitized failure; an expired/replaced worker cannot overwrite."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            job = self._fence(conn, lease)
            if job.status != "processing":
                raise_fault("memory.conflict", "speech request is not processing")
            failed = SpeechJob.model_validate(
                job.model_copy(
                    update={
                        "status": "unavailable" if code == "unavailable" else "failed",
                        "error": code,
                    }
                ).model_dump()
            )
            self._write(conn, failed)
