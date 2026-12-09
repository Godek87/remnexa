"""Authorized speech orchestration over content and transcription ports."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.speech import SpeechError

if TYPE_CHECKING:
    from brain_memory.application.content import ContentMemory
    from brain_memory.application.speech_ports import TranscriptionProvider
    from brain_memory.application.transcript_ports import TranscriptStore
    from brain_memory.domain.models import EvidenceRef, Freshness
    from brain_memory.domain.transcripts import (
        SpeechJob,
        SpeechRequest,
        Transcript,
        TranscriptEdit,
        TranscriptHit,
    )


class SpeechMemory:
    """Originals stay durable when the optional ASR provider is absent or fails."""

    def __init__(
        self,
        content: ContentMemory,
        store: TranscriptStore,
        provider: TranscriptionProvider | None,
    ) -> None:
        """Receive existing authorization/content and independent typed ports."""
        self.content, self.store, self.provider = content, store, provider

    def request(self, identifier: str, payload: SpeechRequest) -> SpeechJob:
        """Require explicit original-owner ingestion authority."""
        self.content.authorize("content_ingest")
        return self.store.request(identifier, payload)

    def job(self, identifier: str) -> SpeechJob:
        """Revalidate current authority before returning processing metadata."""
        self.content.authorize("content_read")
        result = self.store.job(identifier)
        self.content.authorize("content_read")
        return result

    def retry(self, identifier: str) -> SpeechJob:
        """Retry failed work explicitly without weakening the attempt budget."""
        self.content.authorize("content_ingest")
        return self.store.retry(identifier)

    def read(self, asset_id: str, revision: int) -> Transcript:
        """Historical transcript reads still obey current source permissions."""
        self.content.authorize("content_read")
        result = self.store.read(asset_id, revision)
        self.content.authorize("content_read")
        return result

    def correct(self, asset_id: str, edit: TranscriptEdit) -> Transcript:
        """Append a reviewed version only under the original producer's authority."""
        self.content.authorize("content_ingest")
        return self.store.correct(self.content.context, asset_id, edit)

    def search(self, query: str, after: str) -> tuple[TranscriptHit, ...]:
        """Return original-backed lexical matches without a model-generated answer."""
        self.content.authorize("content_read")
        result = self.store.search(query, after)
        self.content.authorize("content_read")
        return result

    def process_one(self) -> SpeechJob | None:
        """Process one fenced request; no network services or implicit retry loop."""
        self.content.authorize("content_process")
        self.content.authorize("content_read")
        lease = self.store.claim()
        if lease is None:
            return None
        try:
            if self.provider is None:
                raise SpeechError("unavailable")
            source = lease.job.request.source
            original = self.content.status(source.ref)
            if original.evidence != source:
                raise_fault("memory.conflict", "speech original changed")
            with TemporaryDirectory(prefix="remnexa-speech-source-") as folder:
                path = Path(folder) / "original.audio"
                with path.open("xb") as output:
                    path.chmod(0o600)
                    for index in range(original.manifest.chunk_count):
                        output.write(self.content.chunk(source.ref, index))
                self.content.authorize("content_process")
                result = self.provider.transcribe(path, lease.job.request)
                self.content.authorize("content_process")
                self.content.status(source.ref)
                self.store.finish(self.content.context, lease, result)
        except SpeechError as exc:
            self.content.authorize("content_process")
            self.store.fail(lease, exc.code)
        return self.job(lease.job.identifier)

    def verify(self, source: EvidenceRef) -> Freshness:
        """Check current source access even when verifying a historical citation."""
        self.content.authorize("content_read")
        result = self.store.verify(source)
        self.content.authorize("content_read")
        return result
