"""Versioned original content; metadata never grants access or proves identity."""

from __future__ import annotations

import base64
import binascii
import hashlib
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from brain_memory.domain.activity import ObjectRef
from brain_memory.domain.models import EvidenceRef, MemoryModel

type ContentId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,96}$")]
type Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
type ContentAction = Literal[
    "content_ingest", "content_read", "content_erase", "content_process"
]
type MediaType = Literal[
    "text/plain",
    "text/markdown",
    "text/csv",
    "application/json",
    "application/octet-stream",
    "application/pdf",
    "image/png",
    "image/jpeg",
    "audio/wav",
    "audio/mpeg",
    "audio/webm",
    "video/mp4",
]
CHUNK_BYTES = 65536
ASSET_BYTES = 268435456
NAMESPACE_BYTES = 1073741824
PART_BYTES = 3000


def digest(data: bytes) -> str:
    """Return the original byte digest without normalization."""
    return hashlib.sha256(data).hexdigest()


class ContentBinding(MemoryModel):
    """Operator configuration, separate from untrusted content metadata."""

    producer: ContentId | None = None
    all_objects: bool = False
    objects: tuple[ObjectRef, ...] = Field(default=(), max_length=100)


class AssetInput(MemoryModel):
    """Immutable upload manifest; original size includes every UTF-8 byte."""

    media_type: MediaType
    size: int = Field(ge=1, le=ASSET_BYTES, strict=True)
    sha256: Digest
    objects: tuple[ObjectRef, ...] = Field(min_length=1, max_length=8)
    captured_at: AwareDatetime
    language: str | None = Field(default=None, pattern=r"^[a-zA-Z-]{2,35}$")

    @property
    def chunk_count(self) -> int:
        """Compute the required fixed-size chunks, including the last remainder."""
        return (self.size + CHUNK_BYTES - 1) // CHUNK_BYTES

    @property
    def is_text(self) -> bool:
        """Identify UTF-8 extraction support; JSON is retained as text, not executed."""
        return (
            self.media_type.startswith("text/") or self.media_type == "application/json"
        )


class ChunkInput(MemoryModel):
    """A bounded chunk with explicit byte checksum; no implicit base64 coercion."""

    data_base64: str = Field(min_length=4, max_length=87384)
    sha256: Digest

    def decode(self) -> bytes:
        """Reject malformed encoding, invalid size and digest before persistence."""
        try:
            data = base64.b64decode(self.data_base64, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise ValueError("invalid base64 chunk") from exc
        if not 1 <= len(data) <= CHUNK_BYTES or digest(data) != self.sha256:
            raise ValueError("invalid chunk size or checksum")
        return data


class AssetStatus(MemoryModel):
    """Original receipt and processing status are intentionally separate."""

    identifier: ContentId
    manifest: AssetInput
    state: Literal["uploading", "ready"]
    received: tuple[int, ...] = Field(max_length=4096)
    recorded_at: AwareDatetime
    processing: Literal["waiting_for_original", "text_manifest_ready", "unavailable"]
    evidence: EvidenceRef | None = None


class TextPart(MemoryModel):
    """Stable interval in the original, using Unicode code points, not bytes."""

    index: int = Field(ge=0)
    start: int = Field(ge=0)
    end: int = Field(ge=1)
    text: str = Field(min_length=1, max_length=PART_BYTES)
    sha256: Digest
    offset_unit: Literal["unicode_code_point"] = "unicode_code_point"
    processor: Literal["utf8-sentences-v1"] = "utf8-sentences-v1"


class ContentQuote(MemoryModel):
    """Exact interval citations collapse overlap onto the parent original."""

    source: EvidenceRef
    start: int = Field(ge=0)
    end: int = Field(ge=1)
    quote: str = Field(min_length=1, max_length=4096)

    @model_validator(mode="after")
    def check_interval(self) -> Self:
        """Require the provided quote to cover exactly one bounded interval."""
        if self.end - self.start != len(self.quote):
            raise ValueError("quote length differs from code-point interval")
        return self


class MessageInput(MemoryModel):
    """Source-reported conversation data; author is not an authenticated person."""

    conversation_id: ContentId
    thread_id: ContentId
    revision: int = Field(ge=1, le=2147483647, strict=True)
    actor_kind: Literal["human", "agent", "system", "tool"]
    author: ContentId
    participants: tuple[ContentId, ...] = Field(min_length=1, max_length=100)
    recipients: tuple[ContentId, ...] = Field(default=(), max_length=100)
    sent_at: AwareDatetime
    edited_at: AwareDatetime | None = None
    reply_to: ContentId | None = None
    text: str | None = Field(default=None, min_length=1, max_length=12000)
    text_asset: EvidenceRef | None = None
    attachments: tuple[EvidenceRef, ...] = Field(default=(), max_length=16)
    objects: tuple[ObjectRef, ...] = Field(min_length=1, max_length=8)

    @model_validator(mode="after")
    def validate_message(self) -> Self:
        """Check bounded original data and require conversation object authority."""
        if (self.text is None) == (self.text_asset is None):
            raise ValueError("supply text or text_asset")
        if self.text is not None and (
            len(self.text.encode()) > 32768 or "\x00" in self.text
        ):
            raise ValueError("inline text requires valid bounded PostgreSQL UTF-8")
        if self.author not in self.participants or not set(self.recipients) <= set(
            self.participants
        ):
            raise ValueError("author and recipients must be reported participants")
        if ObjectRef(kind="conversation", identifier=self.conversation_id).key not in {
            o.key for o in self.objects
        }:
            raise ValueError("conversation object required")
        if self.revision > 1 and self.edited_at is None:
            raise ValueError("edits require edited_at")
        if self.edited_at is not None and self.edited_at < self.sent_at:
            raise ValueError("edit precedes source message")
        if len(self.model_dump_json().encode()) > 65536:
            raise ValueError("message metadata exceeds 64 KiB")
        return self


class MessageOriginal(MemoryModel):
    """Immutable original revision with server actor and recording time."""

    identifier: ContentId
    producer: ContentId
    actor: str
    recorded_at: AwareDatetime
    payload: MessageInput
    identity_basis: Literal["source_reported"] = "source_reported"

    @property
    def evidence(self) -> EvidenceRef:
        """Bind evidence to the exact stored original including its revision."""
        return EvidenceRef(
            source="remnexa-message",
            ref=self.identifier,
            revision=str(self.payload.revision),
            sha256=digest(self.model_dump_json().encode()),
        )
