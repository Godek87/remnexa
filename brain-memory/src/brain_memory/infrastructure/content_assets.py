"""Transactional chunk storage and bounded streaming verification."""

from __future__ import annotations

import codecs
import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.content import (
    CHUNK_BYTES,
    AssetInput,
    AssetStatus,
    TextPart,
    digest,
)
from brain_memory.domain.text_parts import TextPartitioner
from brain_memory.infrastructure.content_base import ContentDatabase
from brain_memory.infrastructure.work_store import CLAIMABLE_MEDIA, enqueue_if_installed

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.domain.context import BrainContext


class PostgresAssets(ContentDatabase):
    """One atomic database boundary avoids acknowledged orphan blob references."""

    def begin(self, identifier: str, manifest: AssetInput) -> AssetStatus:
        """Reserve namespace bytes before accepting any upload data."""
        self._allowed(manifest.objects)
        producer = self._producer()
        fingerprint = digest(manifest.model_dump_json().encode())
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            existing = conn.execute(
                (
                    "SELECT fingerprint,producer,state FROM remnexa_assets_v1 "
                    "WHERE tenant_id=%s AND namespace_key=%s AND "
                    "identifier=%s"
                ),
                (*self.scope, identifier),
            ).fetchone()
            if existing is not None:
                if existing != (fingerprint, producer, "uploading") and existing != (
                    fingerprint,
                    producer,
                    "ready",
                ):
                    raise_fault("memory.conflict", "upload identifier cannot be reused")
                return self._asset(conn, identifier, writing=True)
            self._reserve(conn, manifest.size)
            conn.execute(
                (
                    "INSERT INTO remnexa_assets_v1 "
                    "VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb,'uploading',%s)"
                ),
                (
                    *self.scope,
                    identifier,
                    producer,
                    fingerprint,
                    [o.key for o in manifest.objects],
                    manifest.model_dump_json(),
                    datetime.now(UTC),
                ),
            )
            return self._asset(conn, identifier, writing=True)

    def status(self, identifier: str) -> AssetStatus:
        """Return the durable receipt and explicitly separate processing state."""
        with self.scoped.connection(self.ns.scope) as conn:
            return self._asset(conn, identifier)

    def put_chunk(self, identifier: str, index: int, data: bytes) -> None:
        """Accept exact retries, including after a lost finalization response."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            asset = self._asset(conn, identifier, writing=True)
            expected = min(CHUNK_BYTES, asset.manifest.size - index * CHUNK_BYTES)
            if (
                index < 0
                or index >= asset.manifest.chunk_count
                or len(data) != expected
            ):
                raise_fault("memory.invalid", "chunk position or size invalid")
            row = conn.execute(
                (
                    "SELECT sha256 FROM remnexa_asset_chunks_v1 WHERE "
                    "tenant_id=%s AND namespace_key=%s AND identifier=%s AND "
                    "part_index=%s"
                ),
                (*self.scope, identifier, index),
            ).fetchone()
            checksum = digest(data)
            if row is not None:
                if row[0] != checksum:
                    raise_fault("memory.conflict", "chunk already has different bytes")
                return
            if asset.state != "uploading":
                raise_fault("memory.conflict", "ready asset is immutable")
            conn.execute(
                "INSERT INTO remnexa_asset_chunks_v1 VALUES(%s,%s,%s,%s,%s,%s)",
                (*self.scope, identifier, index, data, checksum),
            )

    def finalize(self, context: BrainContext, identifier: str) -> AssetStatus:
        """Verify all parts and atomically save manifest windows and ready pointer."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._lock(conn)
            asset = self._asset(conn, identifier, writing=True)
            if asset.state == "ready":
                return asset
            if asset.received != tuple(range(asset.manifest.chunk_count)):
                raise_fault(
                    "memory.conflict", "upload is incomplete; resume missing parts"
                )
            self._verify_stream(conn, asset)
            conn.execute(
                (
                    "UPDATE remnexa_assets_v1 SET state='ready' WHERE "
                    "tenant_id=%s AND namespace_key=%s AND identifier=%s"
                ),
                (*self.scope, identifier),
            )
            ready = self._asset(conn, identifier, writing=True)
            if ready.evidence is None:
                raise_fault("memory.unavailable", "ready evidence missing")
            self._intent(conn, context, "asset", ready.evidence)
            if ready.manifest.media_type in CLAIMABLE_MEDIA:
                enqueue_if_installed(
                    conn, self.scope, identifier, ready.manifest.sha256
                )
            return ready

    def _verify_stream(self, conn: psycopg.Connection, asset: AssetStatus) -> None:
        checksum = hashlib.sha256()
        decoder = codecs.getincrementaldecoder("utf-8")("strict")
        partitioner = TextPartitioner()
        with conn.cursor(name="content_original") as cursor:
            cursor.itersize = 1
            cursor.execute(
                (
                    "SELECT part_index,data,sha256 FROM "
                    "remnexa_asset_chunks_v1 WHERE tenant_id=%s AND "
                    "namespace_key=%s AND identifier=%s ORDER BY part_index"
                ),
                (*self.scope, asset.identifier),
            )
            for index, data, sha256 in cursor:
                chunk = bytes(data)
                if digest(chunk) != sha256:
                    raise_fault("memory.invalid", "stored chunk integrity failed")
                checksum.update(chunk)
                if index == 0:
                    self._signature(asset.manifest, chunk)
                if asset.manifest.is_text:
                    try:
                        text = decoder.decode(
                            chunk, final=index == asset.manifest.chunk_count - 1
                        )
                    except UnicodeError:
                        raise_fault("memory.invalid", "original is not valid UTF-8")
                    if "\x00" in text:
                        raise_fault("memory.invalid", "NUL text is not supported")
                    self._save_parts(
                        conn,
                        asset.identifier,
                        partitioner.feed(
                            text, final=index == asset.manifest.chunk_count - 1
                        ),
                    )
        if checksum.hexdigest() != asset.manifest.sha256:
            raise_fault("memory.invalid", "whole original checksum mismatch")

    @staticmethod
    def _signature(manifest: AssetInput, data: bytes) -> None:
        signatures = {
            "application/pdf": b"%PDF-",
            "image/png": b"\x89PNG\r\n\x1a\n",
            "image/jpeg": b"\xff\xd8\xff",
            "audio/wav": b"RIFF",
            "audio/webm": b"\x1a\x45\xdf\xa3",
        }
        expected = signatures.get(manifest.media_type)
        if expected is not None and not data.startswith(expected):
            raise_fault("memory.invalid", "declared MIME signature mismatch")
        # Signature checks are not a full decoder, antivirus or media analyzer.

    def _save_parts(
        self, conn: psycopg.Connection, identifier: str, parts: tuple[TextPart, ...]
    ) -> None:
        for part in parts:
            conn.execute(
                (
                    "INSERT INTO remnexa_text_parts_v1 "
                    "VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb)"
                ),
                (
                    *self.scope,
                    identifier,
                    part.index,
                    part.start,
                    part.end,
                    part.model_dump_json(),
                ),
            )

    def chunk(self, identifier: str, index: int) -> bytes:
        """Read bounded verified bytes only after full original completion."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._ready_asset(conn, identifier)
            row = conn.execute(
                (
                    "SELECT data,sha256 FROM remnexa_asset_chunks_v1 WHERE "
                    "tenant_id=%s AND namespace_key=%s AND identifier=%s AND "
                    "part_index=%s"
                ),
                (*self.scope, identifier, index),
            ).fetchone()
        if row is None:
            raise_fault("memory.invalid", "chunk index unavailable")
        data = bytes(row[0])
        if digest(data) != row[1]:
            raise_fault("memory.unavailable", "original integrity failed")
        return data

    def parts(self, identifier: str, after: int) -> tuple[TextPart, ...]:
        """Use keyset pagination over immutable original windows."""
        with self.scoped.connection(self.ns.scope) as conn:
            self._ready_asset(conn, identifier)
            rows = conn.execute(
                (
                    "SELECT body FROM remnexa_text_parts_v1 WHERE "
                    "tenant_id=%s AND namespace_key=%s AND identifier=%s AND "
                    "part_index>%s ORDER BY part_index LIMIT 20"
                ),
                (*self.scope, identifier, after),
            ).fetchall()
        return tuple(TextPart.model_validate(r[0]) for r in rows)
