"""Exact text of one ready original version, for background claim extraction."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Final

from brain_memory.domain.work import WorkError

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

MAX_TEXT_BYTES: Final = 2 * 1024 * 1024


class PostgresAssetText:
    """Reads verified bytes only when the original still has the queued checksum."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Bind the trusted namespace at composition time."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def text(self, subject: str, version: str) -> str:
        """UTF-8 text of the asset, or a non-retryable ``WorkError``."""
        with self.scoped.connection(self.ns.scope) as conn:
            row = conn.execute(
                "SELECT state,manifest->>'sha256',(manifest->>'size')::bigint "
                "FROM remnexa_assets_v1 WHERE tenant_id=%s AND namespace_key=%s "
                "AND identifier=%s",
                (*self.scope, subject),
            ).fetchone()
            if row is None or row[0] != "ready" or row[1] != version:
                raise WorkError("source_changed", retryable=False)
            if row[2] is None or row[2] > MAX_TEXT_BYTES:
                raise WorkError("source_too_large", retryable=False)
            parts = conn.execute(
                "SELECT data FROM remnexa_asset_chunks_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s ORDER BY part_index",
                (*self.scope, subject),
            ).fetchall()
        data = b"".join(bytes(part[0]) for part in parts)
        if hashlib.sha256(data).hexdigest() != version:
            raise WorkError("source_changed", retryable=False)
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError as error:
            raise WorkError("source_not_utf8", retryable=False) from error
