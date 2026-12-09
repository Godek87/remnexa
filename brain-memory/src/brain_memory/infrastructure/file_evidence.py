"""Проверка явно разрешённых локальных доказательств по точному SHA-256."""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from brain_fabric.application.identity import PermissionChecker
    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.models import EvidenceRef, Freshness


@dataclass(frozen=True, slots=True)
class EvidenceFile:
    """Доверенный manifest; пользовательский документ не создаёт эту запись."""

    relative_path: str
    revision: str
    permission: str


class FileEvidenceVerifier:
    """Явный allowlist файлов; нет сканирования диска или доступа к URL."""

    def __init__(
        self,
        root: Path,
        files: dict[tuple[str, str], EvidenceFile],
        permissions: PermissionChecker,
        *,
        scope: TenantScope,
        max_bytes: int = 1_048_576,
    ) -> None:
        """Фиксирует root и manifest; бюджет не превращается в current."""
        if max_bytes < 1:
            raise ValueError("positive file budget required")
        self._scope = scope
        self._root = root.resolve(strict=True)
        self._files = dict(files)
        self._permissions = permissions
        self._max_bytes = max_bytes

    def verify(self, context: BrainContext, source: EvidenceRef) -> Freshness:
        """Повторно проверяет grant и исходные bytes; ссылки/oversize закрыты."""
        if TenantScope.from_context(context) != self._scope:
            return "denied"
        entry = self._files.get((source.source, source.ref))
        if entry is None:
            return "unknown"
        if not self._allowed(context, entry):
            return "denied"
        if entry.revision != source.revision:
            return "stale"
        try:
            data = self._read(entry.relative_path)
        except OSError:
            return "unknown"
        if data is None:
            return "unknown"
        if not self._allowed(context, entry):
            return "denied"
        return (
            "current" if hashlib.sha256(data).hexdigest() == source.sha256 else "stale"
        )

    def _allowed(self, context: BrainContext, entry: EvidenceFile) -> bool:
        decision = self._permissions.check(context, entry.permission)
        return (
            decision.kind == "allow"
            and decision.principal_id == context.actor
            and decision.permission == entry.permission
        )

    def _read(self, relative: str) -> bytes | None:
        path = Path(relative)
        if path.is_absolute() or ".." in path.parts or not path.parts:
            return None
        descriptors: list[int] = []
        try:
            descriptor = os.open(
                self._root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            )
            descriptors.append(descriptor)
            for part in path.parts[:-1]:
                descriptor = os.open(
                    part,
                    os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                    dir_fd=descriptor,
                )
                descriptors.append(descriptor)
            descriptor = os.open(
                path.parts[-1],
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=descriptor,
            )
            descriptors.append(descriptor)
            import stat

            if not stat.S_ISREG(os.fstat(descriptor).st_mode):
                return None
            with os.fdopen(os.dup(descriptor), "rb") as stream:
                data = stream.read(self._max_bytes + 1)
            return data if len(data) <= self._max_bytes else None
        finally:
            for descriptor in reversed(descriptors):
                os.close(descriptor)
