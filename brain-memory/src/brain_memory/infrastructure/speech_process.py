"""Pinned local process runner; no shell, remote URLs or inherited credentials."""

from __future__ import annotations

import hashlib
import os
import subprocess
from pathlib import Path
from typing import Self

from pydantic import Field, model_validator

from brain_memory.domain.content import Digest
from brain_memory.domain.models import MemoryModel
from brain_memory.domain.speech import SpeechError


class PinnedFile(MemoryModel):
    """Operator-controlled absolute local file with an expected byte digest."""

    path: Path
    sha256: Digest

    @model_validator(mode="after")
    def absolute(self) -> Self:
        """Reject relative paths before any subprocess can be constructed."""
        if not self.path.is_absolute():
            raise ValueError("speech runtime requires an absolute path")
        return self

    def verify(self, *, executable: bool = False) -> Path:
        """Verify a regular bounded file without trusting filename or model label."""
        try:
            path = self.path.resolve(strict=True)
            if not path.is_file() or not 1 <= path.stat().st_size <= 2147483648:
                raise SpeechError("unavailable")
            if executable and not os.access(path, os.X_OK):
                raise SpeechError("unavailable")
            with path.open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            if actual != self.sha256:
                raise SpeechError("unavailable")
        except OSError:
            raise SpeechError("unavailable") from None
        return path


class LocalSpeechConfig(MemoryModel):
    """Optional explicit runtime; no network download or arbitrary extra arguments."""

    executable: PinnedFile
    ffmpeg: PinnedFile
    ffprobe: PinnedFile
    model: PinnedFile
    runtime_version: str = Field(min_length=1, max_length=128)
    model_name: str = Field(min_length=1, max_length=128)
    model_revision: str = Field(min_length=1, max_length=128)
    threads: int = Field(default=4, ge=1, le=8)
    timeout_seconds: int = Field(default=180, ge=1, le=600)
    decode_timeout_seconds: int = Field(default=30, ge=1, le=60)


def run_local(
    arguments: list[str],
    directory: Path,
    timeout: int,
    *,
    output: Path | None = None,
) -> None:
    """Run one reviewed command with a timeout and no user text in diagnostics."""
    try:
        with (output or Path(os.devnull)).open("wb") as stream:
            if output is not None:
                output.chmod(0o600)
            result = subprocess.run(  # noqa: S603 -- args are built from closed DTOs.
                arguments,
                cwd=directory,
                env={"PATH": "/usr/bin:/bin", "LC_ALL": "C", "TMPDIR": str(directory)},
                stdin=subprocess.DEVNULL,
                stdout=stream,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=timeout,
            )
        if result.returncode != 0:
            raise SpeechError("failed")
    except subprocess.TimeoutExpired:
        raise SpeechError("timeout") from None
    except OSError:
        raise SpeechError("unavailable") from None


def read_bounded(path: Path, limit: int) -> bytes:
    """Read a bounded provider artifact before JSON parsing."""
    try:
        with path.open("rb") as stream:
            body = stream.read(limit + 1)
        if len(body) > limit:
            raise SpeechError("limit")
        return body
    except OSError:
        raise SpeechError("failed") from None
