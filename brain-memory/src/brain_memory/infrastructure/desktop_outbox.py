"""Private bounded SQLite spool; canonical originals still live in Memory."""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_memory.domain.activity import ActivityInput
from brain_memory.domain.desktop import DesktopError, DesktopQueueState

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path


class SQLiteDesktopOutbox:
    """Serialize writers and bind every access to the original source identity."""

    def __init__(self, directory: Path, binding: str, first_sequence: int = 1) -> None:
        """Open a private spool, refusing symlinks, unsafe modes and rebinding.

        Raises:
            DesktopError: Invalid binding, unsafe directory or changed identity.
            OSError: Private filesystem cannot be opened.
            sqlite3.Error: Local durable queue is unavailable.
        """
        if len(binding) != 64 or any(c not in "0123456789abcdef" for c in binding):
            raise DesktopError("binding_changed")
        if not 1 <= first_sequence <= 9223372036854775806:
            raise DesktopError("invalid_policy")
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = directory.lstat()
        if directory.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise DesktopError("unavailable")
        self.path, self.binding = directory / "outbox.sqlite3", binding
        descriptor = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(descriptor)
            if info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise DesktopError("unavailable")
        finally:
            os.close(descriptor)
        with self._connection(check=False) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS metadata"
                "(id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT NOT NULL,"
                " stream TEXT NOT NULL, next_sequence INTEGER NOT NULL,"
                " discarded INTEGER NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS queue"
                "(sequence INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL,"
                " payload TEXT NOT NULL, bytes INTEGER NOT NULL)"
            )
            conn.execute(
                "INSERT OR IGNORE INTO metadata VALUES(1,?,?,?,0)",
                (binding, uuid4().hex, first_sequence),
            )
            self._check(conn)

    @contextmanager
    def _connection(self, *, check: bool = True) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=5)
        try:
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("BEGIN IMMEDIATE")
            if check:
                self._check(conn)
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _check(self, conn: sqlite3.Connection) -> None:
        row = conn.execute("SELECT binding FROM metadata WHERE id=1").fetchone()
        if row is None or row[0] != self.binding:
            raise DesktopError("binding_changed")

    def append(self, build: Callable[[str, int], ActivityInput]) -> ActivityInput:
        """Atomically allocate/persist; never evict a previously queued original.

        Raises:
            DesktopError: Capacity exhausted, binding changed or invalid event.
            sqlite3.Error: The local transaction could not commit.
        """
        with self._connection() as conn:
            row = conn.execute(
                "SELECT stream,next_sequence FROM metadata WHERE id=1"
            ).fetchone()
            if row is None:
                raise DesktopError("unavailable")
            stream, sequence = str(row[0]), int(row[1])
            event = build(stream, sequence)
            if event.stream_id != stream or event.sequence != sequence:
                raise DesktopError("invalid_policy")
            encoded = event.model_dump_json()
            count, size = conn.execute(
                "SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM queue"
            ).fetchone()
            if count >= 500 or size + len(encoded.encode()) > 1048576:
                raise DesktopError("queue_full")
            conn.execute(
                "INSERT INTO queue VALUES(?,?,?,?)",
                (sequence, event.event_id, encoded, len(encoded.encode())),
            )
            conn.execute("UPDATE metadata SET next_sequence=next_sequence+1 WHERE id=1")
        return event

    def pending(self) -> tuple[ActivityInput, ...]:
        """Return at most twenty original payloads without allocating new IDs."""
        with self._connection() as conn:
            rows = conn.execute(
                "SELECT payload FROM queue ORDER BY sequence LIMIT 20"
            ).fetchall()
        return tuple(ActivityInput.model_validate_json(row[0]) for row in rows)

    def acknowledge(self, events: tuple[ActivityInput, ...]) -> None:
        """Acknowledge exact originals; concurrently acknowledged IDs are harmless.

        Raises:
            DesktopError: Stored content differs from the acknowledged original.
            sqlite3.Error: The acknowledgement transaction could not commit.
        """
        with self._connection() as conn:
            for event in events:
                row = conn.execute(
                    "SELECT payload FROM queue WHERE event_id=?", (event.event_id,)
                ).fetchone()
                if row is not None and row[0] != event.model_dump_json():
                    raise DesktopError("receipt_mismatch")
            conn.executemany(
                "DELETE FROM queue WHERE event_id=?", ((e.event_id,) for e in events)
            )

    def status(self) -> DesktopQueueState:
        """Return payload capacity and durable sequence/discard counters."""
        with self._connection() as conn:
            count, size = conn.execute(
                "SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM queue"
            ).fetchone()
            row = conn.execute(
                "SELECT next_sequence,discarded FROM metadata WHERE id=1"
            ).fetchone()
            if row is None:
                raise DesktopError("unavailable")
            return DesktopQueueState(
                pending=count,
                payload_bytes=size,
                next_sequence=row[0],
                discarded=row[1],
            )

    def purge(self) -> int:
        """Explicitly delete pending events, retaining sequence and discard count."""
        with self._connection() as conn:
            count = int(conn.execute("SELECT COUNT(*) FROM queue").fetchone()[0])
            conn.execute("DELETE FROM queue")
            conn.execute(
                "UPDATE metadata SET discarded=discarded+? WHERE id=1", (count,)
            )
        return count
