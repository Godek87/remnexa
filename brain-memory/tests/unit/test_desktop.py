from __future__ import annotations

import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from brain_memory.domain.activity import ActivityInput, ObjectRef, ProducerPolicy
from brain_memory.domain.desktop import DesktopError
from brain_memory.infrastructure.desktop_outbox import SQLiteDesktopOutbox
from brain_memory.infrastructure.macos_foreground import MacOSForeground

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.application.desktop_ports import DesktopOutbox, ForegroundSource


def event(stream: str, sequence: int) -> ActivityInput:
    return ActivityInput(
        event_id=f"desktop:{stream}:{sequence}",
        event_type="desktop.application_observed",
        occurred_at=datetime(2026, 10, 24, tzinfo=UTC),
        stream_id=stream,
        sequence=sequence,
        objects=(ObjectRef(kind="application", identifier="com.example.Work"),),
    )


def test_d02_closed_probe_output_and_missing_application() -> None:
    probe: ForegroundSource = MacOSForeground(lambda: b'{"bundle_id":null}')
    assert probe.sample().bundle_id is None
    for raw in (
        b'{"bundle_id":"com.example.App","window":"secret"}',
        b'{"bundle_id":"https://private/?token=hidden"}',
        b"not json",
        b"x" * 4097,
    ):
        with pytest.raises(DesktopError, match="invalid_probe") as caught:

            def output(value: bytes = raw) -> bytes:
                return value

            MacOSForeground(output).sample()
        assert "secret" not in str(caught.value)
        assert caught.value.__cause__ is None


def test_d04_new_process_reads_exact_ids_and_explicit_purge(tmp_path: Path) -> None:
    directory = tmp_path / "queue"
    outbox: DesktopOutbox = SQLiteDesktopOutbox(directory, "a" * 64)
    original = outbox.append(event)
    code = (
        "from pathlib import Path; import sys;"
        "from brain_memory.infrastructure.desktop_outbox import SQLiteDesktopOutbox;"
        "q=SQLiteDesktopOutbox(Path(sys.argv[1]),'a'*64);"
        "print(q.pending()[0].model_dump_json())"
    )
    result = subprocess.run(  # noqa: S603 -- fixed test program and private fixture path.
        [sys.executable, "-c", code, str(directory)],
        check=True,
        capture_output=True,
        text=True,
    )
    assert ActivityInput.model_validate_json(result.stdout) == original
    assert outbox.purge() == 1
    assert outbox.status().discarded == 1
    assert outbox.append(event).sequence == original.sequence + 1


def test_d05_binding_and_private_filesystem(tmp_path: Path) -> None:
    directory = tmp_path / "queue"
    SQLiteDesktopOutbox(directory, "a" * 64).append(event)
    with pytest.raises(DesktopError, match="binding_changed"):
        SQLiteDesktopOutbox(directory, "b" * 64)
    assert len(SQLiteDesktopOutbox(directory, "a" * 64).pending()) == 1
    alias = tmp_path / "alias"
    alias.symlink_to(directory, target_is_directory=True)
    with pytest.raises(DesktopError, match="unavailable"):
        SQLiteDesktopOutbox(alias, "a" * 64)
    assert directory.stat().st_mode & 0o777 == 0o700
    assert (directory / "outbox.sqlite3").stat().st_mode & 0o777 == 0o600


def test_d06_concurrent_sequence_and_capacity_preserve_originals(
    tmp_path: Path,
) -> None:
    outbox = SQLiteDesktopOutbox(tmp_path / "queue", "a" * 64)
    with ThreadPoolExecutor(max_workers=4) as pool:
        result = list(pool.map(lambda _: outbox.append(event), range(40)))
    assert sorted(e.sequence for e in result) == list(range(1, 41))
    for _ in range(460):
        outbox.append(event)
    before = outbox.status()
    with pytest.raises(DesktopError, match="queue_full"):
        outbox.append(event)
    assert outbox.status() == before
    assert before.pending == 500
    assert len(outbox.pending()) == 20
    assert "password" not in json.dumps([e.model_dump_json() for e in result])


def test_d07_observation_cannot_certify_business_success() -> None:
    with pytest.raises(ValidationError):
        ProducerPolicy(
            identifier="desktop",
            version="1",
            origin="desktop",
            event_types=("task.completed",),
        )
    for origin in ("browser", "cli"):
        with pytest.raises(ValidationError):
            ProducerPolicy(
                identifier="not-desktop",
                version="1",
                origin=origin,
                event_types=("desktop.application_observed",),
            )
