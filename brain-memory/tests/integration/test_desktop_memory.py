from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError

from brain_memory.domain.activity import ActivityBatch, ActivityReceipt
from brain_memory.domain.desktop import DesktopError
from tests.desktop_support import CONFIG, DesktopCustomer, Source

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


pytestmark = pytest.mark.integration


@pytest.fixture
def customer(tmp_path: Path) -> Iterator[DesktopCustomer]:
    c = DesktopCustomer(tmp_path / "desktop-customer")
    yield c
    c.cleanup()


def test_d01_disabled_and_excluded_sources_do_not_enter_spool(
    customer: DesktopCustomer,
    tmp_path: Path,
) -> None:
    source = Source()
    capture = customer.capture(
        tmp_path / "queue", source, CONFIG.model_copy(update={"enabled": False})
    )
    with pytest.raises(DesktopError, match="disabled"):
        capture.sample()
    assert source.calls == 0
    for bundle, expected in ((None, "no_application"), ("com.private.App", "excluded")):
        capture = customer.capture(tmp_path / "queue", Source(bundle))
        assert capture.sample() == expected
    assert capture.outbox.status().pending == 0


def test_d03_d04_postgres_commit_restart_receipt_and_no_attention_claim(
    customer: DesktopCustomer,
    tmp_path: Path,
) -> None:
    capture = customer.capture(tmp_path / "queue")
    assert capture.sample() == "queued"
    original = capture.outbox.pending()[0]
    # Server committed, but the producer died before persisting acknowledgement.
    receipt = capture.memory.ingest(ActivityBatch(events=(original,)))[0]
    assert receipt.status == "accepted"
    customer.runtime = customer.restart()
    resumed = customer.capture(tmp_path / "queue")
    assert resumed.outbox.pending() == (original,)
    assert resumed.flush() == 1
    assert resumed.outbox.status().pending == 0
    assert receipt.identifier is not None
    auditor = customer.runtime.activity(customer.runtime.access("auditor", "work"))
    saved = auditor.read(receipt.identifier)
    assert saved is not None
    assert saved.authority == "desktop_observation"
    assert saved.person_id is None
    assert saved.payload == original
    assert (
        resumed.memory.ingest(ActivityBatch(events=(original,)))[0].status
        == "duplicate"
    )
    assert (
        customer.runtime.activity(customer.runtime.access("otherop", "other")).read(
            receipt.identifier
        )
        is None
    )


def test_d04_mismatched_receipt_cannot_discard_original(
    customer: DesktopCustomer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    capture = customer.capture(tmp_path / "queue")
    capture.sample()
    original = capture.outbox.pending()

    def wrong(batch: ActivityBatch) -> tuple[ActivityReceipt, ...]:
        return (
            ActivityReceipt(
                event_id="another", status="accepted", identifier="unrelated", ordinal=1
            ),
        )

    monkeypatch.setattr(capture.memory, "ingest", wrong)
    with pytest.raises(DesktopError, match="receipt_mismatch"):
        capture.flush()
    assert capture.outbox.pending() == original


def test_d05_current_key_revoked_during_probe_stops_capture(
    customer: DesktopCustomer,
    tmp_path: Path,
) -> None:
    def revoke() -> None:
        (customer.directory / "secrets/producer-hash").unlink()

    source = Source(after=revoke)
    capture = customer.capture(tmp_path / "queue", source)
    with pytest.raises(FaultError):
        capture.sample()
    assert source.calls == 1
    assert capture.outbox.status().pending == 0
    with pytest.raises(FaultError):
        capture.sample()
    assert source.calls == 1


def test_d05_erased_original_never_reappears_from_pending_queue(
    customer: DesktopCustomer,
    tmp_path: Path,
) -> None:
    capture = customer.capture(tmp_path / "queue")
    capture.sample()
    events = capture.outbox.pending()
    receipt = capture.memory.ingest(ActivityBatch(events=events))[0]
    assert receipt.identifier is not None
    operator = customer.runtime.activity(customer.runtime.access("operator", "work"))
    operator.erase(receipt.identifier)
    with pytest.raises(DesktopError, match="delivery_rejected"):
        capture.flush()
    assert capture.outbox.pending() == events
    assert operator.read(receipt.identifier) is None
