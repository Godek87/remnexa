"""Тест 4.2 CH-024: повторный ingest идемпотентен, перезапись невыразима.

Ровно один тест на Scenario «Повторный ingest идемпотентен, перезапись
невыразима» (Req «Документ — immutable, content-addressed, с checksum»,
spec.md CH-024).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from _document_fixtures import build_harness, minimal_csv

from brain_data import document_checksum

if TYPE_CHECKING:
    from pathlib import Path


def test_repeated_ingest_idempotent_overwrite_inexpressible(tmp_path: Path) -> None:
    """Scenario: Повторный ingest идемпотентен, перезапись невыразима.

    WHEN один и тот же файл принимается дважды, затем под тем же именем приходит
    другое содержимое — THEN первые два дают один ``document_id`` (без дубля в
    каталоге и хранилище); третье — новый ``document_id``; прежний артефакт
    бит-в-бит неизменен — AND каталог содержит оба артефакта с независимыми
    провенансами.
    """
    harness = build_harness(tmp_path)
    payload = minimal_csv()

    first = harness.ingestor.ingest("src_docs", "report.csv", payload, harness.context)
    second = harness.ingestor.ingest("src_docs", "report.csv", payload, harness.context)

    # Один document_id, без дубля: одна строка каталога, один файл содержимого.
    assert first.document_id == second.document_id == document_checksum(payload)
    scope = harness.registry.scope
    assert [a.document_id for a in harness.catalog.query(scope)] == [first.document_id]
    content_files = [p for p in harness.stored_files() if p.name == "content.bin"]
    assert len(content_files) == 1

    # То же имя, другое содержимое → НОВЫЙ артефакт (перезапись невыразима).
    other_payload = b"id,name\n3,carol\n"
    third = harness.ingestor.ingest(
        "src_docs", "report.csv", other_payload, harness.context
    )
    assert third.document_id == document_checksum(other_payload)
    assert third.document_id != first.document_id

    # Прежний артефакт бит-в-бит неизменен: и через fetch, и в самом хранилище.
    fetched = harness.ingestor.fetch(first.document_id, harness.context)
    assert fetched is not None
    assert fetched.content == payload
    original_file = next(
        p
        for p in harness.stored_files()
        if p.name == "content.bin" and first.document_id in str(p.parent)
    )
    assert original_file.read_bytes() == payload

    # Каталог содержит оба артефакта с независимыми провенансами.
    stored = {a.document_id: a for a in harness.catalog.query(scope)}
    assert set(stored) == {first.document_id, third.document_id}
    assert (
        stored[first.document_id].provenance.created_at
        != stored[third.document_id].provenance.created_at
    )
    assert stored[first.document_id].checksum != stored[third.document_id].checksum
