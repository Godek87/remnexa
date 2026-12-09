"""Тест 4.3 CH-024 (НЕГАТИВНЫЙ): повреждённый артефакт не выдаётся.

Ровно один тест на Scenario «Повреждённый артефакт не выдаётся» (Req
«Документ — immutable, content-addressed, с checksum», spec.md CH-024).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _document_fixtures import build_harness, minimal_csv, minimal_md
from brain_fabric import FaultError

if TYPE_CHECKING:
    from pathlib import Path


def test_corrupted_artifact_is_not_served(tmp_path: Path) -> None:
    """Scenario: Повреждённый артефакт не выдаётся.

    WHEN байты хранимого документа подменены/повреждены, затем запрашивается
    ``fetch`` — THEN выдача отвергается ``BrainFault`` типа
    ``ingestion.checksum_mismatch`` — битый документ не попадает в discovery —
    AND неповреждённый документ выдаётся штатно.
    """
    harness = build_harness(tmp_path)
    corrupted_payload = minimal_csv()
    intact_payload = minimal_md()

    corrupted = harness.ingestor.ingest(
        "src_docs", "orders.csv", corrupted_payload, harness.context
    )
    intact = harness.ingestor.ingest(
        "src_docs", "notes.md", intact_payload, harness.context
    )

    # Подмена байтов хранимого документа (отравление под тем же адресом).
    stored_file = next(
        p
        for p in harness.stored_files()
        if p.name == "content.bin" and corrupted.document_id in str(p.parent)
    )
    stored_file.write_bytes(b"id,name\n666,mallory\n")

    with pytest.raises(FaultError) as excinfo:
        harness.ingestor.fetch(corrupted.document_id, harness.context)
    assert excinfo.value.fault.type == "ingestion.checksum_mismatch"

    # Неповреждённый документ выдаётся штатно, checksum сходится.
    fetched = harness.ingestor.fetch(intact.document_id, harness.context)
    assert fetched is not None
    assert fetched.content == intact_payload
    assert fetched.artifact.document_id == intact.document_id
    assert fetched.artifact.checksum == intact.checksum
