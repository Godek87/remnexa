"""Тест 4.4 CH-024: каждый заявленный формат принимается, чужой отвергается.

Ровно один тест на Scenario «Каждый заявленный формат принимается, чужой
отвергается» (Req «Формат из allowlist и проверяется по содержимому», spec.md
CH-024). Фикстуры — настоящие минимальные файлы шести семейств
(``_document_fixtures``): валидные сигнатуры PDF/PNG/JPEG, DOCX/XLSX —
минимальный zip с OOXML-структурой, валидные UTF-8 CSV/MD.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _document_fixtures import (
    build_harness,
    minimal_csv,
    minimal_docx,
    minimal_jpeg,
    minimal_md,
    minimal_pdf,
    minimal_png,
    minimal_xlsx,
)
from brain_fabric import FaultError

if TYPE_CHECKING:
    from pathlib import Path


def test_each_declared_format_accepted_foreign_rejected(tmp_path: Path) -> None:
    """Scenario: Каждый заявленный формат принимается, чужой отвергается.

    WHEN принимаются валидные образцы всех шести семейств форматов, а затем файл
    вне allowlist и файл с расширением .pdf, но не-PDF содержимым — THEN все
    валидные образцы дают артефакты с корректным ``media_type`` — AND оба
    невалидных отвергнуты ``ingestion.unsupported_format`` без записи в
    каталог/хранилище.
    """
    accepted = build_harness(tmp_path / "accepted")
    samples: list[tuple[str, bytes, str]] = [
        ("contract.pdf", minimal_pdf(), "application/pdf"),
        (
            "letter.docx",
            minimal_docx(),
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ),
        (
            "budget.xlsx",
            minimal_xlsx(),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ),
        ("orders.csv", minimal_csv(), "text/csv"),
        ("readme.md", minimal_md(), "text/markdown"),
        ("pixel.png", minimal_png(), "image/png"),
        ("photo.jpg", minimal_jpeg(), "image/jpeg"),
    ]
    for filename, payload, expected_media_type in samples:
        artifact = accepted.ingestor.ingest(
            "src_docs", filename, payload, accepted.context
        )
        assert artifact.media_type == expected_media_type, filename
        assert artifact.size_bytes == len(payload)
    assert len(accepted.catalog.query(accepted.registry.scope)) == len(samples)

    # Невалидные — на чистом стенде: после отказов каталог и хранилище ПУСТЫ.
    rejected = build_harness(tmp_path / "rejected")

    # Файл вне allowlist (расширение не из шести семейств).
    with pytest.raises(FaultError) as excinfo:
        rejected.ingestor.ingest(
            "src_docs", "malware.exe", b"MZ\x90\x00", rejected.context
        )
    assert excinfo.value.fault.type == "ingestion.unsupported_format"

    # Расширение .pdf, но содержимое — не PDF (несоответствие заявленному типу).
    with pytest.raises(FaultError) as excinfo:
        rejected.ingestor.ingest(
            "src_docs", "fake.pdf", b"plain text, not a pdf", rejected.context
        )
    assert excinfo.value.fault.type == "ingestion.unsupported_format"

    assert rejected.catalog.query(rejected.registry.scope) == []
    assert rejected.stored_files() == []
