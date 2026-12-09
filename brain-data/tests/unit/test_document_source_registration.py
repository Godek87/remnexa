"""Тест 4.1 CH-024: ingest только из зарегистрированного активного источника.

Ровно один тест на Scenario «Ingest только из зарегистрированного активного
источника» (Req «Документ-источник регистрируется в реестре CH-007», spec.md
CH-024). Порядок доказывается поведенчески: payload намеренно невалидного
формата — незарегистрированный/DISABLED источник отвергается фолтом реестра
CH-007 (``source.not_registered``), а не ``ingestion.unsupported_format``,
значит отказ происходит ДО какого-либо обращения к содержимому.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _document_fixtures import build_harness, document_manifest, minimal_csv
from brain_fabric import FaultError

from brain_data import document_checksum

if TYPE_CHECKING:
    from pathlib import Path


def test_ingest_only_from_registered_active_source(tmp_path: Path) -> None:
    """Scenario: Ingest только из зарегистрированного активного источника.

    WHEN ingest вызывается для незарегистрированного либо DISABLED источника —
    THEN операция отвергается фолтом реестра CH-007 до чтения payload, артефакт
    не создаётся — AND после регистрации активного документ-источника ingest
    проходит.
    """
    harness = build_harness(tmp_path, register=False)
    garbage = b"\x00\x01not-a-document"

    # Незарегистрированный источник: фолт реестра CH-007 — не unsupported_format,
    # т.е. до содержимого дело не дошло; ни хранилище, ни каталог не тронуты.
    with pytest.raises(FaultError) as excinfo:
        harness.ingestor.ingest("src_docs", "report.csv", garbage, harness.context)
    assert excinfo.value.fault.type == "source.not_registered"
    assert harness.stored_files() == []
    assert harness.catalog.query(harness.registry.scope) == []

    # DISABLED источник отвергается так же — активной записи реестра нет.
    harness.registry.register(
        document_manifest("src_docs", "tenant_docs", status="DISABLED")
    )
    with pytest.raises(FaultError) as excinfo:
        harness.ingestor.ingest("src_docs", "report.csv", garbage, harness.context)
    assert excinfo.value.fault.type == "source.not_registered"
    assert harness.stored_files() == []
    assert harness.catalog.query(harness.registry.scope) == []

    # После регистрации активного документ-источника ingest проходит.
    harness.registry.register(
        document_manifest("src_docs", "tenant_docs", status="REGISTERED")
    )
    payload = minimal_csv()
    artifact = harness.ingestor.ingest(
        "src_docs", "report.csv", payload, harness.context
    )
    assert artifact.document_id == document_checksum(payload)
    assert artifact.source_id == "src_docs"
    assert artifact.media_type == "text/csv"
    assert [a.document_id for a in harness.catalog.query(harness.registry.scope)] == [
        artifact.document_id
    ]
