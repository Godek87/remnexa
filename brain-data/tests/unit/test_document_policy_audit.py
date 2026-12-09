"""Тест 4.5 CH-024: deny политики не оставляет содержимого, allow аудируется.

Ровно один тест на Scenario «Deny политики не оставляет содержимого, allow
аудируется» (Req «Провенанс полон, ingest аудируем, policy применяется»,
spec.md CH-024).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from _document_fixtures import build_harness, minimal_csv
from brain_fabric import FaultError

if TYPE_CHECKING:
    from pathlib import Path


def test_policy_deny_leaves_no_payload_allow_is_audited(tmp_path: Path) -> None:
    """Scenario: Deny политики не оставляет содержимого, allow аудируется.

    WHEN политика запрещает ingest для данного контекста — THEN операция
    отвергается, payload не сохраняется ни в каталоге, ни в хранилище;
    denied-аудит записан — AND при allow артефакт создан, аудит содержит
    источник, инициатора, ``document_id`` и checksum.
    """
    payload = minimal_csv()

    # Deny: политика запрещает арендатора (pre_action, CH-003).
    denied = build_harness(
        tmp_path / "denied",
        tenant_id="tenant_denied",
        denied_tenants=("tenant_denied",),
    )
    with pytest.raises(FaultError) as excinfo:
        denied.ingestor.ingest("src_docs", "report.csv", payload, denied.context)
    assert excinfo.value.fault.type == "policy.decision_missing"

    # Payload не сохранён нигде: ни файла в хранилище, ни строки каталога.
    assert denied.stored_files() == []
    assert denied.catalog.query(denied.registry.scope) == []

    # Denied-аудит записан: решение deny зафиксировано с причиной политики.
    denied_records = denied.audit.read(denied.registry.scope)
    assert len(denied_records) == 1
    denied_record = denied_records[0]
    assert denied_record.result == "denied"
    assert denied_record.object_type == "document"
    assert denied_record.after is not None
    assert denied_record.after["decision"] == "deny"
    assert denied_record.after["policy_id"] == "ch024"

    # Allow: артефакт создан, аудит полон (источник/инициатор/id/checksum).
    allowed = build_harness(tmp_path / "allowed")
    artifact = allowed.ingestor.ingest(
        "src_docs", "report.csv", payload, allowed.context
    )
    records = allowed.audit.read(allowed.registry.scope)
    assert len(records) == 1
    record = records[0]
    assert record.result == "success"
    assert record.actor == "doc_admin"
    assert record.object_type == "document"
    assert record.object_id == artifact.document_id
    assert record.after is not None
    assert record.after["source_id"] == "src_docs"
    assert record.after["document_id"] == artifact.document_id
    assert record.after["checksum"] == artifact.checksum
    assert record.after["filename"] == "report.csv"
    assert record.context.actor == "doc_admin"
