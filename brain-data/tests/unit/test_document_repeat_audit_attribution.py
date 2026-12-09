"""Регрессия fix-раунда 1 CH-024 (Minor-1 REVIEW.md): аудит повтора честен.

Сценарий ревьюера, воспроизведённый рантаймом: идемпотентный повтор ingest
того же содержимого из ДРУГОГО зарегистрированного источника. Артефакт
(immutable, content-addressed) сохраняет первоначальную атрибуцию, но
аудит-запись повтора обязана нести ФАКТИЧЕСКИЕ ``source_id``/``filename``
текущего запроса + отметку ``idempotent_repeat`` и ``document_id``-ссылку
на существующий артефакт — история не лжёт о том, кто и откуда принёс
документ повторно.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from _document_fixtures import build_harness, document_manifest, minimal_csv

if TYPE_CHECKING:
    from pathlib import Path


def test_repeat_audit_attributes_actual_request_source(tmp_path: Path) -> None:
    """Повтор контента из второго источника: в аудите второй source_id и факт повтора.

    WHEN документ принят из src_docs (f.csv), затем те же байты приходят из
    другого зарегистрированного источника src_other под именем g.csv — THEN
    возвращается существующий артефакт (тот же document_id, атрибуция артефакта
    неизменна — immutability) — AND аудит повтора несёт фактические
    source_id='src_other'/filename='g.csv', инициатора запроса,
    idempotent_repeat=true и document_id существующего артефакта.
    """
    harness = build_harness(tmp_path)
    harness.registry.register(document_manifest("src_other", "tenant_docs"))
    payload = minimal_csv()

    first = harness.ingestor.ingest("src_docs", "f.csv", payload, harness.context)
    repeat = harness.ingestor.ingest("src_other", "g.csv", payload, harness.context)

    # Идемпотентность и immutability: тот же артефакт, атрибуция первоначальная.
    assert repeat.document_id == first.document_id
    assert repeat.source_id == "src_docs"
    assert repeat.filename == "f.csv"
    scope = harness.registry.scope
    assert [a.document_id for a in harness.catalog.query(scope)] == [first.document_id]

    records = harness.audit.read(scope)
    assert len(records) == 2
    original_record, repeat_record = records

    # Первый ingest: фактическая атрибуция первого запроса, не повтор.
    assert original_record.after is not None
    assert original_record.after["source_id"] == "src_docs"
    assert original_record.after["filename"] == "f.csv"
    assert original_record.after["idempotent_repeat"] is False

    # Аудит повтора: ФАКТИЧЕСКИЙ источник/имя/инициатор текущего запроса +
    # отметка повтора и ссылка на существующий артефакт (document_id).
    assert repeat_record.after is not None
    assert repeat_record.after["source_id"] == "src_other"
    assert repeat_record.after["filename"] == "g.csv"
    assert repeat_record.after["idempotent_repeat"] is True
    assert repeat_record.after["document_id"] == first.document_id
    assert repeat_record.after["checksum"] == first.checksum
    assert repeat_record.object_id == first.document_id
    assert repeat_record.actor == "doc_admin"
    assert repeat_record.result == "success"
