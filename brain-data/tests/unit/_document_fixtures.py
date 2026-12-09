"""Фикстуры CH-024: настоящие минимальные файлы шести семейств + стенд ingest.

Файлы-минимумы честные (задача 4.4): валидные сигнатуры PDF/PNG/JPEG (PNG — с
корректными CRC чанков), DOCX/XLSX — минимальный zip с обязательной
OOXML-структурой (``[Content_Types].xml`` + ``word/document.xml`` /
``xl/workbook.xml``), CSV/MD — валидный UTF-8 (MD — с кириллицей, кодировка
проверяется по-настоящему).
"""

from __future__ import annotations

import io
import struct
import zipfile
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import TYPE_CHECKING

from brain_fabric import (
    BrainProvenance,
    InMemoryAuditStore,
    PolicyRuntime,
    create_root_context,
)

from brain_data import (
    DocumentIngestor,
    FileDocumentStore,
    InMemoryDocumentCatalogStore,
    InMemorySourceStore,
    SourceManifest,
    SourceRegistry,
)

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

    from brain_fabric import BrainContext

    from brain_data import SourceStatus

T0 = datetime(2026, 9, 7, 12, 0, 0, tzinfo=UTC)

_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


class StepClock:
    """Возрастающие моменты — провенансы артефактов различимы и наблюдаемы."""

    def __init__(self, start: datetime = T0) -> None:
        self._start = start
        self._ticks = count()

    def now(self) -> datetime:
        return self._start + timedelta(seconds=next(self._ticks))


def _png_chunk(kind: bytes, data: bytes) -> bytes:
    """Собирает PNG-чанк с длиной и корректным CRC32 (честный формат)."""
    crc = zlib.crc32(kind + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", crc)


def minimal_png() -> bytes:
    """Настоящий минимальный PNG: 1x1 grayscale, IHDR/IDAT/IEND с CRC."""
    ihdr = struct.pack(">IIBBBBB", 1, 1, 8, 0, 0, 0, 0)
    idat = zlib.compress(b"\x00\x00")
    return (
        _PNG_SIGNATURE
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", idat)
        + _png_chunk(b"IEND", b"")
    )


def minimal_jpeg() -> bytes:
    """Минимальный JPEG: SOI + валидный APP0/JFIF-сегмент + EOI."""
    app0 = b"\xff\xe0\x00\x10JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00"
    return b"\xff\xd8" + app0 + b"\xff\xd9"


def minimal_pdf() -> bytes:
    """Минимальный PDF: сигнатура %PDF-, каталог/страница, трейлер, %%EOF."""
    return (
        b"%PDF-1.4\n"
        b"1 0 obj<</Type/Catalog/Pages 2 0 R>>endobj\n"
        b"2 0 obj<</Type/Pages/Kids[3 0 R]/Count 1>>endobj\n"
        b"3 0 obj<</Type/Page/Parent 2 0 R/MediaBox[0 0 612 792]>>endobj\n"
        b"trailer<</Root 1 0 R/Size 4>>\n"
        b"%%EOF\n"
    )


def _zip_bytes(members: dict[str, str]) -> bytes:
    """Собирает настоящий zip (сигнатура PK) с заданными членами."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    return buffer.getvalue()


def minimal_docx() -> bytes:
    """Минимальный DOCX: zip c [Content_Types].xml и word/document.xml."""
    return _zip_bytes(
        {
            "[Content_Types].xml": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Types xmlns="
                '"http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="rels" ContentType='
                '"application/vnd.openxmlformats-package.relationships+xml"/>'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Override PartName="/word/document.xml" ContentType='
                '"application/vnd.openxmlformats-officedocument'
                '.wordprocessingml.document.main+xml"/>'
                "</Types>"
            ),
            "_rels/.rels": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Relationships xmlns="
                '"http://schemas.openxmlformats.org/package/2006/relationships">'
                '<Relationship Id="rId1" Type='
                '"http://schemas.openxmlformats.org/officeDocument/2006'
                '/relationships/officeDocument" Target="word/document.xml"/>'
                "</Relationships>"
            ),
            "word/document.xml": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<w:document xmlns:w="
                '"http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
                "<w:body><w:p/></w:body></w:document>"
            ),
        }
    )


def minimal_xlsx() -> bytes:
    """Минимальный XLSX: zip c [Content_Types].xml и xl/workbook.xml."""
    return _zip_bytes(
        {
            "[Content_Types].xml": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Types xmlns="
                '"http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="rels" ContentType='
                '"application/vnd.openxmlformats-package.relationships+xml"/>'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Override PartName="/xl/workbook.xml" ContentType='
                '"application/vnd.openxmlformats-officedocument'
                '.spreadsheetml.sheet.main+xml"/>'
                "</Types>"
            ),
            "_rels/.rels": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Relationships xmlns="
                '"http://schemas.openxmlformats.org/package/2006/relationships">'
                '<Relationship Id="rId1" Type='
                '"http://schemas.openxmlformats.org/officeDocument/2006'
                '/relationships/officeDocument" Target="xl/workbook.xml"/>'
                "</Relationships>"
            ),
            "xl/workbook.xml": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<workbook xmlns="
                '"http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                "<sheets/></workbook>"
            ),
        }
    )


def minimal_csv() -> bytes:
    """Минимальный валидный CSV (UTF-8)."""
    return b"id,name\n1,alice\n2,bob\n"


def minimal_md() -> bytes:
    """Минимальный валидный Markdown (UTF-8 с кириллицей)."""
    return "# Отчёт\n\nПервый принятый документ.\n".encode()


def document_manifest(
    source_id: str,
    tenant_id: str,
    *,
    status: SourceStatus = "REGISTERED",
) -> SourceManifest:
    """Строит манифест документ-источника (kind=document, CH-024 поверх CH-007)."""
    return SourceManifest(
        source_id=source_id,
        tenant_id=tenant_id,
        kind="document",
        mode="SNAPSHOT",
        credential_ref="doc_uploads",
        status=status,
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T0,
        ),
    )


@dataclass(frozen=True)
class DocumentHarness:
    """Собранный стенд ingest: ingestor + его порты и контекст арендатора."""

    ingestor: DocumentIngestor
    registry: SourceRegistry
    catalog: InMemoryDocumentCatalogStore
    audit: InMemoryAuditStore
    context: BrainContext
    storage_root: Path

    def stored_files(self) -> list[Path]:
        """Возвращает все файлы файлового хранилища (пусто = payload не сохранён)."""
        if not self.storage_root.exists():
            return []
        return sorted(p for p in self.storage_root.rglob("*") if p.is_file())


def build_harness(
    tmp_path: Path,
    *,
    tenant_id: str = "tenant_docs",
    source_id: str = "src_docs",
    register: bool = True,
    status: SourceStatus = "REGISTERED",
    denied_tenants: Iterable[str] = (),
) -> DocumentHarness:
    """Собирает стенд CH-024: реестр CH-007 + policy CH-003 + файловое хранилище.

    Args:
        tmp_path: корень временных каталогов теста.
        tenant_id: арендатор контекста/скоупа.
        source_id: идентификатор документ-источника.
        register: регистрировать ли источник (False — «незарегистрированный»).
        status: статус регистрируемого источника (DISABLED для 4.1).
        denied_tenants: tenant-level запреты политики (deny для 4.5).
    """
    context = create_root_context(tenant_id=tenant_id, actor="doc_admin")
    registry = SourceRegistry(
        context=context,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=StepClock(),
    )
    if register:
        registry.register(document_manifest(source_id, tenant_id, status=status))
    audit = InMemoryAuditStore()
    catalog = InMemoryDocumentCatalogStore()
    storage_root = tmp_path / "doc_store"
    ingestor = DocumentIngestor(
        registry=registry,
        policy_runtime=PolicyRuntime(policy_id="ch024", denied_tenants=denied_tenants),
        store=FileDocumentStore(storage_root),
        catalog=catalog,
        audit=audit,
        clock=StepClock(),
    )
    return DocumentHarness(
        ingestor=ingestor,
        registry=registry,
        catalog=catalog,
        audit=audit,
        context=context,
        storage_root=storage_root,
    )
