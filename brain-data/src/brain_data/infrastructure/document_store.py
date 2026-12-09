"""Файловое immutable-хранилище документов (infrastructure, CH-024).

Прецедент ``FileArtifactStore`` ML-005: путь content-addressed, checksum
считается при записи и хранится рядом (``checksum.txt``), перезапись
невыразима — мутирующих операций над существующим адресом нет по конструкции.
Layout tenant-скоуп: ``<root>/<tenant_id>/documents/<document_id>/``
(``content.bin`` + ``checksum.txt``); ``document_id`` — sha256 содержимого,
поэтому «другое содержимое под тем же адресом» отвергается как повреждение.
Выход пути за корень тенанта отвергается (path traversal, стандарт §15).
"""

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

from brain_data.domain.document import document_checksum

if TYPE_CHECKING:
    from pathlib import Path

    from brain_fabric.domain.scope import TenantScope

_CONTENT_FILE = "content.bin"
_CHECKSUM_FILE = "checksum.txt"


class FileDocumentStore:
    """Файловая реализация порта ``DocumentStore`` (LOCAL/SOVEREIGN, ML-005-форма).

    Идемпотентность по построению: повторный ``put`` того же содержимого
    попадает в тот же content-address и не пишет второй копии; существующий
    адрес при этом сверяется — расхождение означает повреждение.
    """

    def __init__(self, root: Path) -> None:
        """Принимает корень хранилища явной зависимостью (стандарт §6)."""
        self._root = root

    def put(self, scope: TenantScope | None, document_id: str, payload: bytes) -> str:
        """Пишет содержимое под content-address тенанта; checksum — при записи.

        Гонка двух записей одного адреса безопасна: создание каталога атомарно
        (``exist_ok=False``), проигравший сверяет существующий адрес — то же
        содержимое по построению.

        Args:
            scope: скоуп арендатора (обязателен).
            document_id: content-address — sha256 hex содержимого.
            payload: байты документа.

        Returns:
            Абсолютный путь записанного файла содержимого.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — адрес выходит за корень тенанта;
                ``ingestion.checksum_mismatch`` — payload не соответствует
                адресу либо существующий адрес повреждён/неполон.
        """
        checked = require_scope(scope)
        actual = document_checksum(payload)
        if actual != document_id:
            raise_fault(
                "ingestion.checksum_mismatch",
                f"содержимое не соответствует content-address {document_id!r} "
                f"(фактический sha256 {actual!r}) — запись отвергнута",
            )
        base = self._document_path(checked, document_id)
        if not base.exists():
            try:
                base.mkdir(parents=True, exist_ok=False)
            except FileExistsError:
                # Гонка двух put одного адреса: содержимое то же по построению —
                # проигравший сверяет существующую запись ниже.
                return str(self._verified_content(base, document_id))
            (base / _CONTENT_FILE).write_bytes(payload)
            (base / _CHECKSUM_FILE).write_text(f"{document_id}\n", encoding="utf-8")
            return str(base / _CONTENT_FILE)
        return str(self._verified_content(base, document_id))

    def load(self, scope: TenantScope | None, document_id: str) -> bytes:
        """Читает содержимое адреса, сверив sha256 с записанным checksum.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — адрес выходит за корень тенанта;
                ``ingestion.checksum_mismatch`` — артефакт неполон либо байты
                повреждены/подменены (битый документ не выдаётся).
        """
        checked = require_scope(scope)
        base = self._document_path(checked, document_id)
        return self._verified_content(base, document_id).read_bytes()

    def _verified_content(self, base: Path, document_id: str) -> Path:
        """Сверяет существующий адрес: полнота файлов и sha256 содержимого.

        Raises:
            FaultError: ``ingestion.checksum_mismatch`` — файлы адреса
                отсутствуют (частичная запись) либо фактический sha256 не
                совпадает с checksum, записанным при записи.
        """
        content_path = base / _CONTENT_FILE
        checksum_path = base / _CHECKSUM_FILE
        if not content_path.exists() or not checksum_path.exists():
            raise_fault(
                "ingestion.checksum_mismatch",
                f"адрес {document_id!r} существует, но артефакт неполон "
                "(частичная запись) — содержимое невосстановимо",
            )
        stored = checksum_path.read_text(encoding="utf-8").strip()
        actual = document_checksum(content_path.read_bytes())
        if actual != stored or stored != document_id:
            raise_fault(
                "ingestion.checksum_mismatch",
                f"checksum документа {document_id!r} не совпадает: записан "
                f"{stored!r}, фактический {actual!r} — документ повреждён "
                "или подменён",
            )
        return content_path

    def _document_path(self, scope: TenantScope, document_id: str) -> Path:
        """Строит адрес под корнем тенанта и отвергает выход за него (§15).

        Raises:
            FaultError: ``scope.escalation_denied`` — ``document_id`` (например
                через ``..`` или абсолютный сегмент) выходит за
                ``<root>/<tenant>/documents``.
        """
        documents_root = (self._root / scope.tenant_id / "documents").resolve()
        base = (self._root / scope.tenant_id / "documents" / document_id).resolve()
        if base == documents_root or base.parent != documents_root:
            raise_fault(
                "scope.escalation_denied",
                f"адрес документа {document_id!r} выходит за корень тенанта "
                f"{scope.tenant_id!r} — доступ вне скоупа запрещён",
            )
        return base


__all__ = ["FileDocumentStore"]
