"""DocumentIngestor — входная дверь документов (application, CH-024).

Документ-источник живёт ПОВЕРХ реестра CH-007 (переиспользование, не
дублирование): регистрация — обычный ``SourceManifest`` с ``kind="document"``;
перед ingest вызывается ``authorize_operation('document_ingest')`` — фолты
реестра (``source.not_registered`` / ``source.mode_violation``) отвергают
операцию ДО какого-либо обращения к содержимому. DISABLED источник для
операций неотличим от незарегистрированного: активной записи реестра нет —
``source.not_registered`` (контракт CH-007 не переоткрывается; прецедент —
как CH-048 добавил операцию ``cdc_subscribe``).

Порядок ingest фиксирован (спек-дельта CH-024): policy pre_action (CH-003) →
детект формата ПО СОДЕРЖИМОМУ (магические байты бинарных, OOXML-структура zip
для DOCX/XLSX, валидный UTF-8 текстовых) → immutable-запись с checksum →
строка каталога → аудит. Deny политики не сохраняет payload нигде и оставляет
denied-аудит. Повторный ingest того же содержимого идемпотентен: тот же
``document_id`` (sha256 байтов), без дубля. CH-024 НЕ парсит содержимое — это
ML-010P.
"""

import io
import zipfile
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.provenance import BrainProvenance
from pydantic import BaseModel, ConfigDict

from brain_data.domain.document import (
    DocumentArtifact,
    DocumentMediaType,
    document_checksum,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from brain_fabric.application.policy_runtime import PolicyRuntime
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.registry import AuditSink, Clock, SourceRegistry
    from brain_data.domain.source import SourceManifest

DOCUMENT_INGEST_OPERATION = "document_ingest"
"""Операция реестра CH-007, авторизуемая перед ingest документа (CH-024)."""

_PDF_MAGIC = b"%PDF-"
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_JPEG_MAGIC = b"\xff\xd8\xff"
_ZIP_MAGIC = b"PK\x03\x04"

# Расширение имени файла → семейство allowlist (заявленный формат). Детект
# НЕ доверяет расширению: содержимое обязано подтвердить семейство.
_FAMILY_BY_EXTENSION: dict[str, str] = {
    ".pdf": "pdf",
    ".docx": "docx",
    ".xlsx": "xlsx",
    ".csv": "csv",
    ".md": "md",
    ".markdown": "md",
    ".png": "png",
    ".jpg": "jpeg",
    ".jpeg": "jpeg",
}

_MEDIA_TYPE_BY_FAMILY: dict[str, DocumentMediaType] = {
    "pdf": "application/pdf",
    "docx": ("application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "csv": "text/csv",
    "md": "text/markdown",
    "png": "image/png",
    "jpeg": "image/jpeg",
}


def _is_utf8_text(payload: bytes) -> bool:
    """Проверяет валидность UTF-8 (контентная проверка текстовых семейств)."""
    try:
        payload.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def _is_ooxml_package(payload: bytes, marker: str) -> bool:
    """Проверяет ZIP-based OOXML: сигнатура PK + обязательная структура пакета.

    DOCX/XLSX — не «любой zip»: пакет обязан нести ``[Content_Types].xml`` и
    главную часть семейства (``word/document.xml`` / ``xl/workbook.xml``).
    """
    if not payload.startswith(_ZIP_MAGIC):
        return False
    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            names = set(archive.namelist())
    except zipfile.BadZipFile, OSError:
        return False
    return "[Content_Types].xml" in names and marker in names


# Семейство → контентная проверка (магические байты / структура / кодировка).
_CONTENT_CHECKERS: dict[str, Callable[[bytes], bool]] = {
    "pdf": lambda payload: payload.startswith(_PDF_MAGIC),
    "png": lambda payload: payload.startswith(_PNG_MAGIC),
    "jpeg": lambda payload: payload.startswith(_JPEG_MAGIC),
    "docx": lambda payload: _is_ooxml_package(payload, "word/document.xml"),
    "xlsx": lambda payload: _is_ooxml_package(payload, "xl/workbook.xml"),
    "csv": _is_utf8_text,
    "md": _is_utf8_text,
}


def detect_media_type(filename: str, payload: bytes) -> DocumentMediaType:
    """Определяет ``media_type`` по заявленному расширению И содержимому.

    Заявленный формат берётся из расширения имени, но НЕ принимается на веру:
    содержимое обязано подтвердить семейство (магические байты PDF/PNG/JPEG,
    OOXML-структура zip для DOCX/XLSX, валидный UTF-8 для CSV/MD).

    Raises:
        FaultError: ``ingestion.unsupported_format`` — расширение вне
            allowlist шести семейств либо содержимое не подтверждает
            заявленный формат.
    """
    dot = filename.rfind(".")
    extension = filename[dot:].lower() if dot >= 0 else ""
    family = _FAMILY_BY_EXTENSION.get(extension)
    if family is None:
        raise_fault(
            "ingestion.unsupported_format",
            f"формат {extension or '<без расширения>'!r} файла {filename!r} "
            "вне allowlist (pdf, docx, xlsx, csv, md, png/jpeg)",
        )
    if not _CONTENT_CHECKERS[family](payload):
        raise_fault(
            "ingestion.unsupported_format",
            f"содержимое файла {filename!r} не подтверждает заявленный "
            f"формат {family!r} — несоответствие содержимого типу",
        )
    return _MEDIA_TYPE_BY_FAMILY[family]


class DocumentStore(Protocol):
    """Порт immutable content-addressed хранилища байтов документов.

    Форма — ``FileArtifactStore`` ML-005: путь content-addressed
    (``document_id`` = sha256 содержимого), перезапись существующего адреса
    невыразима (мутирующих операций у порта нет), checksum считается при
    записи и хранится рядом с содержимым.
    """

    def put(self, scope: TenantScope | None, document_id: str, payload: bytes) -> str:
        """Пишет содержимое под content-address; повтор того же адреса — no-op.

        Raises:
            FaultError: ``ingestion.checksum_mismatch`` — содержимое не
                соответствует адресу либо существующий адрес повреждён.
        """
        ...

    def load(self, scope: TenantScope | None, document_id: str) -> bytes:
        """Читает содержимое адреса, сверив его с записанным checksum.

        Raises:
            FaultError: ``ingestion.checksum_mismatch`` — байты повреждены
                или артефакт неполон.
        """
        ...


class DocumentCatalog(Protocol):
    """Порт каталога документов (PG под FORCE RLS — эталон; in-memory — референс)."""

    def insert(
        self, scope: TenantScope | None, artifact: DocumentArtifact
    ) -> DocumentArtifact:
        """Вставляет строку каталога; повтор того же content-address идемпотентен."""
        ...

    def get(
        self, scope: TenantScope | None, document_id: str
    ) -> DocumentArtifact | None:
        """Возвращает артефакт своего арендатора либо ``None`` («нет строки»)."""
        ...

    def query(self, scope: TenantScope | None) -> list[DocumentArtifact]:
        """Возвращает артефакты только своего арендатора."""
        ...


class FetchedDocument(BaseModel):
    """Выданный документ: артефакт каталога + содержимое, прошедшее сверку."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    artifact: DocumentArtifact
    content: bytes


class DocumentIngestor:
    """Приём и выдача документов: реестр CH-007 → policy CH-003 → immutable запись.

    Зависимости — явные порты (стандарт §6); сам ingestor не хранит состояния.
    """

    def __init__(
        self,
        *,
        registry: SourceRegistry,
        policy_runtime: PolicyRuntime,
        store: DocumentStore,
        catalog: DocumentCatalog,
        audit: AuditSink,
        clock: Clock,
    ) -> None:
        """Собирает ingestor из реестра, policy-runtime и портов хранения/аудита.

        Args:
            registry: реестр источников CH-007 — точка истины скоупа и
                авторизации ``document_ingest``.
            policy_runtime: runtime политики CH-003 — решение pre_action ДО
                операции.
            store: immutable content-addressed хранилище байтов.
            catalog: каталог артефактов (PG FORCE RLS — эталон).
            audit: append-only аудит (CH-003).
            clock: часы — момент провенанса и записей аудита.
        """
        self._registry = registry
        self._policy = policy_runtime
        self._store = store
        self._catalog = catalog
        self._audit = audit
        self._clock = clock

    @property
    def scope(self) -> TenantScope:
        """Скоуп арендатора ingest-операций (точка истины — реестр CH-007).

        ``TenantScope`` frozen — наружу отдаётся безопасно (прецедент
        ``SourceRegistry.scope``): потребители сверяют артефакты каталога со
        скоупом, не принимая его отдельным аргументом.
        """
        return self._registry.scope

    def ingest(
        self,
        source_id: str,
        filename: str,
        payload: bytes,
        context: BrainContext,
    ) -> DocumentArtifact:
        """Принимает документ: авторизация → policy → формат → запись → аудит.

        Идемпотентность по содержимому: повторный ingest тех же байтов даёт
        тот же ``document_id`` без дубля в каталоге/хранилище (каждый ingest
        при этом аудируется — документов «без истории» не бывает). То же имя с
        другим содержимым — новый артефакт; перезапись невыразима.

        Args:
            source_id: документ-источник реестра CH-007.
            filename: имя загружаемого файла (атрибуция, заявленный формат).
            payload: байты документа (содержимое не парсится — ML-010P).
            context: сквозной ``BrainContext`` вызова.

        Returns:
            :class:`DocumentArtifact` принятого документа (content-addressed).

        Raises:
            FaultError: ``source.not_registered`` — источник не в реестре или
                DISABLED (до чтения payload); ``source.mode_violation`` —
                источник не документ-вида; ``policy.decision_missing`` —
                политика не разрешила ingest (payload не сохранён,
                denied-аудит записан); ``ingestion.unsupported_format`` —
                формат вне allowlist или содержимое не подтверждает
                заявленный тип; ``scope.escalation_denied`` — контекст чужого
                арендатора.
        """
        scope = self._checked_scope(context)
        self._authorize_source(source_id)
        decision = self._policy.evaluate(
            "pre_action", scope, f"document:{source_id}/{filename}"
        )
        if decision.decision != "allow":
            record = self._policy.audit_for_decision(
                decision, context, object_type="document", object_id=filename
            )
            self._audit.append(scope, record)
            raise_fault(
                "policy.decision_missing",
                f"решение {decision.decision!r} не разрешает ingest документа "
                f"{filename!r} из {source_id!r} — payload не сохранён",
            )
        media_type = detect_media_type(filename, payload)
        document_id = document_checksum(payload)
        existing = self._catalog.get(scope, document_id)
        if existing is not None:
            # Идемпотентный повтор: тот же document_id, без дубля; сам факт
            # ingest всё равно аудируется (Req «ни одного документа без истории»)
            # — и атрибутируется ФАКТИЧЕСКОМУ запросу (source_id/filename
            # повтора, не первоначального артефакта): история не лжёт о том,
            # кто и откуда принёс документ повторно (fix-раунд 1, Minor-1).
            self._append_ingest_audit(
                context,
                existing,
                source_id=source_id,
                filename=filename,
                idempotent_repeat=True,
            )
            return existing
        self._store.put(scope, document_id, payload)
        artifact = DocumentArtifact(
            document_id=document_id,
            source_id=source_id,
            tenant_id=scope.tenant_id,
            filename=filename,
            media_type=media_type,
            size_bytes=len(payload),
            checksum=document_id,
            provenance=BrainProvenance(
                source=f"document-source:{source_id}",
                producer="brain_data.document_ingestor",
                inputs=(source_id, filename),
                created_at=self._clock.now(),
            ),
        )
        saved = self._catalog.insert(scope, artifact)
        self._append_ingest_audit(
            context,
            saved,
            source_id=source_id,
            filename=filename,
            idempotent_repeat=False,
        )
        return saved

    def fetch(self, document_id: str, context: BrainContext) -> FetchedDocument | None:
        """Выдаёт документ каталога, сверив checksum содержимого при выдаче.

        Кросс-tenant и несуществующий документ неотличимы: «нет строки» —
        ``None`` (граница арендатора, CH-002).

        Args:
            document_id: content-address документа (sha256 содержимого).
            context: сквозной ``BrainContext`` вызова.

        Returns:
            :class:`FetchedDocument` либо ``None``, если строки каталога нет
            в скоупе арендатора.

        Raises:
            FaultError: ``ingestion.checksum_mismatch`` — байты хранилища
                повреждены/подменены (битый документ не попадает в discovery);
                ``scope.escalation_denied`` — контекст чужого арендатора.
        """
        scope = self._checked_scope(context)
        artifact = self._catalog.get(scope, document_id)
        if artifact is None:
            return None
        content = self._store.load(scope, document_id)
        actual = document_checksum(content)
        if actual != artifact.checksum:
            raise_fault(
                "ingestion.checksum_mismatch",
                f"checksum документа {document_id!r} не совпадает: в каталоге "
                f"{artifact.checksum!r}, фактический {actual!r} — документ "
                "повреждён или подменён и не выдаётся",
            )
        return FetchedDocument(artifact=artifact, content=content)

    def _checked_scope(self, context: BrainContext) -> TenantScope:
        """Возвращает скоуп реестра, сверив арендатора контекста (CH-002).

        Raises:
            FaultError: ``scope.escalation_denied`` — контекст чужого
                арендатора.
        """
        scope = self._registry.scope
        if context.tenant_id != scope.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"контекст арендатора {context.tenant_id!r} в скоупе "
                f"{scope.tenant_id!r} реестра",
            )
        return scope

    def _authorize_source(self, source_id: str) -> SourceManifest:
        """Авторизует активный документ-источник ДО обращения к содержимому.

        Порядок CH-007: сначала ``authorize_operation`` (незарегистрированный →
        ``source.not_registered``), затем вид и статус. DISABLED источник для
        операций неотличим от незарегистрированного — активной записи нет.

        Raises:
            FaultError: ``source.not_registered`` — источник не в реестре или
                DISABLED; ``source.mode_violation`` — операция
                ``document_ingest`` несовместима с видом источника.
        """
        manifest = self._registry.authorize_operation(
            source_id, DOCUMENT_INGEST_OPERATION
        )
        if manifest.kind != "document":
            raise_fault(
                "source.mode_violation",
                f"операция {DOCUMENT_INGEST_OPERATION!r} несовместима с видом "
                f"{manifest.kind!r} источника {source_id!r} — нужен "
                "документ-источник (kind='document')",
            )
        if manifest.status != "REGISTERED":
            raise_fault(
                "source.not_registered",
                f"документ-источник {source_id!r} выведен из обслуживания "
                "(DISABLED) — ingest отвергнут до чтения payload",
            )
        return manifest

    def _append_ingest_audit(
        self,
        context: BrainContext,
        artifact: DocumentArtifact,
        *,
        source_id: str,
        filename: str,
        idempotent_repeat: bool,
    ) -> None:
        """Пишет аудит ingest: ФАКТИЧЕСКИЕ источник/имя запроса, инициатор, id.

        ``source_id``/``filename`` — атрибуция текущего запроса, а не поля
        артефакта: при идемпотентном повторе из другого источника артефакт
        (immutable, content-addressed) сохраняет первоначальную атрибуцию, а
        аудит честно фиксирует, кто и откуда принёс документ повторно
        (fix-раунд 1, Minor-1 REVIEW.md); ``document_id`` в ``after`` —
        ссылка на существующий артефакт. Факты содержимого
        (``media_type``/``size_bytes``/``checksum``) совпадают по построению
        (тот же content-address).
        """
        self._audit.append(
            self._registry.scope,
            AuditRecord(
                id=f"aud_{uuid4().hex}",
                context=context,
                actor=context.actor,
                object_type="document",
                object_id=artifact.document_id,
                before=None,
                after={
                    "source_id": source_id,
                    "filename": filename,
                    "media_type": artifact.media_type,
                    "size_bytes": artifact.size_bytes,
                    "document_id": artifact.document_id,
                    "checksum": artifact.checksum,
                    "idempotent_repeat": idempotent_repeat,
                },
                result="success",
                recorded_at=self._clock.now(),
            ),
        )


__all__ = [
    "DOCUMENT_INGEST_OPERATION",
    "DocumentCatalog",
    "DocumentIngestor",
    "DocumentStore",
    "FetchedDocument",
    "detect_media_type",
]
