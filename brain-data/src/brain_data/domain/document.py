"""DocumentArtifact — иммутабельный принятый документ (CH-024).

Capability ``document-ingestion``: входная дверь неструктурированных документов
discovery-цепочки волны 3 (CH-024 → ML-010P → CH-025/026). Артефакт
content-addressed: ``document_id`` — sha256 байтов содержимого, он же
``checksum``, посчитанный при записи, — расхождение полей невыразимо
(construction-time инвариант). CH-024 НЕ парсит содержимое (это ML-010P):
артефакт несёт байты-адрес и метаданные, а не извлечённые знания.

Allowlist форматов — замкнутый перечень ``DocumentMediaType`` (спек-дельта
CH-024): pdf, docx, xlsx, csv, md, png/jpeg. Соответствие содержимого типу
проверяется приложением по магическим байтам/кодировке (``DocumentIngestor``).
"""

import hashlib
from typing import Literal, Self

from brain_fabric.domain.provenance import BrainProvenance
from pydantic import BaseModel, ConfigDict, Field, model_validator

type DocumentMediaType = Literal[
    "application/pdf",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "text/csv",
    "text/markdown",
    "image/png",
    "image/jpeg",
]
"""Замкнутый allowlist media_type принятых документов (спек-дельта CH-024).

Шесть семейств форматов: pdf, docx, xlsx, csv, md, изображения (png/jpeg).
Формат вне перечня невыразим типом — расширение allowlist требует новой
спек-дельты, а не тихой правки строки.
"""


def document_checksum(payload: bytes) -> str:
    """Возвращает sha256 hex содержимого — content-address документа.

    Единственная функция адресации CH-024: и ``document_id``, и ``checksum``
    артефакта — этот дайджест, посчитанный при записи.
    """
    return hashlib.sha256(payload).hexdigest()


class DocumentArtifact(BaseModel):
    """Иммутабельный принятый документ: content-address, checksum, провенанс.

    Инварианты (construction-time, принуждаются pydantic):
        * ``document_id`` — sha256 hex содержимого (64 символа) и равен
          ``checksum``: артефакт content-addressed, перезапись «другим
          содержимым под тем же id» невыразима;
        * ``tenant_id`` непуст — артефакт всегда в скоупе арендатора (одно и
          то же содержимое в двух тенантах — два независимых артефакта);
        * ``source_id``/``filename`` непусты — документ атрибутирован
          источнику реестра CH-007 и имени загрузки;
        * ``media_type`` — из замкнутого allowlist ``DocumentMediaType``;
        * ``size_bytes`` неотрицателен и равен длине принятых байтов
          (принуждает ``DocumentIngestor`` при приёме);
        * ``provenance`` — полный ``BrainProvenance`` (кто/когда/откуда):
          документов «без истории» не бывает;
        * модель frozen — артефакт не меняется после создания.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    document_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    source_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    filename: str = Field(min_length=1)
    media_type: DocumentMediaType
    size_bytes: int = Field(ge=0)
    checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    provenance: BrainProvenance

    @model_validator(mode="after")
    def _content_addressed(self) -> Self:
        """Принуждает content-addressing: ``document_id`` == ``checksum``.

        Raises:
            ValueError: поля разошлись — артефакт перестал бы быть
                content-addressed (подмена содержимого под чужим id).
        """
        if self.document_id != self.checksum:
            msg = (
                "document_id обязан равняться checksum (sha256 содержимого): "
                f"document_id={self.document_id!r}, checksum={self.checksum!r}"
            )
            raise ValueError(msg)
        return self


__all__ = [
    "DocumentArtifact",
    "DocumentMediaType",
    "document_checksum",
]
