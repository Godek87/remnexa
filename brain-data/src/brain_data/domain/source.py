"""Манифест источника данных (capability data-source-registry, CH-007).

Манифест — иммутабельное описание источника: тип, режим доступа и ссылка на
секрет (``credential_ref``). Учётные данные в манифесте отсутствуют по
построению: поля секрета нет вообще, поэтому сериализация манифеста (API,
аудит, события) не может протечь пароль или токен (спек-дельта CH-007,
Requirement «Учётные данные не хранятся в манифесте источника»).

Регистрация — артефакт: манифест несёт ``BrainProvenance`` (кто, когда, из
чего) — по нему происхождение записи реестра разрешимо к источнику.
"""

from typing import Literal

from brain_fabric.domain.provenance import BrainProvenance
from pydantic import BaseModel, ConfigDict, Field

type SourceType = Literal["postgresql", "mysql", "file", "object_storage", "document"]
"""Поддерживаемые типы источников: MVP CH-007 + ``document`` (CH-024).

``document`` — документ-источник входной двери документов (CH-024): расширение
НОВЫМ видом по прецеденту контракта CH-007 (как CH-048 добавил операцию
``cdc_subscribe``) — сам контракт реестра не переоткрывается.
"""

type AccessMode = Literal["READ_ONLY", "CDC", "SNAPSHOT"]
"""Явный режим доступа источника; операция вне режима отвергается реестром."""

type SourceStatus = Literal["REGISTERED", "DISABLED"]
"""Статус записи реестра: активна или выведена из обслуживания."""


class SourceManifest(BaseModel):
    """Иммутабельное описание зарегистрированного источника данных.

    Инварианты (construction-time, принуждаются pydantic):
        * ``source_id`` и ``tenant_id`` непусты — записи вне скоупа не бывает;
        * ``credential_ref`` непуст — источник всегда ссылается на секрет по
          имени, но не хранит сам секрет (поля секрета в модели нет). Для
          сетевых источников (PostgreSQL/MySQL) значением секрета служит DSN
          соединения, для файловых — путь, для S3 — JSON-конфиг доступа:
          отдельного ``dsn_ref`` не нужно — DSN приходит тем же механизмом
          секретов по ``credential_ref``;
        * ``mode`` — явный режим доступа; ``kind`` — тип источника;
        * ``provenance`` — происхождение регистрации (registration is an
          artifact);
        * модель frozen — манифест не меняется после создания.

    Секретов в манифесте нет по построению: любая его сериализация
    (``model_dump``/``model_dump_json``) не содержит учётных данных.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    kind: SourceType
    mode: AccessMode
    credential_ref: str = Field(min_length=1)
    status: SourceStatus = "REGISTERED"
    provenance: BrainProvenance
