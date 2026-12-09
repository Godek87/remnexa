"""Причина и запрос ревекторизации (CH-015, application).

§18 Data_Storage_Fabric: «All triggers must be recorded» — ни одна
ревекторизация не стартует без записанной причины. :class:`RevectorizationReason`
несёт тип триггера (девять значений §18, :data:`TriggerType`) и детали
(что именно сменилось: старая→новая версия модели и т. п.).
:class:`RevectorizationRequest` — construction-time gate (design.md решение 4):
запрос без причины НЕ конструируется — отвергается ``BrainFault`` типа
``revectorization.reason_missing`` (паттерн provenance-first ``VectorRecord``
CH-012).
"""

from typing import Literal

from brain_fabric.domain.fault import raise_fault
from pydantic import BaseModel, ConfigDict, Field, model_validator

from brain_data.domain.revectorization import TriggerType

type RevectorizationMode = Literal["incremental", "full", "replay"]
"""Режим ревекторизации: инкремент по дельте / полный пересчёт / реплей.

``incremental`` — триггер ``source_record_changed`` через семантический
детектор; ``full`` — триггеры смены модели/чанкера/бэкенда/схемы/политики
(design.md решение 8, рулинг 3); ``replay`` — исторический реплей из прошлого
epoch отдельной версией (§30 п.6–8).
"""


class RevectorizationReason(BaseModel):
    """Причина ревекторизации: тип триггера §18 + детали.

    Инварианты (construction-time, принуждаются pydantic):
        * ``trigger`` — одно из девяти значений §18 (:data:`TriggerType`);
          чужой триггер не конструируется (Literal);
        * ``details`` — иммутабельное отображение деталей причины (например
          ``model_version: v1->v2``); пусто допустимо;
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    trigger: TriggerType
    details: dict[str, str] = Field(default_factory=dict)

    def provenance_marker(self) -> str:
        """Компактный маркер причины для провенанса/lineage версии.

        Формат: ``revectorization:<trigger>[:k=v,...]`` (детали — сортированные
        пары). По маркеру провенанс версии разрешим к записанной причине §18.
        """
        if not self.details:
            return f"revectorization:{self.trigger}"
        details = ",".join(f"{key}={self.details[key]}" for key in sorted(self.details))
        return f"revectorization:{self.trigger}:{details}"


class RevectorizationRequest(BaseModel):
    """Запрос ревекторизации: mode + ПРИЧИНА (+ опц. epoch реплея).

    Construction-time gate §18 (design.md решение 4): запрос без причины не
    существует — отсутствие ``reason`` отвергается ``BrainFault`` типа
    ``revectorization.reason_missing`` до сборки полей (не ValidationError об
    обязательном поле).

    Инварианты (construction-time, принуждаются pydantic + валидатор):
        * ``mode`` — ``incremental`` / ``full`` / ``replay``;
        * ``reason`` обязателен — тип триггера §18 + детали;
        * ``epoch_id`` — epoch реплея (обязателен по смыслу для ``replay``;
          отсутствие проверяет оркестратор ``revectorization.replay_epoch_missing``
          — «сейчас» молча не подставляется, INV-DATA-004);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    mode: RevectorizationMode
    reason: RevectorizationReason
    epoch_id: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _require_reason(cls, data: object) -> object:
        """Отвергает запрос без причины (§18: все триггеры записаны).

        Проверка в режиме ``before`` — до сборки полей, чтобы отказ нёс тип
        ``revectorization.reason_missing`` (паттерн ``VectorRecord`` CH-012).
        Нарушение самой формой типа (не-``dict``) оставляется pydantic.

        Raises:
            FaultError: ``revectorization.reason_missing`` — запрос без
                ``reason`` (ревекторизация без записанной причины невозможна).
        """
        if isinstance(data, dict) and data.get("reason") is None:
            raise_fault(
                "revectorization.reason_missing",
                "ревекторизация без записанной причины не стартует: запрос "
                "обязан нести RevectorizationReason (§18 All triggers must "
                "be recorded)",
            )
        return data


__all__ = [
    "RevectorizationMode",
    "RevectorizationReason",
    "RevectorizationRequest",
]
