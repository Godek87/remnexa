"""Иммутабельные значения CDC: конфигурация, снимок и canonical DataDelta."""

from typing import Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from brain_data.domain.epoch import EnterpriseEpoch
from brain_data.domain.projection import DataDelta


class CdcTable(BaseModel):
    """Пиннинг одной таблицы и PK потока; имена безопасны для PG Identifier."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    primary_key: tuple[str, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _identifiers(self) -> Self:
        """Отвергает NUL, усечение PostgreSQL имён и повтор колонок PK."""
        for value in (self.namespace, self.name, *self.primary_key):
            if not value or "\x00" in value or len(value.encode()) > 63:
                raise ValueError("имя PG должно занимать 1..63 байта без NUL")
        if len(set(self.primary_key)) != len(self.primary_key):
            raise ValueError("колонки PK должны быть различны")
        return self


class CdcSnapshot(BaseModel):
    """Согласованный snapshot; LSN — только lower_bound, не replay guarantee."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    rows: tuple[dict[str, object], ...]
    lsn: str = Field(min_length=1)
    window_start: AwareDatetime
    window_end: AwareDatetime

    @model_validator(mode="after")
    def _window(self) -> Self:
        """Требует прямое временное окно захвата."""
        if self.window_end < self.window_start:
            raise ValueError("окно CDC снимка перевёрнуто")
        return self


class CdcBatch(BaseModel):
    """Дельта и удерживаемый epoch; версия — порядковый номер capture.

    ``delta`` — существующий DataDelta, его поля не переопределены. Consumer
    CH-015 использует delta/rows/deleted через свой действующий контракт.
    ``source_version`` — padded generation, фактический LSN находится в epoch.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: str = Field(min_length=1)
    source_version: str = Field(pattern=r"^[0-9]{20}$")
    table: CdcTable
    epoch: EnterpriseEpoch
    delta: DataDelta

    @model_validator(mode="after")
    def _epoch(self) -> Self:
        """Связывает дельту с удерживаемым epoch конкретного источника."""
        if self.delta.source_epoch != self.epoch.id:
            raise ValueError("дельта и epoch должны иметь один source_epoch")
        if not any(p.source_id == self.source_id for p in self.epoch.positions):
            raise ValueError("epoch не содержит позицию источника дельты")
        return self
