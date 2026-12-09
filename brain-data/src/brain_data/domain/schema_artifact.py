"""Артефакт схемы источника — результат discovery (data-source-registry, CH-007).

Discovery снимает схему зарегистрированного источника: таблицы, колонки, типы,
ключи. Результат — иммутабельный артефакт с ``BrainProvenance`` (source =
идентификатор источника, producer = ``brain-data``, inputs = (source_id,)),
привязанный к моменту снятия (``created_at`` провенанса через ``Clock``).
Спек-дельта CH-007, Requirement «Discovery схемы источника».
"""

from brain_fabric.domain.provenance import BrainProvenance
from pydantic import BaseModel, ConfigDict, Field


class ColumnInfo(BaseModel):
    """Колонка таблицы источника: имя, тип, признак ключа и nullable.

    Инварианты (construction-time, принуждаются pydantic):
        * ``name`` и ``data_type`` непусты;
        * ``is_primary_key`` — колонка входит в первичный ключ таблицы;
        * ``is_nullable`` — допускает ли колонка ``NULL``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    data_type: str = Field(min_length=1)
    is_primary_key: bool = False
    is_nullable: bool = True


class TableSchema(BaseModel):
    """Схема таблицы источника: имя, схема-неймспейс и упорядоченные колонки.

    Инварианты (construction-time, принуждаются pydantic):
        * ``name`` непусто;
        * ``columns`` — упорядоченный кортеж колонок (порядок ordinal-position
          источника), иммутабелен;
        * ``primary_key`` — имена колонок первичного ключа в порядке ключа
          (пусто — PK у таблицы нет).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    namespace: str | None = None
    columns: tuple[ColumnInfo, ...] = ()
    primary_key: tuple[str, ...] = ()


class SchemaArtifact(BaseModel):
    """Снимок схемы источника с провенансом — артефакт discovery.

    Инварианты (construction-time, принуждаются pydantic):
        * ``source_id`` непусто — артефакт всегда привязан к источнику;
        * ``tables`` — иммутабельный кортеж таблиц (пусто допустимо: источник
          без таблиц);
        * ``provenance`` — происхождение снятия: ``source`` разрешим к
          источнику, ``inputs`` содержит ``source_id``, ``created_at`` — момент
          снятия (артефакт привязан к моменту).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: str = Field(min_length=1)
    tables: tuple[TableSchema, ...] = ()
    provenance: BrainProvenance


__all__ = [
    "ColumnInfo",
    "SchemaArtifact",
    "TableSchema",
]
