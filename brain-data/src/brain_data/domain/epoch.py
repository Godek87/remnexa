"""Модель Enterprise Epoch: срез позиций участвующих систем (CH-008).

``EnterpriseEpoch`` фиксирует позиции всех участвующих систем на момент среза
(PostgreSQL LSN, MySQL binlog, offset стрима, Iceberg snapshot, ClickHouse
watermark, версия векторного индекса, версия графа, версия файла, ETag объекта)
— по зарегистрированным источникам (CH-007). Каждая позиция несёт вид точности
из ADR-0005 (``exact`` / ``lower_bound`` / ``missing``).

Класс epoch выводится из точностей позиций чистой доменной функцией
(:func:`derive_epoch_class`): ``STRICT`` — все позиции ``exact``,
воспроизводимость гарантирована; ``BEST_EFFORT`` — хотя бы одна позиция
``lower_bound`` или ``missing``. ``BEST_EFFORT`` epoch явно перечисляет
неточные и недоступные позиции в манифесте (:attr:`EnterpriseEpoch.imprecise`)
— молчаливой деградации не существует (ADR-0005, design.md вариант 2).

Epoch иммутабелен по построению (frozen); принуждение неизменяемости на уровне
БД — в :mod:`brain_data.infrastructure.epoch_store`.
"""

from typing import Literal, Self

from brain_fabric.domain.provenance import BrainProvenance
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

type EpochKind = Literal[
    "pg_lsn",
    "mysql_binlog",
    "stream_offset",
    "iceberg_snapshot",
    "clickhouse_watermark",
    "vector_index_version",
    "graph_version",
    "file_version",
    "object_etag",
]
"""Вид позиции по типу участвующей системы (спек-дельта CH-008).

``file_version`` — версия файлового источника (``mtime_ns:sha256``),
``object_etag`` — ETag объекта в объектном хранилище: честные виды для
файловых/объектных источников CH-007 — их позиции не маскируются под версии
индексов или снапшоты других систем.
"""

type EpochAccuracy = Literal["exact", "lower_bound", "missing"]
"""Вид точности позиции (ADR-0005): точная, нижняя граница, недоступна."""

type EpochClass = Literal["STRICT", "BEST_EFFORT"]
"""Класс epoch: воспроизводимость гарантирована либо best-effort с перечнем."""


class EpochPosition(BaseModel):
    """Позиция одной участвующей системы на момент среза.

    Инварианты (construction-time, принуждаются pydantic):
        * ``source_id`` непуст — позиция всегда привязана к источнику CH-007;
        * ``kind`` — вид системы; ``accuracy`` — вид точности (ADR-0005);
        * ``value`` — снятое значение позиции (LSN/binlog/offset/…) либо
          ``None``, если позиция недоступна (``accuracy == "missing"``);
        * модель frozen — позиция не меняется после снятия.

    Согласованность ``accuracy``/``value`` (construction-time):
        * ``missing`` требует ``value is None`` — недоступная позиция не несёт
          значения;
        * ``exact``/``lower_bound`` требуют непустого ``value`` — снятая
          позиция всегда имеет значение.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: str = Field(min_length=1)
    kind: EpochKind
    value: str | None = None
    accuracy: EpochAccuracy

    @model_validator(mode="after")
    def _check_value_matches_accuracy(self) -> Self:
        """Проверяет согласованность ``value`` и ``accuracy``.

        Raises:
            ValueError: ``missing`` со значением или снятая позиция без него.
        """
        if self.accuracy == "missing":
            if self.value is not None:
                msg = "позиция missing не несёт значения (value должен быть None)"
                raise ValueError(msg)
        elif not self.value:
            msg = f"позиция {self.accuracy} требует непустого value"
            raise ValueError(msg)
        return self


def derive_epoch_class(positions: tuple[EpochPosition, ...]) -> EpochClass:
    """Выводит класс epoch из точностей его позиций (чистая доменная функция).

    ``STRICT`` — все позиции ``exact`` (воспроизводимость гарантирована);
    ``BEST_EFFORT`` — хотя бы одна позиция ``lower_bound`` или ``missing``.

    Args:
        positions: снятые позиции epoch.

    Returns:
        Класс epoch по точностям позиций.
    """
    if all(position.accuracy == "exact" for position in positions):
        return "STRICT"
    return "BEST_EFFORT"


class EnterpriseEpoch(BaseModel):
    """Иммутабельный срез позиций участвующих систем на окне времени.

    Инварианты (construction-time, принуждаются pydantic):
        * ``id`` и ``tenant_id`` непусты — epoch вне скоупа не бывает;
        * ``positions`` непуст — epoch без позиций не имеет смысла;
        * ``window_start <= window_end`` — окно среза (моменты первой и
          последней снятой позиции, design.md вариант 2) корректно;
        * ``epoch_class`` согласован с точностями позиций — класс не задаётся
          в обход :func:`derive_epoch_class` (защита от рассинхрона манифеста
          и фактических точностей);
        * ``provenance`` — происхождение среза (создание epoch — артефакт,
          INV-DATA-001);
        * модель frozen — epoch не меняется после создания.

    ``BEST_EFFORT`` epoch явно перечисляет неточные/недоступные позиции в
    :attr:`imprecise` — класс и перечень видны потребителю без дополнительных
    запросов (ADR-0005: молчаливой деградации не существует).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    epoch_class: EpochClass
    window_start: AwareDatetime
    window_end: AwareDatetime
    positions: tuple[EpochPosition, ...] = Field(min_length=1)
    provenance: BrainProvenance

    @model_validator(mode="after")
    def _check_invariants(self) -> Self:
        """Проверяет окно среза и согласованность класса с точностями.

        Raises:
            ValueError: окно среза перевёрнуто или класс не соответствует
                фактическим точностям позиций.
        """
        if self.window_start > self.window_end:
            msg = (
                f"окно среза перевёрнуто: window_start={self.window_start!r}"
                f" > window_end={self.window_end!r}"
            )
            raise ValueError(msg)
        expected = derive_epoch_class(self.positions)
        if self.epoch_class != expected:
            msg = (
                f"класс {self.epoch_class!r} не соответствует точностям позиций"
                f" (ожидался {expected!r})"
            )
            raise ValueError(msg)
        return self

    @property
    def imprecise(self) -> tuple[EpochPosition, ...]:
        """Позиции ``lower_bound``/``missing`` — явный перечень пропусков.

        Для ``STRICT`` epoch пуст; для ``BEST_EFFORT`` перечисляет все
        неточные и недоступные позиции. Видно потребителю без дополнительных
        запросов (свойство модели, ADR-0005).
        """
        return tuple(p for p in self.positions if p.accuracy != "exact")
