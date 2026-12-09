"""Модели проекции: спецификация, артефакт, валидация, дельта (CH-011).

Проекция — обобщённая производная форма датасета (CH-010): SQL-таблица, вектора,
индекс, feature-набор и т. д. Контракт `DataProjection` (application) строит,
валидирует и обновляет любую производную форму единообразно; здесь — его
иммутабельные значения-модели. Четыре frozen-модели с construction-time
инвариантами (как у CH-007/008/010):

* :class:`ProjectionSpec` — что проецируем: датасет (по ``dataset_id``), тип из
  восьми (:data:`ProjectionType`) и произвольные параметры адаптера;
* :class:`ProjectionArtifact` — результат построения, ПРОИЗВОДНЫЙ ПО ПОСТРОЕНИЮ
  (design.md решение 4, INV-DATA-002): у класса нет варианта «канонический» —
  проекция никогда не выдаётся за источник чтения; провенанс ссылается на
  датасет-источник (``inputs = (dataset_id,)``), несёт версию и тип;
* :class:`ValidationResult` — исход :meth:`validate`: сходимость счётчиков,
  идентичность записей, соответствие схеме; невалидная проекция помечается
  явно (не используется молча);
* :class:`DataDelta` — контракт значения инкрементального обновления (MVP):
  append-набор строк с маркером ``source_epoch`` (полный CDC — CH-048).

Все модели frozen; провенанс проекции разрешим к датасету по построению —
подмена канонического источника проекцией невозможна структурно.
"""

from typing import Literal, Self

from brain_fabric.domain.provenance import BrainProvenance
from pydantic import BaseModel, ConfigDict, Field, model_validator

from brain_data.domain.schema_artifact import TableSchema

type ProjectionType = Literal[
    "sql",
    "olap",
    "lakehouse",
    "search",
    "vector",
    "graph",
    "feature",
    "training_dataset",
]
"""Восемь типов проекций (spec.md «Реестр типов проекций»).

Референс MVP — ``sql`` (CH-011); остальные приходят своими changes
(``vector`` — CH-012, ``olap`` — CH-051, ``lakehouse`` — CH-050). Реестр
типов (application) допускает регистрацию адаптера по любому из этих значений.
"""


class ProjectionSpec(BaseModel):
    """Что проецируем: датасет-источник, тип проекции и параметры адаптера.

    Инварианты (construction-time, принуждаются pydantic):
        * ``dataset_id`` непуст — проекция всегда строится из материализованного
          датасета (CH-010); он же становится входом провенанса артефакта;
        * ``projection_type`` — один из восьми типов (:data:`ProjectionType`);
          build по типу без зарегистрированного адаптера отвергается
          ``projection.unknown_type`` на реестре (application);
        * ``parameters`` — иммутабельное отображение параметров адаптера
          (имя таблицы-проекции, скоуп, backend-специфика); пусто допустимо;
        * модель frozen — спецификация не меняется после создания.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str = Field(min_length=1)
    projection_type: ProjectionType
    parameters: dict[str, str] = Field(default_factory=dict)


class ProjectionArtifact(BaseModel):
    """Результат построения проекции: производный по построению (INV-DATA-002).

    Артефакт проекции НИКОГДА не бывает каноническим источником: у класса нет
    варианта «канонический» — производность выражена самим типом, а не полем-
    флагом (design.md решение 4). Провенанс всегда ссылается на датасет-источник
    (``inputs = (dataset_id,)``), поэтому по артефакту разрешим путь к источнику,
    но не наоборот — подмена канона проекцией структурно невозможна. Гейт
    :func:`brain_data.application.projection.ensure_canonical_source` отвергает
    любую попытку использовать артефакт как канонический источник чтения
    ``projection.not_canonical``.

    Инварианты (construction-time, принуждаются pydantic):
        * ``projection_id`` и ``dataset_id`` непусты — артефакт всегда привязан
          к своему идентификатору и датасету-источнику;
        * ``projection_type`` — тип построенной проекции (:data:`ProjectionType`);
        * ``schema_`` — схема содержимого проекции (несёт ключи идентичности
          исходной записи датасета — row identity discovery CH-007);
        * ``row_count`` ≥ 0 — счётчик строк проекции (сверяется :meth:`validate`
          против датасета-источника);
        * ``version`` ≥ 1 — монотонная версия проекции; ``refresh`` порождает
          следующую версию, прежняя иммутабельна;
        * ``provenance`` — происхождение проекции; ``inputs`` ОБЯЗАН содержать
          ``dataset_id`` источника (принуждается construction-time валидатором
          :meth:`_require_dataset_in_provenance` — обязательный пункт ревью G1:
          провенанс проекции всегда разрешим к датасету-источнику);
        * модель frozen — артефакт версии V иммутабелен.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    projection_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    projection_type: ProjectionType
    schema_: TableSchema = Field(alias="schema")
    row_count: int = Field(ge=0)
    version: int = Field(ge=1)
    provenance: BrainProvenance

    @model_validator(mode="after")
    def _require_dataset_in_provenance(self) -> Self:
        """Принуждает ``dataset_id`` ∈ ``provenance.inputs`` (ревью G1, обязательно).

        Артефакт проекции производен по построению: его провенанс ОБЯЗАН
        ссылаться на датасет-источник. Инвариант закрывается construction-time —
        собрать артефакт проекции с провенансом, не разрешимым к ``dataset_id``,
        невозможно (не тихая правка, а конструктивный запрет). Нарушение —
        программная ошибка построения адаптера, не доменный отказ границы.

        Raises:
            ValueError: ``dataset_id`` отсутствует в ``provenance.inputs`` —
                провенанс проекции не разрешим к датасету-источнику.
        """
        if self.dataset_id not in self.provenance.inputs:
            msg = (
                f"провенанс проекции обязан ссылаться на датасет-источник: "
                f"{self.dataset_id!r} нет в inputs {self.provenance.inputs!r}"
            )
            raise ValueError(msg)
        return self


class ValidationResult(BaseModel):
    """Исход :meth:`validate`: сходимость счётчиков, идентичность, схема.

    Невалидная проекция помечается явно (``is_valid=False``) — не используется
    молча (spec.md «Валидация проекции»). Проверенные измерения перечислены в
    ``checked_dimensions`` (счётчики, идентичность, схема), расхождения — в
    ``mismatches`` (человекочитаемые строки).

    Инварианты (construction-time, принуждаются pydantic):
        * ``is_valid`` — общий вердикт: истинно только если все проверенные
          измерения сошлись;
        * ``checked_dimensions`` — иммутабельный кортеж проверенных измерений
          (например ``("row_count", "row_identity", "schema")``);
        * ``mismatches`` — иммутабельный кортеж описаний расхождений; при
          ``is_valid=True`` пуст (согласованность проверяется при создании);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    is_valid: bool
    checked_dimensions: tuple[str, ...] = ()
    mismatches: tuple[str, ...] = ()

    def model_post_init(self, _context: object, /) -> None:
        """Проверяет согласованность вердикта и списка расхождений.

        Валидный результат не несёт расхождений, невалидный — несёт хотя бы
        одно: иначе вердикт немотивирован (тихая невалидность запрещена
        spec.md). Нарушение — программная ошибка вызова, не доменный отказ.

        Raises:
            ValueError: вердикт не согласуется со списком ``mismatches``.
        """
        if self.is_valid and self.mismatches:
            msg = "валидный результат не может нести расхождения"
            raise ValueError(msg)
        if not self.is_valid and not self.mismatches:
            msg = "невалидный результат обязан перечислить расхождения"
            raise ValueError(msg)


class DataDelta(BaseModel):
    """Контракт значения инкрементального обновления: строки + удалённые + epoch.

    MVP-форма (design.md решение 6 CH-011, расширение CH-015 решение 2): набор
    строк-приращений с теми же колонками, что у проекции, набор **удалённых**
    первичных ключей и маркер ``source_epoch`` — epoch источника, из которого
    дельта снята. ``refresh`` применяет дельту и возвращает новый артефакт
    следующей версии (иммутабельность прежней). Удаление и вставка одной
    CDC-транзакции применяются одной дельтой (одной версией) — отдельного
    «DeleteDelta» нет (out-of-order между ними исключён по построению). Полный
    CDC-поток дельт — CH-048; здесь дельта поставляется вызывающим как значение.

    Инварианты (construction-time, принуждаются pydantic):
        * ``source_epoch`` непуст — дельта всегда привязана к epoch источника
          (провенанс версии обновления разрешим к моменту источника);
        * ``rows`` — иммутабельный кортеж строк-приращений (отображение
          колонка → значение); пустая дельта допустима (no-op refresh);
        * ``deleted`` — иммутабельный кортеж первичных ключей удалённых записей
          (отображение колонка ключа → значение строкой, форма
          ``VectorSource.primary_key`` CH-012); расширение CH-015 аддитивно:
          пустой ``deleted`` = прежнее append-поведение CH-011/012, для
          удалённых пайплайн выписывает tombstone и чистит производные chunks;
        * **net-семантика** (рулинг контроллера, fix-раунд 1): дельта несёт
          ИТОГ транзакции источника — запись, удалённая и перевведённая в
          одной транзакции, это изменённая строка и принадлежит ``rows``, НЕ
          ``deleted``; пересечение ``rows ∩ deleted`` отвергается
          construction-time (validation-first);
        * модель frozen — дельта неизменна после создания.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_epoch: str = Field(min_length=1)
    rows: tuple[dict[str, object], ...] = ()
    deleted: tuple[dict[str, str], ...] = ()

    @model_validator(mode="after")
    def _reject_rows_deleted_overlap(self) -> Self:
        """Отвергает ключ, присутствующий и в ``rows``, и в ``deleted``.

        Net-семантика дельты (рулинг контроллера, fix-раунд 1): удаление +
        переввод одной транзакции = изменённая строка (только ``rows``).
        Пересечение — ошибка построения дельты вызывающим, не тихий выбор
        порядка применения: при равенстве ключей ``(epoch, source_version)``
        tombstone доминировал бы (компаратор CH-014) и легитимная запись молча
        пропадала бы из видимости.

        Raises:
            ValueError: хотя бы одна строка ``rows`` совпадает по значению
                первичного ключа с записью ``deleted``.
        """
        for deleted_key in self.deleted:
            for row in self.rows:
                if deleted_key and all(
                    name in row and str(row[name]) == value
                    for name, value in deleted_key.items()
                ):
                    msg = (
                        f"ключ {deleted_key!r} присутствует и в rows, и в "
                        "deleted одной дельты: дельта несёт итог транзакции "
                        "(net-семантика) — удалённая и перевведённая запись "
                        "принадлежит rows, не deleted"
                    )
                    raise ValueError(msg)
        return self


__all__ = [
    "DataDelta",
    "ProjectionArtifact",
    "ProjectionSpec",
    "ProjectionType",
    "ValidationResult",
]
