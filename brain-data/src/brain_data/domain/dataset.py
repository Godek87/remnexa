"""Модель материализации датасета: селектор, манифест, артефакт (CH-010).

Датасет — воспроизводимый артефакт среза источника, пиненный на конкретный
``EnterpriseEpoch`` (INV-DATA-004): датасет без epoch не создаётся (спек-дельта
dataset-materialization). Три иммутабельные модели:

* :class:`DatasetSelector` — что выбираем: источник (по реестру CH-007),
  таблица, колонки, необязательный фильтр. Селектор не несёт скоупа — скоуп
  приходит из реестра при материализации (единый источник истины, паттерн
  координатора CH-008);
* :class:`DataProductManifest` — полное описание датасета: источник, epoch
  (id + класс), схема (по discovery CH-007), счётчик строк, полнота провенанса
  (доля строк с разрешимым провенансом, 0..1), версия и ``BrainProvenance``
  самого манифеста (``inputs = source_id, epoch_id``). Манифест обязан сходиться
  с содержимым артефакта — проверка при записи (:mod:`dataset_catalog`);
* :class:`DatasetArtifact` — манифест + ссылка на содержимое (путь файла) +
  контрольная сумма содержимого. Контрольная сумма — источник воспроизводимости
  (INV-DATA-003): чтение версии V всегда байт-идентично.

Инварианты — construction-time (принуждаются pydantic), как у моделей CH-007/008.
Все модели frozen; сериализация манифеста/артефакта секрета не несёт (в них его
нет по построению — селектор ссылается на источник по ``source_id``, а не на DSN).
"""

from brain_fabric.domain.provenance import BrainProvenance
from pydantic import BaseModel, ConfigDict, Field

from brain_data.domain.epoch import EpochClass
from brain_data.domain.schema_artifact import TableSchema


class DatasetSelector(BaseModel):
    """Что выбираем для материализации: источник, таблица, колонки, фильтр.

    Инварианты (construction-time, принуждаются pydantic):
        * ``source_id`` непуст — датасет всегда из зарегистрированного источника
          (CH-007); скоуп не в селекторе — он приходит из реестра при
          материализации (единый источник истины, паттерн координатора CH-008);
        * ``table`` непусто — материализуется конкретная таблица источника;
        * ``columns`` — упорядоченный кортеж имён колонок (пусто = все колонки
          таблицы); иммутабелен;
        * ``where`` — необязательное SQL-условие фильтра (``None`` = без фильтра);
        * ``namespace`` — необязательная схема-неймспейс таблицы (для источников
          с несколькими схемами);
        * модель frozen — селектор не меняется после создания.

    Селектор — часть ключа версионирования (селектор, epoch): его канонический
    отпечаток (:meth:`fingerprint`) отождествляет «тот же селектор» при проверке
    уникальности пары на каталоге.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: str = Field(min_length=1)
    table: str = Field(min_length=1)
    namespace: str | None = None
    columns: tuple[str, ...] = ()
    where: str | None = None

    def fingerprint(self) -> str:
        """Возвращает канонический отпечаток селектора (ключ версионирования).

        Отпечаток отождествляет «тот же селектор» механически: одинаковые
        источник/неймспейс/таблица/колонки/фильтр дают одну строку. Порядок
        колонок значим (порядок проекции), поэтому не сортируется. Используется
        каталогом для проверки уникальности пары (селектор, epoch) и монотонной
        нумерации версий в рамках селектора.

        Returns:
            Строка-отпечаток, стабильная в рамках процесса и БД.
        """
        columns = ",".join(self.columns)
        return (
            f"{self.source_id}\x1f{self.namespace or ''}\x1f{self.table}"
            f"\x1f{columns}\x1f{self.where or ''}"
        )


class DataProductManifest(BaseModel):
    """Полное описание датасета: источник, epoch, схема, счётчики, версия.

    Инварианты (construction-time, принуждаются pydantic):
        * ``dataset_id`` и ``tenant_id`` непусты — датасета вне скоупа не бывает;
        * ``source_id`` непуст — источник разрешим к реестру (CH-007);
        * ``epoch_id`` непуст, ``epoch_class`` — класс пиненного epoch
          (``STRICT``/``BEST_EFFORT``): датасет всегда пиненён на конкретный
          epoch (INV-DATA-004), манифест несёт его id и класс явно;
        * ``schema_`` — схема материализованной таблицы (по discovery CH-007);
        * ``row_count`` ≥ 0 — счётчик строк; при записи обязан сойтись с
          фактическим числом строк содержимого (несхождение → отказ, не тихая
          правка; :mod:`dataset_catalog`);
        * ``provenance_completeness`` ∈ [0, 1] — доля строк с разрешимым
          провенансом источника (для MVP — 1.0, честное поле, а не заглушка,
          design.md решение 3);
        * ``version`` ≥ 1 — монотонный номер версии в рамках (селектор,
          арендатор); присваивается каталогом;
        * ``selector_fingerprint`` непуст — отпечаток селектора, породившего
          датасет (ключ версионирования на каталоге);
        * ``provenance`` — происхождение манифеста; ``inputs`` содержит
          ``source_id`` и ``epoch_id`` (спек-дельта data-product-manifest);
        * модель frozen — манифест версии V иммутабелен (INV-DATA-003).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    epoch_id: str = Field(min_length=1)
    epoch_class: EpochClass
    selector_fingerprint: str = Field(min_length=1)
    schema_: TableSchema = Field(alias="schema")
    row_count: int = Field(ge=0)
    provenance_completeness: float = Field(ge=0.0, le=1.0)
    version: int = Field(ge=1)
    provenance: BrainProvenance


class DatasetArtifact(BaseModel):
    """Материализованный датасет: манифест + ссылка на содержимое + контрольная сумма.

    Инварианты (construction-time, принуждаются pydantic):
        * ``manifest`` — полное описание датасета (:class:`DataProductManifest`);
        * ``content_path`` непуст — путь к файлу содержимого (Parquet);
        * ``checksum`` непуст — контрольная сумма содержимого (sha256 hex):
          источник воспроизводимости (INV-DATA-003), повторное чтение той же
          версии байт-идентично, что проверяется совпадением контрольных сумм;
        * модель frozen — артефакт версии V иммутабелен.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    manifest: DataProductManifest
    content_path: str = Field(min_length=1)
    checksum: str = Field(min_length=1)


class VersionDiff(BaseModel):
    """Механическая разница двух версий датасета (epoch, строки, колонки).

    Инварианты (construction-time, принуждаются pydantic):
        * ``epoch_changed`` — версии пиненны на разные epoch;
        * ``row_count_delta`` — разница счётчиков строк (новый − старый);
        * ``added_columns``/``removed_columns`` — имена колонок, появившихся и
          исчезнувших в схеме (отсортированы для детерминизма);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    epoch_changed: bool
    row_count_delta: int
    added_columns: tuple[str, ...] = ()
    removed_columns: tuple[str, ...] = ()


def compare_versions(
    older: DataProductManifest, newer: DataProductManifest
) -> VersionDiff:
    """Сравнивает две версии одного датасета механически (design.md решение 4).

    Сравнение — по epoch, счётчику строк и диффу схемы (имена колонок): без
    семантического диффа данных (не MVP). Обе версии обязаны иметь один
    ``selector_fingerprint`` (один селектор) — иначе сравнение бессмысленно.

    Args:
        older: манифест ранней версии.
        newer: манифест поздней версии.

    Returns:
        :class:`VersionDiff` — различия epoch, счётчиков строк и колонок схемы.

    Raises:
        ValueError: манифесты разных селекторов — программная ошибка вызова
            (сравнимы только версии одного селектора).
    """
    if older.selector_fingerprint != newer.selector_fingerprint:
        msg = "сравнимы только версии одного селектора (разные отпечатки)"
        raise ValueError(msg)
    old_columns = {c.name for c in older.schema_.columns}
    new_columns = {c.name for c in newer.schema_.columns}
    return VersionDiff(
        epoch_changed=older.epoch_id != newer.epoch_id,
        row_count_delta=newer.row_count - older.row_count,
        added_columns=tuple(sorted(new_columns - old_columns)),
        removed_columns=tuple(sorted(old_columns - new_columns)),
    )


__all__ = [
    "DataProductManifest",
    "DatasetArtifact",
    "DatasetSelector",
    "VersionDiff",
    "compare_versions",
]
