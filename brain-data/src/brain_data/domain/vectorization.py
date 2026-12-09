"""Модели векторизации: запрос, вектор provenance-first, артефакт проекции (CH-012).

Векторизация — тип проекции ``vector`` реестра CH-011 (design.md решение 1): не
отдельный plane, а производная форма датасета (CH-010). Здесь — иммутабельные
доменные значения-модели пайплайна (application-оркестратор — в
:mod:`brain_data.application.vectorization`):

* :class:`VectorizationRequest` — вход задачи (§7): источник-датасет, выбор
  колонок, стратегия представления, target-бэкенд/коллекция,
  ``pin_source_version`` и режим ``full``/``incremental``; frozen;
* :class:`ChunkingStrategyRef` / :class:`EmbeddingModelRef` — версионированные
  ссылки на стратегию чанкинга и модель эмбеддингов (id + версия, у модели ещё
  размерность): версия — часть ключа воспроизводимости (INV-DATA-006);
* :class:`VectorRecord` — **provenance-first** (INV-DATA-001, design.md решение
  6): конструктивно требует полей провенанса (source system/db/table/PK,
  source_version snapshot_id/lsn, transformation strategy/chunker_version,
  embedding model_id/model_version/dimension). ``model_validator`` при
  конструировании отвергает запись без source / source_version ``BrainFault``
  типа ``vector.provenance_missing`` — вектор без провенанса не создаётся;
  INV-DATA-005 (модель+версия) и INV-DATA-009 (разрешимость к записи) выражены
  самой схемой;
* :class:`VectorProjectionArtifact` — расширяет :class:`ProjectionArtifact`
  (CH-011) векторными полями: производный по построению (INV-DATA-002),
  провенанс ссылается на датасет-источник, несёт версию, стратегию, модель и
  размерность.

Все модели frozen; провенанс вектора разрешим к исходной записи и снапшоту по
построению — подмена или потеря происхождения структурно невозможна.
"""

from typing import Literal, Self

from brain_fabric.domain.fault import raise_fault
from pydantic import BaseModel, ConfigDict, Field, model_validator

from brain_data.domain.projection import ProjectionArtifact

type ExecutionMode = Literal["full", "incremental"]
"""Режим исполнения задачи векторизации (§7).

``full`` — векторизовать все допущенные записи датасета; ``incremental`` —
довекторизовать дельту (``refresh`` по CH-011); референс MVP — ``full``.
"""


class ChunkingStrategyRef(BaseModel):
    """Версионированная ссылка на стратегию чанкинга (id + версия).

    Инварианты (construction-time, принуждаются pydantic):
        * ``strategy`` непусто — имя зарегистрированной стратегии (референс
          ``schema_aware_row_embedding``);
        * ``version`` непусто — версия чанкера; часть ключа воспроизводимости
          (INV-DATA-006): один снапшот + одна ``chunker_version`` + одна
          ``model_version`` → идентичный результат;
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy: str = Field(min_length=1)
    version: str = Field(min_length=1)


class EmbeddingModelRef(BaseModel):
    """Версионированная ссылка на модель эмбеддингов (id + версия + размерность).

    Инварианты (construction-time, принуждаются pydantic):
        * ``model_id`` непусто — идентификатор модели (INV-DATA-005: задача
          фиксирует модель);
        * ``model_version`` непусто — версия модели; часть ключа
          воспроизводимости (INV-DATA-006) и обязательное поле записи;
        * ``dimension`` ≥ 1 — размерность вектора модели;
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    model_id: str = Field(min_length=1)
    model_version: str = Field(min_length=1)
    dimension: int = Field(ge=1)


class VectorizationRequest(BaseModel):
    """Вход задачи векторизации (§7): источник, представление, target, режим.

    Инварианты (construction-time, принуждаются pydantic):
        * ``dataset_id`` непусто — векторизуется материализованный датасет
          (CH-010), он же становится входом провенанса артефакта (INV-DATA-002);
        * ``columns`` — упорядоченный кортеж имён колонок к векторизации (пусто =
          все допущенные политикой колонки); порядок значим для представления
          строки (стабильный порядок — воспроизводимость);
        * ``strategy`` непусто — имя стратегии представления строки (референс
          ``schema_aware_row_embedding``); разрешается реестром стратегий;
        * ``target_backend`` / ``target_collection`` непусты — куда пишутся
          векторы (референс MVP — pgvector-коллекция);
        * ``pin_source_version`` — необязательный пин версии источника (epoch/
          snapshot) для воспроизводимой ревекторизации (INV-DATA-006); ``None`` =
          текущая версия датасета;
        * ``mode`` — ``full`` (все записи) или ``incremental`` (дельта);
        * модель frozen — запрос не меняется после создания.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str = Field(min_length=1)
    columns: tuple[str, ...] = ()
    strategy: str = Field(min_length=1)
    target_backend: str = Field(min_length=1)
    target_collection: str = Field(min_length=1)
    pin_source_version: str | None = None
    mode: ExecutionMode = "full"


class VectorSource(BaseModel):
    """Источник записи вектора: система/БД/таблица/первичный ключ (INV-DATA-009).

    Инварианты (construction-time, принуждаются pydantic):
        * ``system`` / ``database`` / ``table`` непусты — путь к исходной таблице;
        * ``primary_key`` — иммутабельное отображение колонка-ключа → значение
          (строкой), непусто: без PK запись не разрешима обратно к строке
          (INV-DATA-009);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    system: str = Field(min_length=1)
    database: str = Field(min_length=1)
    table: str = Field(min_length=1)
    primary_key: dict[str, str] = Field(min_length=1)


class VectorSourceVersion(BaseModel):
    """Версия источника записи: snapshot_id / lsn (INV-DATA-009).

    По версии источника вектор разрешим до конкретного снапшота (обход
    ``provenance.inputs`` доводит до идентификатора снапшота источника).

    Инварианты (construction-time, принуждаются pydantic):
        * ``snapshot_id`` непусто — идентификатор снапшота/epoch источника;
        * ``lsn`` — необязательная точная позиция (LSN/binlog/etag); ``None``
          допустимо, если снапшот сам по себе точен;
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    snapshot_id: str = Field(min_length=1)
    lsn: str | None = None


class VectorTransformation(BaseModel):
    """Трансформация записи в вектор: стратегия + версия чанкера.

    Инварианты (construction-time, принуждаются pydantic):
        * ``strategy`` непусто — стратегия представления строки;
        * ``chunker_version`` непусто — версия чанкера (ключ воспроизводимости
          INV-DATA-006);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy: str = Field(min_length=1)
    chunker_version: str = Field(min_length=1)


class VectorEmbedding(BaseModel):
    """Модель эмбеддинга записи: model_id + model_version + размерность.

    Инварианты (construction-time, принуждаются pydantic):
        * ``model_id`` / ``model_version`` непусты (INV-DATA-005: каждая запись
          несёт модель и её версию);
        * ``dimension`` ≥ 1 — размерность вектора; обязана сойтись с длиной
          ``values`` записи (проверка в :class:`VectorRecord`);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    model_id: str = Field(min_length=1)
    model_version: str = Field(min_length=1)
    dimension: int = Field(ge=1)


class VectorRecord(BaseModel):
    """Вектор с полным провенансом источника: provenance-first (INV-DATA-001).

    Вектор НЕ существует без провенанса источника: модель конструктивно требует
    ``source`` и ``source_version`` (design.md решение 6). ``model_validator``
    отвергает конструирование без них ``BrainFault`` типа
    ``vector.provenance_missing`` — вектор не создаётся, запись в бэкенд не
    выполняется. INV-DATA-005 (модель+версия) и INV-DATA-009 (разрешимость к
    исходной записи) выражены самой схемой: по ``source`` (PK) и
    ``source_version`` (snapshot) вектор разрешим обратно к строке и снапшоту.

    Инварианты (construction-time, принуждаются pydantic + валидатор):
        * ``vector_id`` непусто — ключ идемпотентного upsert (повтор батча при
          возобновлении безопасен, INV-DATA — durable DataRun);
        * ``values`` — иммутабельный кортеж координат вектора, непуст; длина
          обязана равняться ``embedding.dimension`` (иначе программная ошибка);
        * ``source`` / ``source_version`` обязательны — их отсутствие отвергается
          ``vector.provenance_missing`` (негативный тест INV-DATA-001);
        * ``transformation`` / ``embedding`` обязательны — стратегия+версия
          чанкера и модель+версия несутся каждой записью;
        * модель frozen — вектор иммутабелен.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    vector_id: str = Field(min_length=1)
    values: tuple[float, ...] = Field(min_length=1)
    source: VectorSource
    source_version: VectorSourceVersion
    transformation: VectorTransformation
    embedding: VectorEmbedding

    @model_validator(mode="before")
    @classmethod
    def _require_provenance(cls, data: object) -> object:
        """Отвергает конструирование без провенанса источника (INV-DATA-001).

        Отсутствие ``source`` или ``source_version`` — не программная ошибка, а
        доменный отказ границы: вектор без провенанса источника не создаётся.
        Проверка в режиме ``before`` — до сборки полей, чтобы отказ нёс тип
        ``vector.provenance_missing`` (а не ValidationError об обязательном
        поле). Нарушение самой формой типа (не-``dict``) оставляется pydantic.

        Raises:
            FaultError: ``vector.provenance_missing`` — нет ``source`` или
                ``source_version`` (вектор без провенанса источника невозможен).
        """
        if isinstance(data, dict):
            if data.get("source") is None:
                raise_fault(
                    "vector.provenance_missing",
                    "вектор без провенанса источника (source) не создаётся "
                    "(INV-DATA-001)",
                )
            if data.get("source_version") is None:
                raise_fault(
                    "vector.provenance_missing",
                    "вектор без версии источника (source_version) не создаётся "
                    "(INV-DATA-001)",
                )
        return data

    @model_validator(mode="after")
    def _check_dimension(self) -> Self:
        """Принуждает совпадение длины ``values`` с ``embedding.dimension``.

        Несовпадение — программная ошибка построения (энкодер вернул вектор не
        своей размерности), а не доменный отказ границы: ловится ValueError.

        Raises:
            ValueError: длина ``values`` не равна ``embedding.dimension``.
        """
        if len(self.values) != self.embedding.dimension:
            msg = (
                f"длина вектора {len(self.values)} не равна размерности модели "
                f"{self.embedding.dimension}"
            )
            raise ValueError(msg)
        return self


class VectorProjectionArtifact(ProjectionArtifact):
    """Артефакт векторной проекции: :class:`ProjectionArtifact` + векторные поля.

    Расширяет производный по построению артефакт проекции (CH-011, INV-DATA-002)
    полями векторизации: стратегия, ссылка на модель эмбеддингов и размерность.
    ``projection_type`` наследуется и обязан быть ``vector`` (принуждается
    валидатором). Провенанс ссылается на датасет-источник (``inputs`` содержит
    ``dataset_id`` — принуждается базовым классом): по артефакту разрешим путь к
    датасету и снапшоту.

    Инварианты (construction-time; в дополнение к базовым):
        * ``projection_type`` == ``vector`` — артефакт векторной проекции всегда
          несёт свой тип (не sql/olap/…);
        * ``strategy`` непусто — стратегия представления строки, породившая
          векторы;
        * ``model`` — ссылка на модель эмбеддингов (id/версия/размерность,
          INV-DATA-005);
        * ``dimension`` ≥ 1 — размерность векторов проекции (равна
          ``model.dimension``, принуждается валидатором);
        * ``vector_count`` ≥ 0 — число записанных векторов (по вектору на каждую
          допущенную запись; сверяется валидацией покрытия);
        * модель frozen (наследует ``ProjectionArtifact``).
    """

    strategy: str = Field(min_length=1)
    model: EmbeddingModelRef
    dimension: int = Field(ge=1)
    vector_count: int = Field(ge=0)

    @model_validator(mode="after")
    def _check_vector_projection(self) -> Self:
        """Принуждает тип ``vector`` и согласованность размерности с моделью.

        Нарушение — программная ошибка построения адаптера (неверный тип или
        рассогласованная размерность), не доменный отказ границы.

        Raises:
            ValueError: ``projection_type`` не ``vector`` либо ``dimension`` не
                равна ``model.dimension``.
        """
        if self.projection_type != "vector":
            msg = (
                f"артефакт векторной проекции обязан нести тип 'vector', "
                f"получено {self.projection_type!r}"
            )
            raise ValueError(msg)
        if self.dimension != self.model.dimension:
            msg = (
                f"размерность проекции {self.dimension} не равна размерности "
                f"модели {self.model.dimension}"
            )
            raise ValueError(msg)
        return self


def require_vector_artifact(artifact: ProjectionArtifact) -> VectorProjectionArtifact:
    """Сужает артефакт проекции до векторного; иное — программная ошибка вызова.

    Единая точка сужения для потребителей векторных артефактов (адаптер типа
    ``vector`` CH-012 и оркестратор ревекторизации CH-015; fix-раунд 1 CH-015,
    m6 — дубли сужения устранены): порт ``DataProjection`` оперирует базовым
    :class:`ProjectionArtifact`, а векторные операции работают только со СВОИМИ
    артефактами. Чужой артефакт — ошибка программирования, не доменный отказ
    границы.

    Raises:
        ValueError: артефакт не является :class:`VectorProjectionArtifact`.
    """
    if not isinstance(artifact, VectorProjectionArtifact):
        msg = (
            f"векторная операция требует VectorProjectionArtifact, "
            f"получен {type(artifact).__name__}"
        )
        raise ValueError(msg)
    return artifact


__all__ = [
    "ChunkingStrategyRef",
    "EmbeddingModelRef",
    "ExecutionMode",
    "VectorEmbedding",
    "VectorProjectionArtifact",
    "VectorRecord",
    "VectorSource",
    "VectorSourceVersion",
    "VectorTransformation",
    "VectorizationRequest",
    "require_vector_artifact",
]
