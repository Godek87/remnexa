"""Формы продуктового поиска уровня приложения (CH-014, application).

Продуктовый семантический поиск поверх контракта бэкенда CH-013 обогащает
``SearchHit`` (``backend_id`` + ``score``, БЕЗ прав и lineage — CH-013 сознательно
оставил это на CH-014) правами, провенансом и версией индекса. Здесь —
иммутабельные значения-модели этого API (сервис-оркестратор —
:mod:`brain_data.application.search_service`):

* :class:`SourceRecordRef` — ссылка на исходную запись (система/БД/таблица + PK):
  реверс ``backend_id → canonical UUID`` (CH-013) + провенанс CH-012 доводят
  каждое попадание до конкретной строки (INV-DATA-009);
* :class:`SearchResult` — форма результата УРОВНЯ ПРИЛОЖЕНИЯ (design.md решение
  1): скор, canonical ``entity_id``, ``source_record_ref``, ``source_version``,
  ``metadata``, скоуп прав ``access_scope``, ``lineage`` (обратный путь до
  снапшота), ``index_version`` и метки пути (``provider`` / ``degraded``).
  ОТЛИЧАЕТСЯ от ``SearchHit`` бэкенда: приложение обогащает хит правами и
  провенансом, контракт хранилища остаётся чистым;
* :class:`SearchQuery` — вход поиска: текст ИЛИ вектор, ``k``, ``subject`` (для
  pre-filter прав) и необязательный ``as_of_epoch`` (исторический поиск);
* :class:`SearchResponse` — итог: список :class:`SearchResult`, ``provider``,
  ``degraded`` и ``index_version`` видимой (или реплей-) версии индекса.

Все модели frozen.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from brain_data.domain.vectorization import VectorSource, VectorSourceVersion

type SearchProvider = Literal["vector", "lexical"]
"""Каким движком получен результат (design.md решение 1, 6).

``vector`` — штатный k-NN векторного бэкенда; ``lexical`` — деградация на
lexical provider (PostgreSQL ``tsvector``) через реестр здоровья CH-006. Метка
несётся и результатом, и ответом — деградация наблюдаема, не молчалива.
"""


class SourceRecordRef(BaseModel):
    """Ссылка на исходную запись попадания: путь к таблице + первичный ключ.

    Собирается резолвером источника (:class:`SourceRecordResolver`) по реверсу
    ``backend_id → canonical UUID`` (CH-013) и провенансу CH-012 (``вектор →
    provenance → запись → версия → снапшот``). По ней результат разрешим к
    конкретной строке (INV-DATA-009); полу-заполненный результат без ссылки не
    отдаётся — нереверсируемое попадание отвергается ``search.result_unresolved``.

    Инварианты (construction-time, принуждаются pydantic):
        * ``system`` / ``database`` / ``table`` непусты — путь к исходной таблице;
        * ``primary_key`` непусто — без PK запись не разрешима обратно к строке
          (INV-DATA-009);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    system: str = Field(min_length=1)
    database: str = Field(min_length=1)
    table: str = Field(min_length=1)
    primary_key: dict[str, str] = Field(min_length=1)

    @classmethod
    def from_vector_source(cls, source: VectorSource) -> SourceRecordRef:
        """Строит ссылку из провенанса вектора CH-012 (``VectorSource``)."""
        return cls(
            system=source.system,
            database=source.database,
            table=source.table,
            primary_key=dict(source.primary_key),
        )


class SearchResult(BaseModel):
    """Результат поиска УРОВНЯ ПРИЛОЖЕНИЯ: хит + права + провенанс (design.md 1).

    Обогащённый ``SearchHit`` (CH-013): к ``score`` + backend-хиту добавлены
    canonical сущность, ссылка на исходную запись, версия источника, метаданные,
    скоуп прав, lineage и версия индекса. ``provider`` / ``degraded`` отражают,
    каким путём получен результат (vector штатно или lexical в деградации).

    Инварианты (construction-time, принуждаются pydantic):
        * ``entity_id`` непуст — canonical UUID сущности (первичен, CH-013);
        * ``source_record_ref`` — исходная запись (INV-DATA-009);
        * ``source_version`` — версия источника (snapshot_id/lsn);
        * ``access_scope`` непуст — скоуп прав, в котором результат виден
          subject'у (арендатор subject'а);
        * ``lineage`` — обратный путь до снапшота (кортеж шагов провенанса);
        * ``index_version`` непуст — версия индекса, из которой взят результат
          (для исторического поиска — версия реплей-индекса эпохи);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    score: float
    entity_id: str = Field(min_length=1)
    source_record_ref: SourceRecordRef
    source_version: VectorSourceVersion
    metadata: dict[str, object] = Field(default_factory=dict)
    access_scope: str = Field(min_length=1)
    lineage: tuple[str, ...] = Field(min_length=1)
    index_version: str = Field(min_length=1)
    provider: SearchProvider
    degraded: bool = False


class SearchQuery(BaseModel):
    """Вход поиска: текст ИЛИ вектор, k, subject, необязательный epoch.

    Ровно один из ``text`` / ``query_vector`` задан (принуждается валидатором):
    текст эмбеддится моделью видимой версии индекса, вектор передаётся как есть
    (в том же эмбеддинг-пространстве). ``subject`` — за кого спрашивается доступ
    (pre-filter прав через ``PolicyRuntime``). ``as_of_epoch`` задан ⇒
    исторический поиск: выбор реплей-версии индекса эпохи, но права — текущие.

    Инварианты (construction-time, принуждаются pydantic + валидатор):
        * задан ровно один из ``text`` / ``query_vector``;
        * ``k`` ≥ 1 — число ближайших;
        * ``subject`` непуст — поиск всегда за конкретного subject'а (права);
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    text: str | None = None
    query_vector: tuple[float, ...] | None = None
    k: int = Field(ge=1)
    subject: str = Field(min_length=1)
    as_of_epoch: str | None = None

    @model_validator(mode="after")
    def _check_one_query_form(self) -> SearchQuery:
        """Принуждает ровно одну форму запроса (текст XOR вектор).

        Raises:
            ValueError: заданы обе формы или ни одной — форма запроса
                неоднозначна (программная ошибка вызова, не доменный отказ).
        """
        has_text = self.text is not None
        has_vector = self.query_vector is not None
        if has_text == has_vector:
            msg = "запрос задаёт ровно один из text / query_vector"
            raise ValueError(msg)
        if has_text and not self.text:
            msg = "text запроса не может быть пустой строкой"
            raise ValueError(msg)
        if has_vector and not self.query_vector:
            msg = "query_vector запроса не может быть пустым"
            raise ValueError(msg)
        return self


class SearchResponse(BaseModel):
    """Итог поиска: результаты + метки пути + версия индекса.

    ``results`` уже пропущены через pre-filter прав и резолвинг в источник
    (полу-заполненных нет). ``provider`` / ``degraded`` — метки пути (vector или
    lexical-деградация); ``index_version`` — версия видимой (или реплей-) версии
    индекса, из которой взяты результаты (единый согласованный коммит,
    design.md решение 7). Пустой ``results`` при успехе — валидный ответ
    «ничего» (пустой allowed-set), НЕ ошибка.

    Инварианты (construction-time, принуждаются pydantic):
        * ``index_version`` непуст — ответ всегда несёт версию индекса;
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    results: tuple[SearchResult, ...] = ()
    provider: SearchProvider
    degraded: bool = False
    index_version: str = Field(min_length=1)


__all__ = [
    "SearchProvider",
    "SearchQuery",
    "SearchResponse",
    "SearchResult",
    "SourceRecordRef",
]
