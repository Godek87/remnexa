"""ProvenanceSourceResolver — резолвинг попадания в источник (CH-014, infra).

Живой адаптер порта
:class:`~brain_data.application.source_resolver.SourceRecordResolver` (design.md
решение 5, INV-DATA-009): реверсом ``VectorIdMapper`` (CH-013) разрешает
``backend_id → canonical UUID``, по провенансу CH-012 (полный
:class:`~brain_data.domain.vectorization.VectorRecord`, читаемый из бэкенда)
собирает :class:`~brain_data.application.source_resolver.ResolvedSource`:
canonical ``entity_id``, ссылку на исходную запись (PK), версию источника и
цепочку lineage до снапшота.

Нереверсируемый ``backend_id`` (``vector_id.reverse_unresolved`` маппера) или
отсутствие провенанса записи отвергается ``search.result_unresolved`` — результат
НЕ отдаётся полу-заполненным (тихий пропуск запрещён). Обход провенанса —
через порт :class:`VectorProvenanceLookup`: и in-memory-, и pgvector-бэкенды
читают полный ``VectorRecord`` (в pgvector — из колонки ``record jsonb``), так
что резолвер живёт над обоими без импорта драйвера.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from brain_fabric.domain.fault import FaultError, raise_fault

from brain_data.application.search_result import SourceRecordRef
from brain_data.application.source_resolver import ResolvedSource

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.vector_id_mapper import VectorIdMapper
    from brain_data.domain.vectorization import VectorRecord


class VectorProvenanceLookup(Protocol):
    """Порт чтения провенанса записи по canonical UUID (CH-012 в бэкенде).

    И in-memory-, и pgvector-бэкенды несут полный ``VectorRecord`` рядом с
    вектором (``record jsonb`` в pgvector) — провенанс читается из бэкенда без
    внешнего словаря (INV-DATA-001/009). Реализация — тонкая обёртка над
    ``records(collection)`` бэкенда, скоупленная арендатором.
    """

    def record_for(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> VectorRecord | None:
        """Возвращает запись вектора по canonical UUID или ``None`` (нет записи)."""
        ...


class _RecordsSource(Protocol):
    """Наблюдательный ``records(collection)`` бэкенда/писателя (для lookup)."""

    def records(self, collection: str) -> tuple[VectorRecord, ...]:
        """Возвращает записи коллекции (с провенансом) под скоупом бэкенда."""
        ...


class BackendProvenanceLookup:
    """Адаптер :class:`VectorProvenanceLookup` над ``records(collection)`` бэкенда.

    Читает записи коллекции у бэкенда (in-memory writer / ``PgVectorWriter``) и
    ищет запись, чей ``vector_id`` == canonical UUID. Для pgvector-профиля
    backend_id тождествен canonical UUID (маппер аллоцирует сам UUID) — поиск по
    ``vector_id`` разрешает провенанс к записи. Скоуп арендатора несёт сам бэкенд
    (конструирован со скоупом) — RLS/tenant-граница держится на его стороне.
    """

    def __init__(self, records_source: _RecordsSource) -> None:
        """Принимает бэкенд/писатель с наблюдательным ``records(collection)``."""
        self._records_source = records_source

    def record_for(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> VectorRecord | None:
        """Ищет запись коллекции с ``vector_id == canonical_uuid``.

        ``scope`` присутствует ради единообразия порта; фактическую
        tenant-границу принуждает сам бэкенд (RLS/scoped-коллекция) при чтении
        ``records``.
        """
        _ = scope
        for record in self._records_source.records(collection):
            if record.vector_id == canonical_uuid:
                return record
        return None


class ProvenanceSourceResolver:
    """Живой резолвер попадания в источник: реверс + провенанс CH-012.

    Зависимости конструкторные: маппер ID (реверс backend_id → UUID) и lookup
    провенанса (запись по UUID). Нереверсируемый/неразрешимый хит отвергается
    ``search.result_unresolved`` — полу-заполненного результата не бывает.
    """

    def __init__(
        self, *, id_mapper: VectorIdMapper, provenance: VectorProvenanceLookup
    ) -> None:
        """Принимает маппер ID (CH-013) и lookup провенанса (CH-012)."""
        self._id_mapper = id_mapper
        self._provenance = provenance

    def resolve(
        self,
        scope: TenantScope | None,
        collection: str,
        backend_id: str,
        index_version: str,
    ) -> ResolvedSource:
        """Разрешает ``backend_id`` попадания в :class:`ResolvedSource`.

        (1) реверс backend_id → canonical UUID (``VectorIdMapper``); (2)
        провенанс записи по UUID (CH-012); (3) сборка ссылки на запись, версии
        источника и lineage до снапшота. Любой обрыв цепочки —
        ``search.result_unresolved`` (INV-DATA-009).

        Raises:
            FaultError: ``search.result_unresolved`` — backend_id не
                реверсируется к canonical UUID либо провенанс не разрешается к
                записи.
        """
        canonical = self._reverse(scope, collection, backend_id)
        record = self._provenance.record_for(scope, collection, canonical)
        if record is None:
            raise_fault(
                "search.result_unresolved",
                f"провенанс записи для canonical {canonical!r} не разрешён — "
                "результат не отдаётся без источника (INV-DATA-009)",
            )
        return ResolvedSource(
            entity_id=canonical,
            source_record_ref=SourceRecordRef.from_vector_source(record.source),
            source_version=record.source_version,
            lineage=_build_lineage(record, index_version),
        )

    def _reverse(
        self, scope: TenantScope | None, collection: str, backend_id: str
    ) -> str:
        """Реверсит backend_id → canonical UUID; обрыв → ``search.result_unresolved``.

        Раскодирует отказ маппера (``vector_id.reverse_unresolved``) в доменный
        отказ поиска: попадание, не разрешимое к записи, отвергается на границе
        поиска (не пробрасывается низкоуровневый fault маппера).

        Raises:
            FaultError: ``search.result_unresolved`` — реверс не разрешён.
        """
        try:
            return self._id_mapper.canonical_of(scope, collection, backend_id)
        except FaultError as exc:
            raise_fault(
                "search.result_unresolved",
                f"backend_id {backend_id!r} не реверсируется к canonical UUID: "
                f"{exc.fault.message}",
            )


def _build_lineage(
    record: VectorRecord, index_version: str
) -> tuple[str, str, str, str]:
    """Строит обратный путь попадания до снапшота (lineage результата).

    Цепочка вектор → запись → версия источника → снапшот, привязанная к версии
    индекса единого видимого коммита (design.md решения 5, 7): по ней результат
    объясним до конкретного снапшота источника.
    """
    source = record.source
    version = record.source_version
    return (
        f"index:{index_version}",
        f"vector:{record.vector_id}",
        f"record:{source.system}/{source.database}/{source.table}",
        f"snapshot:{version.snapshot_id}",
    )


__all__ = [
    "BackendProvenanceLookup",
    "ProvenanceSourceResolver",
    "VectorProvenanceLookup",
]
