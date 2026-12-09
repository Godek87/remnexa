"""Резолвинг попадания поиска в исходную запись (CH-014, application).

Порт :class:`SourceRecordResolver` замыкает INV-DATA-009 на уровне поиска
(design.md решение 5): каждый ``backend_id`` из ``filtered_search`` реверсится
``VectorIdMapper`` (CH-013) в canonical UUID, а по провенансу CH-012 (``вектор →
provenance → запись → версия → снапшот``) собирается :class:`ResolvedSource` —
canonical ``entity_id``, :class:`SourceRecordRef`, версия источника и цепочка
lineage до снапшота. Нереверсируемое/неразрешимое попадание отвергается
``search.result_unresolved`` — результат НЕ отдаётся полу-заполненным (тихий
пропуск запрещён).

Порт живёт в application и зависит только от домена; обход провенанса CH-012 (в
т. ч. чтение артефакта датасета) — за адаптером
:class:`~brain_data.infrastructure.provenance_source_resolver.ProvenanceSourceResolver`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from pydantic import BaseModel, ConfigDict, Field

from brain_data.application.search_result import SourceRecordRef
from brain_data.domain.vectorization import VectorSourceVersion

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope


class ResolvedSource(BaseModel):
    """Разрешённое попадание: canonical сущность + запись + версия + lineage.

    Итог резолвинга ``backend_id`` в источник (INV-DATA-009). Несёт всё, чем
    :class:`~brain_data.application.search_result.SearchService` обогащает хит до
    :class:`~brain_data.application.search_result.SearchResult`, кроме score и
    меток пути (их знает сервис). Полу-заполненного :class:`ResolvedSource` не
    бывает: нерезолвимое попадание отвергается ``search.result_unresolved`` ДО
    его конструирования.

    Инварианты (construction-time, принуждаются pydantic):
        * ``entity_id`` непуст — canonical UUID сущности;
        * ``source_record_ref`` — исходная запись (PK);
        * ``source_version`` — версия источника (snapshot_id/lsn);
        * ``lineage`` непуст — обратный путь до снапшота;
        * модель frozen.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    entity_id: str = Field(min_length=1)
    source_record_ref: SourceRecordRef
    source_version: VectorSourceVersion
    lineage: tuple[str, ...] = Field(min_length=1)
    metadata: dict[str, object] = Field(default_factory=dict)


class SourceRecordResolver(Protocol):
    """Порт резолвинга ``backend_id`` в исходную запись (INV-DATA-009).

    Реализация обязана: реверсом ``VectorIdMapper`` (CH-013) разрешить
    ``backend_id`` к canonical UUID, а по провенансу CH-012 собрать
    :class:`ResolvedSource`. Нереверсируемый ``backend_id`` (был удалён,
    рассинхрон маппинга) или неразрешимый провенанс отвергается
    ``search.result_unresolved`` — результат не отдаётся полу-заполненным.
    """

    def resolve(
        self,
        scope: TenantScope | None,
        collection: str,
        backend_id: str,
        index_version: str,
    ) -> ResolvedSource:
        """Разрешает ``backend_id`` попадания в :class:`ResolvedSource`.

        Args:
            scope: скоуп арендатора (реверс маппинга скоуплен, RLS).
            collection: коллекция бэкенда попадания.
            backend_id: backend-native ID из ``SearchHit`` (CH-013).
            index_version: версия индекса, из которой взято попадание (для
                lineage единого согласованного коммита).

        Returns:
            :class:`ResolvedSource` — canonical сущность, запись, версия, lineage.

        Raises:
            FaultError: ``search.result_unresolved`` — попадание не реверсируется
                к canonical UUID либо провенанс не разрешается к записи.
        """
        ...


__all__ = ["ResolvedSource", "SourceRecordResolver"]
