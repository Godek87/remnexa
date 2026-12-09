"""In-memory эталон состояния текущей версии проекции (CH-015 fix-раунд 1, C1).

Референс порта
:class:`~brain_data.application.semantic_change_detector.ProjectionRowState`:
«прежнее состояние проекции» для семантического детектора — ПОСЛЕДНЕЕ
применённое к записи представление (рулинг контроллера), не исходный снапшот
датасета. Снимок строки (+ epoch его дельты — ключ доминирования для
out-of-order-инкрементов, F2) фиксируется при каждом применённом инкременте
(``record_row`` ПОСЛЕ публикации версии — F3), снимается при удалении
(``forget_row``) и читается детектором (``latest_row``). Скоуплен арендатором
(ключ включает ``tenant_id`` — паттерн in-memory эталонов CH-002/014);
детерминирован: ключ записи — сортированные пары первичного ключа.

MVP-граница (F4, зафиксировано рулингом): состояние per-process — после
рестарта снимков нет, и каждая запись консервативно перевекторизуется по разу
(правило F1 «нет снимка → значимо»); корректность от долговечности состояния
НЕ зависит, durable-адаптер — follow-up-оптимизация, не MVP.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.infrastructure.scoped_store import require_scope

from brain_data.application.semantic_change_detector import RowStateSnapshot

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope


def _row_key(
    tenant_id: str, collection: str, primary_key: dict[str, str]
) -> tuple[str, str, tuple[tuple[str, str], ...]]:
    """Детерминированный ключ записи: (tenant, collection, сортированный PK)."""
    return (tenant_id, collection, tuple(sorted(primary_key.items())))


class InMemoryProjectionRowState:
    """Эталон снимков применённых строк проекции (прежнее состояние, C1).

    Повтор ``record_row`` той же записи перезаписывает снимок (идемпотентно
    к повтору той же дельты); ``forget_row`` отсутствующей записи — no-op
    (идемпотентность crash-повтора удаления). Чужой арендатор не видит чужих
    снимков (ключ включает ``tenant_id``).
    """

    def __init__(self) -> None:
        """Создаёт пустое хранилище снимков."""
        self._rows: dict[
            tuple[str, str, tuple[tuple[str, str], ...]], RowStateSnapshot
        ] = {}

    def record_row(
        self,
        scope: TenantScope | None,
        collection: str,
        primary_key: dict[str, str],
        row: dict[str, object],
        *,
        source_epoch: str,
    ) -> None:
        """Фиксирует снимок применённой строки и epoch её дельты (после publish).

        Raises:
            FaultError: ``scope.missing_tenant`` — вызов без скоупа.
        """
        checked = require_scope(scope)
        self._rows[_row_key(checked.tenant_id, collection, primary_key)] = (
            RowStateSnapshot(row=dict(row), source_epoch=source_epoch)
        )

    def forget_row(
        self,
        scope: TenantScope | None,
        collection: str,
        primary_key: dict[str, str],
    ) -> None:
        """Снимает состояние удалённой записи (последующий переввод — «новая»).

        Raises:
            FaultError: ``scope.missing_tenant`` — вызов без скоупа.
        """
        checked = require_scope(scope)
        self._rows.pop(_row_key(checked.tenant_id, collection, primary_key), None)

    def latest_row(
        self,
        scope: TenantScope | None,
        collection: str,
        primary_key: dict[str, str],
    ) -> RowStateSnapshot | None:
        """Возвращает снимок последнего применённого состояния либо ``None``.

        Raises:
            FaultError: ``scope.missing_tenant`` — вызов без скоупа.
        """
        checked = require_scope(scope)
        snapshot = self._rows.get(_row_key(checked.tenant_id, collection, primary_key))
        if snapshot is None:
            return None
        return RowStateSnapshot(
            row=dict(snapshot.row), source_epoch=snapshot.source_epoch
        )


__all__ = ["InMemoryProjectionRowState"]
