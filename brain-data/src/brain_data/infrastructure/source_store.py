"""Скоупленное хранилище манифестов источников (infrastructure, CH-007).

Референс той же формы, что ``InMemoryScopedStore`` brain-fabric (CH-002): каждая
точка доступа требует ``TenantScope`` первым аргументом, чужой арендатор
неотличим от «не существует». Эталонное принуждение — PostgreSQL под RLS
(design.md §2, паттерн ``postgres_scope``); живой адаптер — объём D2. Здесь —
in-memory реализация порта для юнит-тестов и семантики.
"""

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

    from brain_data.domain.source import SourceManifest


class InMemorySourceStore:
    """In-memory реестр манифестов источников со скоупингом по арендатору."""

    def __init__(self) -> None:
        """Создаёт пустой реестр."""
        self._sources: dict[str, SourceManifest] = {}

    def save(
        self, scope: TenantScope | None, manifest: SourceManifest
    ) -> SourceManifest:
        """Сохраняет манифест в скоупе его арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор манифеста не совпадает
                со скоупом.
        """
        checked = require_scope(scope)
        if manifest.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"манифест арендатора {manifest.tenant_id!r}"
                f" в скоупе {checked.tenant_id!r}",
            )
        self._sources[manifest.source_id] = manifest
        return manifest

    def get(self, scope: TenantScope | None, source_id: str) -> SourceManifest | None:
        """Возвращает манифест своего арендатора; чужой неотличим от отсутствия.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        manifest = self._sources.get(source_id)
        if manifest is None or manifest.tenant_id != checked.tenant_id:
            return None
        return manifest

    def query(self, scope: TenantScope | None) -> list[SourceManifest]:
        """Возвращает манифесты только своего арендатора (скоупленный листинг).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return [
            manifest
            for manifest in self._sources.values()
            if manifest.tenant_id == checked.tenant_id
        ]
