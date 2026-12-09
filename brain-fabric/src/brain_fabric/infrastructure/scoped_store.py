"""Референс скоуп-слоя доступа к данным (CH-002, in-memory).

Демонстрирует контракт: ни одна точка доступа не работает без ``TenantScope``,
кросс-tenant ответ неотличим от «не существует», административные операции
скоупятся так же, векторный поиск идёт через pre-filter разрешённых ID.
Эталонное принуждение хранилища — RLS (``postgres_scope``); этот референс
задаёт семантику для адаптеров и контрактных тестов.
"""

from typing import TYPE_CHECKING

from pydantic import BaseModel, ConfigDict, Field

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

if TYPE_CHECKING:
    from collections.abc import Mapping


class ScopedRecord(BaseModel):
    """Запись данных со скоупом арендатора."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    data: dict[str, object]


class SearchOutcome(BaseModel):
    """Результат скоупленного векторного поиска.

    ``candidates_considered`` наблюдаемо доказывает pre-filter: в поиске
    участвовали только разрешённые скоупом векторы, а не все с последующей
    фильтрацией результата.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    matches: tuple[str, ...]
    candidates_considered: tuple[str, ...]


def require_scope(scope: TenantScope | None) -> TenantScope:
    """Возвращает скоуп или отвергает доступ без него.

    Raises:
        FaultError: ``scope.missing_tenant``.
    """
    if not isinstance(scope, TenantScope):
        raise_fault("scope.missing_tenant", "доступ к данным без TenantScope")
    return scope


class InMemoryScopedStore:
    """In-memory хранилище записей: каждая точка доступа требует скоуп."""

    def __init__(self) -> None:
        """Создаёт пустое хранилище."""
        self._records: dict[str, ScopedRecord] = {}

    def save(
        self, scope: TenantScope | None, raw: Mapping[str, object]
    ) -> ScopedRecord:
        """Сохраняет запись в скоупе; запись без tenant_id отвергается.

        Raises:
            FaultError: ``scope.missing_tenant`` — нет скоупа или записи без
                ``tenant_id``; ``scope.escalation_denied`` — tenant записи не
                совпадает со скоупом.
        """
        checked = require_scope(scope)
        tenant = raw.get("tenant_id")
        if not isinstance(tenant, str) or not tenant:
            raise_fault("scope.missing_tenant", "запись без tenant_id отвергнута")
        if tenant != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"запись арендатора {tenant!r} в скоупе {checked.tenant_id!r}",
            )
        record = ScopedRecord.model_validate(dict(raw))
        self._records[record.id] = record
        return record

    def get(self, scope: TenantScope | None, record_id: str) -> ScopedRecord | None:
        """Возвращает запись своего арендатора; чужая неотличима от отсутствующей.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        record = self._records.get(record_id)
        if record is None or record.tenant_id != checked.tenant_id:
            return None
        return record

    def query(
        self, scope: TenantScope | None, *, kind: str | None = None
    ) -> list[ScopedRecord]:
        """Возвращает записи скоупа (опционально по виду).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return [
            record
            for record in self._records.values()
            if record.tenant_id == checked.tenant_id
            and (kind is None or record.kind == kind)
        ]

    def admin_list(self, scope: TenantScope | None) -> list[ScopedRecord]:
        """Административный листинг: скоупится так же, как пользовательский.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        return self.query(scope)


class InMemoryScopedVectorIndex:
    """Векторный индекс со скоупингом через pre-filter разрешённых ID."""

    def __init__(self) -> None:
        """Создаёт пустой индекс (общий бэкенд для всех арендаторов)."""
        self._vectors: dict[str, tuple[str, tuple[float, ...]]] = {}

    def upsert(
        self,
        scope: TenantScope | None,
        vector_id: str,
        vector: tuple[float, ...],
    ) -> None:
        """Записывает вектор в скоупе арендатора.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        self._vectors[vector_id] = (checked.tenant_id, vector)

    def search(
        self, scope: TenantScope | None, query: tuple[float, ...]
    ) -> SearchOutcome:
        """Ищет только среди векторов, разрешённых скоупом (pre-filter).

        Пустой allowed-set даёт пустой результат, а не ошибку и не полный поиск.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        allowed = tuple(
            vector_id
            for vector_id, (tenant, _) in self._vectors.items()
            if tenant == checked.tenant_id
        )
        matches = tuple(
            vector_id for vector_id in allowed if self._vectors[vector_id][1] == query
        )
        return SearchOutcome(matches=matches, candidates_considered=allowed)
