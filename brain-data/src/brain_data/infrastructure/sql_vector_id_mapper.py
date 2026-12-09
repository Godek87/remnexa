"""Маппер canonical UUID ↔ backend-native ID под RLS + InMemory (CH-013).

Реализации порта
:class:`~brain_data.application.vector_id_mapper.VectorIdMapper` (capability
``vector-id-mapping``, design.md решение 5):

* :class:`SqlVectorIdMapper` — таблица маппинга под RLS-скоупом арендатора
  (паттерн эталонов CH-002/010: колонка ``_tenant_id`` + FORCE ROW LEVEL
  SECURITY, политика по ``current_setting('app.tenant_id')`` USING + WITH CHECK).
  Для pgvector backend-ID тождествен canonical UUID — маппер аллоцирует сам UUID
  как ``backend_id``, но через ЕДИНЫЙ интерфейс: реверс всё равно разрешается
  запросом к таблице (INV-DATA-009), а для не-PG бэкендов (uint64) тот же
  интерфейс аллоцирует производный ID. Аллокация идемпотентна — ``ON CONFLICT
  (canonical) DO NOTHING`` + RETURNING/повторное чтение;
* :class:`InMemoryVectorIdMapper` — референс той же семантики для юнит-тестов и
  in-memory контрактного стека (аллокация backend-ID тождественна canonical
  UUID, как у pgvector; форма реверса та же).

Оба скоуплены арендатором: чужой арендатор не видит маппинга (RLS/фильтр по
скоупу). Реверс несуществующего backend_id отвергается
``vector_id.reverse_unresolved``; запрос backend_id несуществующей
canonical-сущности — ``vector_id.mapping_missing``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

VECTOR_ID_MAP_SCHEMA_SQL = """
DROP TABLE IF EXISTS vector_id_map;
CREATE TABLE vector_id_map (
    _tenant_id text NOT NULL,
    collection text NOT NULL,
    canonical_uuid text NOT NULL,
    backend_id text NOT NULL,
    PRIMARY KEY (_tenant_id, collection, canonical_uuid),
    UNIQUE (_tenant_id, collection, backend_id)
);
ALTER TABLE vector_id_map ENABLE ROW LEVEL SECURITY;
ALTER TABLE vector_id_map FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS vector_id_map_tenant_isolation ON vector_id_map;
CREATE POLICY vector_id_map_tenant_isolation ON vector_id_map
    USING (_tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (_tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT ON vector_id_map TO brain_app;
"""


class InMemoryVectorIdMapper:
    """In-memory референс маппера: backend-ID тождествен canonical UUID.

    Скоуплен арендатором (ключ — ``(tenant_id, collection)``). Аллокация
    идемпотентна; реверс обязателен. Для pgvector-профиля backend_id == UUID —
    та же семантика, что у ``SqlVectorIdMapper``; для не-PG бэкендов производный
    ID подставляется вызывающим через свою фабрику ID (здесь эталон —
    тождественность).
    """

    def __init__(self) -> None:
        """Создаёт пустой маппер."""
        # (tenant, collection) -> canonical -> backend_id
        self._forward: dict[tuple[str, str], dict[str, str]] = {}
        # (tenant, collection) -> backend_id -> canonical
        self._reverse: dict[tuple[str, str], dict[str, str]] = {}

    def allocate(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> str:
        """Идемпотентно аллоцирует backend_id (== canonical UUID) в скоупе."""
        checked = require_scope(scope)
        key = (checked.tenant_id, collection)
        forward = self._forward.setdefault(key, {})
        existing = forward.get(canonical_uuid)
        if existing is not None:
            return existing
        backend_id = canonical_uuid
        forward[canonical_uuid] = backend_id
        self._reverse.setdefault(key, {})[backend_id] = canonical_uuid
        return backend_id

    def backend_id_of(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> str:
        """Возвращает backend_id известной canonical-сущности или отвергает.

        Raises:
            FaultError: ``vector_id.mapping_missing`` — маппинг не создан.
        """
        checked = require_scope(scope)
        forward = self._forward.get((checked.tenant_id, collection), {})
        backend_id = forward.get(canonical_uuid)
        if backend_id is None:
            raise_fault(
                "vector_id.mapping_missing",
                f"маппинг backend_id для canonical {canonical_uuid!r} не создан",
            )
        return backend_id

    def canonical_of(
        self, scope: TenantScope | None, collection: str, backend_id: str
    ) -> str:
        """Реверсом разрешает backend_id к canonical UUID или отвергает.

        Raises:
            FaultError: ``vector_id.reverse_unresolved`` — обратного маппинга нет.
        """
        checked = require_scope(scope)
        reverse = self._reverse.get((checked.tenant_id, collection), {})
        canonical = reverse.get(backend_id)
        if canonical is None:
            raise_fault(
                "vector_id.reverse_unresolved",
                f"обратный маппинг для backend_id {backend_id!r} не разрешён "
                "(INV-DATA-009)",
            )
        return canonical


class SqlVectorIdMapper:
    """Маппер canonical ↔ backend-ID поверх таблицы под RLS (CH-002 паттерн).

    Backend-ID для pgvector тождествен canonical UUID, но через единый
    интерфейс: аллокация идемпотентна (``ON CONFLICT DO NOTHING``), реверс —
    реальный запрос к таблице (INV-DATA-009). Скоуп арендатора — зависимость
    конструктора; операции без скоупа отвергаются ``scope.missing_tenant``.
    """

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (SELECT + INSERT, без UPDATE/DELETE)."""
        self._scoped = ScopedPostgres(dsn)

    def allocate(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> str:
        """Идемпотентно аллоцирует backend_id (== canonical UUID) под RLS.

        Повтор для той же ``canonical_uuid`` возвращает тот же backend_id
        (``ON CONFLICT (…canonical) DO NOTHING`` + чтение существующего).
        """
        checked = require_scope(scope)
        backend_id = canonical_uuid
        with self._scoped.connection(checked) as conn:
            conn.execute(
                "INSERT INTO vector_id_map"
                " (_tenant_id, collection, canonical_uuid, backend_id)"
                " VALUES (%s, %s, %s, %s)"
                " ON CONFLICT (_tenant_id, collection, canonical_uuid) DO NOTHING",
                (checked.tenant_id, collection, canonical_uuid, backend_id),
            )
            row = conn.execute(
                "SELECT backend_id FROM vector_id_map"
                " WHERE collection = %s AND canonical_uuid = %s",
                (collection, canonical_uuid),
            ).fetchone()
        return cast("tuple[str]", row)[0]

    def backend_id_of(
        self, scope: TenantScope | None, collection: str, canonical_uuid: str
    ) -> str:
        """Возвращает backend_id известной canonical-сущности под RLS.

        Raises:
            FaultError: ``vector_id.mapping_missing`` — маппинг не создан.
        """
        checked = require_scope(scope)
        with self._scoped.connection(checked) as conn:
            row = conn.execute(
                "SELECT backend_id FROM vector_id_map"
                " WHERE collection = %s AND canonical_uuid = %s",
                (collection, canonical_uuid),
            ).fetchone()
        if row is None:
            raise_fault(
                "vector_id.mapping_missing",
                f"маппинг backend_id для canonical {canonical_uuid!r} не создан",
            )
        return cast("str", row[0])

    def canonical_of(
        self, scope: TenantScope | None, collection: str, backend_id: str
    ) -> str:
        """Реверсом разрешает backend_id к canonical UUID под RLS (INV-DATA-009).

        Raises:
            FaultError: ``vector_id.reverse_unresolved`` — обратного маппинга нет.
        """
        checked = require_scope(scope)
        with self._scoped.connection(checked) as conn:
            row = conn.execute(
                "SELECT canonical_uuid FROM vector_id_map"
                " WHERE collection = %s AND backend_id = %s",
                (collection, backend_id),
            ).fetchone()
        if row is None:
            raise_fault(
                "vector_id.reverse_unresolved",
                f"обратный маппинг для backend_id {backend_id!r} не разрешён "
                "(INV-DATA-009)",
            )
        return cast("str", row[0])


__all__ = [
    "VECTOR_ID_MAP_SCHEMA_SQL",
    "InMemoryVectorIdMapper",
    "SqlVectorIdMapper",
]
