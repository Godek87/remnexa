"""Durable namespace CAS поверх Fabric ScopedPostgres и PostgreSQL FORCE RLS."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from pydantic import ValidationError

from brain_memory.domain.models import MemoryState

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

_SCHEMA = """
CREATE TABLE IF NOT EXISTS brain_memory_state_v1 (
    tenant_id text NOT NULL,
    namespace_key text NOT NULL,
    generation bigint NOT NULL CHECK (generation >= 0),
    body jsonb NOT NULL,
    PRIMARY KEY (tenant_id, namespace_key),
    CHECK (octet_length(body::text) <= 8388608)
);
ALTER TABLE brain_memory_state_v1 ENABLE ROW LEVEL SECURITY;
ALTER TABLE brain_memory_state_v1 FORCE ROW LEVEL SECURITY;
"""
_POLICY = """
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname=current_schema()
 AND tablename='brain_memory_state_v1' AND policyname='brain_memory_tenant') THEN
 CREATE POLICY brain_memory_tenant ON brain_memory_state_v1
 USING (tenant_id = current_setting('app.tenant_id', true))
 WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
 END IF;
END $$;
"""


def _driver_error() -> type[Exception]:
    """Загружает драйвер лениво; отсутствие backend — штатный fault границы."""
    try:
        import psycopg
    except ImportError:
        raise_fault("memory.unavailable", "установите brain-memory[postgres]")
    return psycopg.Error


class PostgresMemoryStore:
    """Не создаёт второй scope-layer; конструктор проверяет дисциплину роли."""

    def __init__(self, scoped: ScopedPostgres) -> None:
        """Принимает готовую фабрику; DSN и секреты не входят в memory record."""
        self._scoped = scoped
        driver_error = _driver_error()
        try:
            self._scoped.verify_role_discipline()
        except driver_error:
            raise_fault("memory.unavailable", "проверка хранилища памяти недоступна")

    def initialize(self, namespace: MemoryNamespace) -> None:
        """Явно применяет схему v1; runtime-read не делает DDL."""
        driver_error = _driver_error()

        try:
            with self._scoped.connection(namespace.scope) as conn:
                conn.execute(_SCHEMA)
                conn.execute(_POLICY)
        except driver_error:
            raise_fault("memory.unavailable", "схема памяти недоступна")

    def load(self, namespace: MemoryNamespace) -> MemoryState:
        """Читает точный namespace под RLS; несовместимая схема отвергается."""
        driver_error = _driver_error()

        try:
            with self._scoped.connection(namespace.scope) as conn:
                row = conn.execute(
                    "SELECT generation, body FROM brain_memory_state_v1 "
                    "WHERE tenant_id=%s AND namespace_key=%s",
                    (namespace.scope.tenant_id, namespace.key),
                ).fetchone()
        except driver_error:
            raise_fault("memory.unavailable", "чтение памяти недоступно")
        if row is None:
            return MemoryState(namespace=namespace)
        try:
            state = MemoryState.model_validate(row[1])
        except ValidationError:
            raise_fault("memory.invalid", "несовместимое состояние памяти")
        if state.namespace != namespace or state.generation != row[0]:
            raise_fault("memory.invalid", "нарушена идентичность снимка")
        return state

    def commit(self, state: MemoryState, expected_generation: int) -> None:
        """CAS атомарно сохраняет события и квитанции; не затирает чужой commit."""
        driver_error = _driver_error()

        if state.generation != expected_generation + 1:
            raise_fault("memory.invalid", "неверное поколение commit")
        body = state.model_dump_json()
        if len(body.encode()) > 8_000_000:
            raise_fault("memory.limit", "снимок превышает бюджет хранения")
        ns = state.namespace
        try:
            with self._scoped.connection(ns.scope) as conn:
                if expected_generation == 0:
                    cursor = conn.execute(
                        "INSERT INTO brain_memory_state_v1 VALUES (%s,%s,%s,%s::jsonb) "
                        "ON CONFLICT DO NOTHING",
                        (ns.scope.tenant_id, ns.key, state.generation, body),
                    )
                else:
                    cursor = conn.execute(
                        "UPDATE brain_memory_state_v1 SET generation=%s,body=%s::jsonb "
                        "WHERE tenant_id=%s AND namespace_key=%s AND generation=%s",
                        (
                            state.generation,
                            body,
                            ns.scope.tenant_id,
                            ns.key,
                            expected_generation,
                        ),
                    )
                if cursor.rowcount != 1:
                    raise_fault("memory.conflict", "версия снимка изменилась")
        except driver_error:
            raise_fault("memory.unavailable", "запись памяти недоступна")
