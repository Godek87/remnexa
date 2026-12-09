"""Эталонный RLS-адаптер скоуп-слоя (CH-002, design.md: вариант 1).

Принуждение — в СУБД: политики Row-Level Security по
``current_setting('app.tenant_id')``; фабрика выставляет GUC при выдаче
соединения и не выдаёт соединение без скоупа. Дисциплина ролей — часть
контракта: роль приложения не имеет ни SUPERUSER, ни BYPASSRLS
(:meth:`ScopedPostgres.verify_role_discipline`).
"""

from contextlib import contextmanager
from typing import TYPE_CHECKING

import psycopg

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

if TYPE_CHECKING:
    from collections.abc import Iterator

    from brain_fabric.domain.scope import TenantScope

APP_TENANT_GUC = "app.tenant_id"


class ScopedPostgres:
    """Фабрика скоупленных соединений PostgreSQL поверх RLS."""

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (без BYPASSRLS) явной зависимостью."""
        self._dsn = dsn

    @contextmanager
    def connection(self, scope: TenantScope | None) -> Iterator[psycopg.Connection]:
        """Выдаёт соединение с выставленным скоупом арендатора.

        GUC ``app.tenant_id`` действует до конца сессии; политики RLS вида
        ``USING (tenant_id = current_setting('app.tenant_id', true))``
        ограничивают каждый запрос скоупом.

        Raises:
            FaultError: ``scope.missing_tenant`` — соединение без скоупа
                не выдаётся.
        """
        checked = require_scope(scope)
        with psycopg.connect(self._dsn) as conn:
            conn.execute(
                "SELECT set_config(%s, %s, false)", (APP_TENANT_GUC, checked.tenant_id)
            )
            yield conn

    def verify_role_discipline(self) -> None:
        """Проверяет, что роль фабрики не может обойти RLS.

        Вызывается на старте приложения (fail fast, стандарт §17): роль с
        SUPERUSER или BYPASSRLS обходит политики молча — такое соединение
        приложению не выдаётся вообще.

        Raises:
            FaultError: ``scope.escalation_denied`` — роль обходит RLS.
        """
        with psycopg.connect(self._dsn) as conn:
            row = conn.execute(
                "SELECT rolsuper OR rolbypassrls FROM pg_roles"
                " WHERE rolname = current_user"
            ).fetchone()
        if row is None or row[0]:
            raise_fault(
                "scope.escalation_denied",
                "роль фабрики обходит RLS (SUPERUSER/BYPASSRLS) — запрещено",
            )
