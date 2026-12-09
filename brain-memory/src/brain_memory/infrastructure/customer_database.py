"""ScopedPostgres с разрешением секрета в момент соединения и таймаутами."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING

from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

if TYPE_CHECKING:
    from collections.abc import Iterator

    import psycopg
    from brain_data.application.secrets import SecretStore
    from brain_data.infrastructure.pgvector_backend import PgVectorBackend
    from brain_fabric.domain.scope import TenantScope


class CustomerPostgres(ScopedPostgres):
    """Сохраняет Fabric RLS seam, не хранит DSN между операциями."""

    def __init__(self, secrets: SecretStore, reference: str) -> None:
        """Запоминает ссылку; драйвер загружается только для server extra."""
        self._secrets = secrets
        self._reference = reference

    def _factory(self) -> ScopedPostgres:
        from psycopg.conninfo import conninfo_to_dict, make_conninfo

        original = self._secrets.get(self._reference)
        options = str(conninfo_to_dict(original).get("options") or "")
        dsn = make_conninfo(
            original,
            connect_timeout=5,
            options=(
                options + " -c statement_timeout=5000 -c lock_timeout=2000 "
                "-c idle_in_transaction_session_timeout=10000"
            ),
        )
        return ScopedPostgres(dsn)

    @contextmanager
    def connection(self, scope: TenantScope | None) -> Iterator[psycopg.Connection]:
        """Открывает RLS-соединение с ограниченным временем ожидания."""
        with self._factory().connection(scope) as conn:
            yield conn

    def vector_backend(self, scope: TenantScope) -> PgVectorBackend:
        """Pgvector backend over this same late-resolved, time-limited pool."""
        from brain_data.infrastructure.pgvector_backend import PgVectorBackend

        backend = PgVectorBackend("", scope)
        backend._scoped = self
        return backend

    def verify_role_discipline(self) -> None:
        """Отклоняет SUPERUSER/BYPASSRLS через существующую проверку Fabric."""
        self._factory().verify_role_discipline()
