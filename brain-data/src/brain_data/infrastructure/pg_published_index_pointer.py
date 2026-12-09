"""PgPublishedIndexPointer — продуктовый PG-указатель версии индекса (CH-015).

Живой адаптер порта ``PublishedIndexPointer`` CH-014 (обязательство CH-014,
open question 1 + рулинг: паттерн CH-002 для MVP, включая не-PG бэкенды):

* **строка-указатель** ``index_pointer(_tenant_id, version)`` под FORCE ROW
  LEVEL SECURITY — одна согласованная ``(index_version, lineage, model_ref)``
  на арендатора; публикация — атомарный ``INSERT .. ON CONFLICT DO UPDATE``
  (атомарный UPDATE строки): читатель до commit видит прежнюю целостную
  версию, частично записанный индекс не наблюдаем (design.md решение 6);
* **реплей-версии** — отдельные строки ``index_replay(_tenant_id, epoch_id,
  version)``; ``register_replay`` = INSERT (рулинг 4: текущая видимая версия
  реплеем не затрагивается); повторная регистрация ДРУГОЙ версии той же эпохи
  отвергается ``revectorization.publish_conflict`` (не тихая перезапись),
  повтор той же версии идемпотентен;
* для не-PG бэкендов видимость всё равно в PG (данные в бэкенде) — честная
  MVP-граница (рулинг CH-014); полная per-backend commit-семантика — вне MVP
  (ADR-0002 остаток).

Версия хранится как jsonb-снимок :class:`IndexVersion` — читатель получает
ровно ту согласованную версию, что была опубликована (единый видимый commit).
RLS-паттерн — эталоны CH-002/012/014 (``PgLexicalSearchProvider``): колонка
``_tenant_id`` + политика по ``current_setting('app.tenant_id')`` — чужой
арендатор неотличим от «не существует».
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg import sql

from brain_data.application.index_version import IndexVersion

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.domain.scope import TenantScope

_TENANT_COLUMN = "_tenant_id"
_POINTER_TABLE = "index_pointer"
_REPLAY_TABLE = "index_replay"


class PgPublishedIndexPointer:
    """Живой указатель видимой/реплей-версии индекса под RLS (задачи 5.1–5.2).

    Скоуп арендатора — зависимость конструктора (паттерн скоуп-адаптеров
    CH-002/012/014); операции без скоупа отвергаются ``scope.missing_tenant``.
    Удовлетворяет и читающему порту ``PublishedIndexPointer`` CH-014
    (``visible``/``replay``), и пишущему ``PublishedIndexPointerStore`` CH-015
    (``publish``/``register_replay``).
    """

    def __init__(self, dsn: str, scope: TenantScope | None) -> None:
        """Принимает DSN роли приложения (без BYPASSRLS) и скоуп арендатора."""
        self._scoped = ScopedPostgres(dsn)
        self._scope = scope

    def publish(self, scope: TenantScope | None, version: IndexVersion) -> None:
        """Атомарно объявляет ``version`` видимой версией индекса скоупа.

        ``INSERT .. ON CONFLICT (_tenant_id) DO UPDATE`` — атомарный UPDATE
        строки-указателя: перехода «частично видимой» версии не существует,
        читатель видит прежнюю версию до commit и новую целиком после.
        Вызывается ТОЛЬКО после Validation+Lineage (шаги 12–13 пайплайна
        CH-012) — принуждается оркестратором CH-015.

        Raises:
            FaultError: ``scope.missing_tenant`` — вызов без скоупа.
        """
        require_scope(scope)
        checked = require_scope(self._scope)
        statement = sql.SQL(
            "INSERT INTO {table} ({tenant}, version) VALUES (%s, %s::jsonb)"
            " ON CONFLICT ({tenant}) DO UPDATE SET version = EXCLUDED.version"
        ).format(
            table=sql.Identifier(_POINTER_TABLE),
            tenant=sql.Identifier(_TENANT_COLUMN),
        )
        with self._scoped.connection(checked) as conn:
            self._ensure_tables(conn)
            conn.execute(statement, (checked.tenant_id, version.model_dump_json()))

    def register_replay(
        self, scope: TenantScope | None, epoch_id: str, version: IndexVersion
    ) -> None:
        """Регистрирует реплей-версию эпохи (INSERT под RLS, задача 5.2).

        Текущая видимая версия не затрагивается (рулинг 4). Повторная
        регистрация ТОЙ ЖЕ версии идемпотентна; регистрация ДРУГОЙ версии той
        же эпохи отвергается — не тихая перезапись предыдущего реплея.

        Raises:
            FaultError: ``scope.missing_tenant`` — вызов без скоупа;
                ``revectorization.publish_conflict`` — для эпохи уже
                зарегистрирована другая реплей-версия.
        """
        require_scope(scope)
        checked = require_scope(self._scope)
        insert = sql.SQL(
            "INSERT INTO {table} ({tenant}, epoch_id, version)"
            " VALUES (%s, %s, %s::jsonb)"
            " ON CONFLICT ({tenant}, epoch_id) DO NOTHING"
        ).format(
            table=sql.Identifier(_REPLAY_TABLE),
            tenant=sql.Identifier(_TENANT_COLUMN),
        )
        with self._scoped.connection(checked) as conn:
            self._ensure_tables(conn)
            cursor = conn.execute(
                insert, (checked.tenant_id, epoch_id, version.model_dump_json())
            )
            if cursor.rowcount == 0:
                existing = self._replay_row(conn, checked.tenant_id, epoch_id)
                if existing is None or existing.index_version != (
                    version.index_version
                ):
                    raise_fault(
                        "revectorization.publish_conflict",
                        f"для эпохи {epoch_id!r} уже зарегистрирована другая "
                        "реплей-версия — повторная регистрация не "
                        "перезаписывает её молча",
                    )

    def visible(self, scope: TenantScope | None) -> IndexVersion:
        """Возвращает текущую видимую версию индекса скоупа (порт CH-014).

        Raises:
            FaultError: ``search.provider_unavailable`` — ни одна версия не
                опубликована (частично записанный индекс не наблюдаем);
                ``scope.missing_tenant`` — вызов без скоупа.
        """
        require_scope(scope)
        checked = require_scope(self._scope)
        statement = sql.SQL("SELECT version FROM {table} WHERE {tenant} = %s").format(
            table=sql.Identifier(_POINTER_TABLE),
            tenant=sql.Identifier(_TENANT_COLUMN),
        )
        with self._scoped.connection(checked) as conn:
            self._ensure_tables(conn)
            row = conn.execute(statement, (checked.tenant_id,)).fetchone()
        if row is None:
            raise_fault(
                "search.provider_unavailable",
                "нет видимой версии индекса — ни одна версия не опубликована; "
                "частично записанный индекс не наблюдаем (решение 6)",
            )
        return IndexVersion.model_validate(row[0])

    def replay(self, scope: TenantScope | None, epoch_id: str) -> IndexVersion:
        """Возвращает реплей-версию индекса эпохи ``epoch_id`` (порт CH-014).

        Raises:
            FaultError: ``search.epoch_unresolved`` — для эпохи нет
                реплей-версии; ``scope.missing_tenant`` — вызов без скоупа.
        """
        require_scope(scope)
        checked = require_scope(self._scope)
        with self._scoped.connection(checked) as conn:
            self._ensure_tables(conn)
            version = self._replay_row(conn, checked.tenant_id, epoch_id)
        if version is None:
            raise_fault(
                "search.epoch_unresolved",
                f"для эпохи {epoch_id!r} нет реплей-версии индекса — реплей "
                "создаёт RevectorizationService.replay (CH-015)",
            )
        return version

    @staticmethod
    def _replay_row(
        conn: psycopg.Connection[tuple[object, ...]], tenant_id: str, epoch_id: str
    ) -> IndexVersion | None:
        """Читает реплей-версию эпохи арендатора либо ``None``."""
        statement = sql.SQL(
            "SELECT version FROM {table} WHERE {tenant} = %s AND epoch_id = %s"
        ).format(
            table=sql.Identifier(_REPLAY_TABLE),
            tenant=sql.Identifier(_TENANT_COLUMN),
        )
        row = conn.execute(statement, (tenant_id, epoch_id)).fetchone()
        if row is None:
            return None
        return IndexVersion.model_validate(row[0])

    def _ensure_tables(self, conn: psycopg.Connection[tuple[object, ...]]) -> None:
        """Создаёт таблицы указателя/реплеев под RLS, если их ещё нет.

        Ленивое создание — паттерн ``PgLexicalSearchProvider`` CH-014: роль
        приложения (без BYPASSRLS) владеет своими таблицами, политика по
        ``current_setting('app.tenant_id')`` держит tenant-границу физически.
        """
        row = conn.execute(
            "SELECT to_regclass(%s)", (f"public.{_POINTER_TABLE}",)
        ).fetchone()
        if row is not None and row[0] is not None:
            return
        conn.execute(
            sql.SQL(
                "CREATE TABLE IF NOT EXISTS {pointer} ("
                " {tenant} text PRIMARY KEY,"
                " version jsonb NOT NULL);"
                "ALTER TABLE {pointer} ENABLE ROW LEVEL SECURITY;"
                "ALTER TABLE {pointer} FORCE ROW LEVEL SECURITY;"
                "DROP POLICY IF EXISTS {pointer_policy} ON {pointer};"
                "CREATE POLICY {pointer_policy} ON {pointer}"
                " USING ({tenant} = current_setting('app.tenant_id', true))"
                " WITH CHECK ({tenant} = current_setting('app.tenant_id', true));"
                "CREATE TABLE IF NOT EXISTS {replay} ("
                " {tenant} text NOT NULL,"
                " epoch_id text NOT NULL,"
                " version jsonb NOT NULL,"
                " PRIMARY KEY ({tenant}, epoch_id));"
                "ALTER TABLE {replay} ENABLE ROW LEVEL SECURITY;"
                "ALTER TABLE {replay} FORCE ROW LEVEL SECURITY;"
                "DROP POLICY IF EXISTS {replay_policy} ON {replay};"
                "CREATE POLICY {replay_policy} ON {replay}"
                " USING ({tenant} = current_setting('app.tenant_id', true))"
                " WITH CHECK ({tenant} = current_setting('app.tenant_id', true))"
            ).format(
                pointer=sql.Identifier(_POINTER_TABLE),
                replay=sql.Identifier(_REPLAY_TABLE),
                tenant=sql.Identifier(_TENANT_COLUMN),
                pointer_policy=sql.Identifier(f"{_POINTER_TABLE}_tenant_isolation"),
                replay_policy=sql.Identifier(f"{_REPLAY_TABLE}_tenant_isolation"),
            )
        )


__all__ = ["PgPublishedIndexPointer"]
