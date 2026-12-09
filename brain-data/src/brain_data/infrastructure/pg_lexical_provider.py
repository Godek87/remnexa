"""PgLexicalSearchProvider — живой lexical fallback на tsvector (CH-014, infra).

Живой адаптер порта
:class:`~brain_data.application.lexical_provider.LexicalSearchProvider` (design.md
решение 6, план стр. 1358): PostgreSQL full-text ``tsvector``/``ts_rank`` под
теми же RLS/tenant-границей, что pgvector-путь. Активируется ТОЛЬКО через
``CapabilityHealthRegistry`` (CH-006), когда ``vector-search`` = ``UNAVAILABLE``;
применяет ТОТ ЖЕ pre-filter ``allowed_ids`` (``WHERE entity_id = ANY(:ids)`` —
ДО ранкинга, не post-filter), ту же RLS-границу арендатора и возвращает
backend-уровневые ``SearchHit`` (``backend_id`` == ``entity_id``, ``score`` ==
``ts_rank``) — сервис резолвит их в источник тем же резолвером.

Лексический индекс — таблица ``{collection}`` под FORCE ROW LEVEL SECURITY
(паттерн эталонов CH-002/012): колонка ``_tenant_id`` + политика по
``current_setting('app.tenant_id')`` — чужой арендатор неотличим от «не
существует». Документ (``document tsvector``) наполняется :meth:`index_document`
(эксплуатационное требование поддержки lexical-индекса для тех же tenant'ов —
design.md «Открытые вопросы» п. 4). Гибрид/слияние вне рамок: строго fallback.

Живой прогон ОБЯЗАН исполняться (правило проекта «скипается = не готово»); skip
— только окружение без PostgreSQL.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg import sql

from brain_data.application.vector_backend import SearchHit

if TYPE_CHECKING:
    from collections.abc import Sequence

    import psycopg
    from brain_fabric.domain.scope import TenantScope

_TENANT_COLUMN = "_tenant_id"

# Текстовая конфигурация full-text MVP: ``simple`` — без стемминга/стоп-слов
# (детерминированный лексический матч, не языковой анализатор класса production;
# языковые конфигурации/синонимы — вне рамок, proposal Out of Scope).
_TS_CONFIG = "simple"


def _lexical_table(collection: str) -> str:
    """Имя таблицы лексического индекса коллекции: ``{collection}_lexical``.

    Отдельная таблица рядом с векторной коллекцией того же имени (у pgvector
    таблица == ``collection``): лексический индекс — производная проекция,
    физически отдельная от векторов, но под тем же скоупом/коллекцией.
    """
    return f"{collection}_lexical"


class PgLexicalSearchProvider:
    """Живой lexical provider на PostgreSQL ``tsvector`` под RLS-скоупом.

    Скоуп арендатора — зависимость конструктора (паттерн скоуп-адаптеров CH-002/
    012); операции без скоупа отвергаются ``scope.missing_tenant``. Имя таблицы
    лексического индекса == имени коллекции (как у pgvector-таблицы) —
    экранируется ``psycopg.sql`` (§15 стандарта).
    """

    def __init__(self, dsn: str, scope: TenantScope | None) -> None:
        """Принимает DSN роли приложения (без BYPASSRLS) и скоуп арендатора."""
        self._scoped = ScopedPostgres(dsn)
        self._scope = scope

    def index_document(self, collection: str, entity_id: str, content: str) -> None:
        """Индексирует документ ``entity_id`` в лексический индекс коллекции.

        Таблица создаётся лениво под RLS-скоупом; ``document`` = ``to_tsvector``
        содержимого. Idempotent по ``(entity_id)``: повтор перезаписывает
        содержимое (лексический индекс — производная проекция, не append-only).

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        table = _lexical_table(collection)
        insert = sql.SQL(
            "INSERT INTO {table} (entity_id, {tenant}, content, document)"
            " VALUES (%s, %s, %s, to_tsvector(%s, %s))"
            " ON CONFLICT (entity_id) DO UPDATE SET"
            " content = EXCLUDED.content, document = EXCLUDED.document"
        ).format(
            table=sql.Identifier(table),
            tenant=sql.Identifier(_TENANT_COLUMN),
        )
        with self._scoped.connection(checked) as conn:
            self._ensure_collection(conn, collection)
            conn.execute(
                insert, (entity_id, checked.tenant_id, content, _TS_CONFIG, content)
            )

    def search(
        self,
        scope: TenantScope | None,
        collection: str,
        text: str,
        k: int,
        allowed_ids: Sequence[str],
    ) -> tuple[SearchHit, ...]:
        """Лексический k среди ``allowed_ids`` под RLS (pre-filter ДО ранкинга).

        ``allowed_ids`` применяется в самом запросе (``WHERE entity_id =
        ANY(:ids)``) ДО ``ORDER BY ts_rank`` — запись вне множества не попадает
        в top-k (pre-filter, не post-filter). Пустой ``allowed_ids`` → пустой
        результат (валидное «ничего»). Скоуп-параметр обязан совпадать со скоупом
        адаптера (tenant-граница физическая, RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        require_scope(scope)
        checked = require_scope(self._scope)
        if not allowed_ids:
            return ()
        table = _lexical_table(collection)
        statement = sql.SQL(
            "SELECT entity_id, ts_rank(document, plainto_tsquery(%(cfg)s, %(q)s))"
            " AS rank FROM {table}"
            " WHERE entity_id = ANY(%(ids)s)"
            " AND document @@ plainto_tsquery(%(cfg)s, %(q)s)"
            " ORDER BY rank DESC, entity_id ASC LIMIT %(k)s"
        ).format(table=sql.Identifier(table))
        params: dict[str, object] = {
            "cfg": _TS_CONFIG,
            "q": text,
            "ids": list(allowed_ids),
            "k": k,
        }
        with self._scoped.connection(checked) as conn:
            if not self._collection_exists(conn, collection):
                return ()
            rows = conn.execute(statement, params).fetchall()
        return tuple(
            SearchHit(backend_id=cast("str", row[0]), score=float(row[1]))
            for row in rows
        )

    def _ensure_collection(
        self, conn: psycopg.Connection[tuple[object, ...]], collection: str
    ) -> None:
        """Создаёт таблицу лексического индекса под RLS-скоупом, если её нет."""
        if self._collection_exists(conn, collection):
            return
        table = _lexical_table(collection)
        conn.execute(
            sql.SQL(
                "CREATE TABLE IF NOT EXISTS {table} ("
                " entity_id text PRIMARY KEY,"
                " {tenant} text NOT NULL,"
                " content text NOT NULL,"
                " document tsvector NOT NULL);"
                "ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;"
                "ALTER TABLE {table} FORCE ROW LEVEL SECURITY;"
                "DROP POLICY IF EXISTS {policy} ON {table};"
                "CREATE POLICY {policy} ON {table}"
                " USING ({tenant} = current_setting('app.tenant_id', true))"
                " WITH CHECK ({tenant} = current_setting('app.tenant_id', true))"
            ).format(
                table=sql.Identifier(table),
                tenant=sql.Identifier(_TENANT_COLUMN),
                policy=sql.Identifier(f"{table}_tenant_isolation"),
            )
        )

    @staticmethod
    def _collection_exists(
        conn: psycopg.Connection[tuple[object, ...]], collection: str
    ) -> bool:
        """Отвечает, существует ли таблица лексического индекса (``to_regclass``)."""
        table = _lexical_table(collection)
        row = conn.execute("SELECT to_regclass(%s)", (f"public.{table}",)).fetchone()
        return row is not None and row[0] is not None


__all__ = ["PgLexicalSearchProvider"]
