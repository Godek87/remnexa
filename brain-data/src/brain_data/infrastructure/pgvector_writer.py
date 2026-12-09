"""PgVectorWriter — живой адаптер порта VectorWriter (PostgreSQL+pgvector, 3.3).

Референс-бэкенд записи векторов CH-012 (design.md решение 5, ADR-0006 —
pgvector как reference MVP): реализация порта
:class:`~brain_data.application.vectorization.VectorWriter` поверх
PostgreSQL 17 + extension ``vector`` (pgvector 0.8.6). Полный контракт
``VectorBackend`` (search/filtered_search/delete/snapshot, три адаптера,
Vector ID Mapper) — CH-013; здесь только минимум под пайплайн:
``upsert`` / ``build_index`` / ``count``.

* **Таблица векторов — под RLS-скоупом арендатора** (паттерн эталонов
  CH-002/010/011): колонка ``_tenant_id`` + ENABLE/FORCE ROW LEVEL SECURITY,
  политика по ``current_setting('app.tenant_id')`` (USING + WITH CHECK) —
  чужой арендатор неотличим от «не существует». Соединения — через
  :class:`~brain_fabric.infrastructure.postgres_scope.ScopedPostgres`
  (без скоупа не выдаются). Одна коллекция — одна таблица; имя таблицы ==
  имени коллекции (экранируется ``psycopg.sql``, §15 стандарта);
* **Upsert идемпотентен по ``vector_id``** (PRIMARY KEY): ``INSERT … ON
  CONFLICT (vector_id) DO UPDATE`` — повтор батча при возобновлении ``DataRun``
  не удваивает вектор (контракт возобновляемости CH-012). Роли приложения для
  этого оставлен UPDATE (в отличие от append-only проекций CH-011: upsert —
  легитимная перезапись тем же значением, триггер-страж здесь не ставится);
* **Полная запись — рядом с вектором**: колонка ``record jsonb`` несёт весь
  :class:`VectorRecord` (source/source_version/transformation/embedding) —
  провенанс читается из бэкенда без внешнего словаря (INV-DATA-001/009);
* **Индекс — HNSW дефолтными параметрами MVP** (решение адаптера,
  задокументировано): в отличие от ivfflat, HNSW не требует подбора ``lists``
  и обученных центроидов (корректен и при пустой таблице, и при
  инкрементальных вставках refresh) — честный дефолт без тюнинга; параметры —
  дефолты pgvector (m=16, ef_construction=64), opclass ``vector_cosine_ops``.
  Альтернатива ivfflat отклонена: качество её индекса зависит от данных на
  момент построения (требует перестроения после дозаписи).

Живой тест — ``tests/integration/test_vector_projection_pgvector.py``
(обязан исполняться; skip только в окружениях без extension — проверка через
``pg_extension``, design.md «Открытые вопросы» п. 2).
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, cast

from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg import sql
from psycopg.types.json import Jsonb

from brain_data.domain.vectorization import VectorRecord

if TYPE_CHECKING:
    from collections.abc import Sequence

    import psycopg
    from brain_fabric.domain.scope import TenantScope

_TENANT_COLUMN = "_tenant_id"


class PgVectorWriter:
    """Адаптер порта ``VectorWriter``: pgvector-таблица под RLS-скоупом.

    Идемпотентный upsert по ``vector_id`` (PRIMARY KEY + ON CONFLICT DO
    UPDATE), HNSW-индекс дефолтными параметрами MVP, счётчик коллекции.
    Скоуп арендатора — зависимость конструктора (паттерн скоуп-сторов CH-002);
    операции без скоупа отвергаются ``scope.missing_tenant``.
    """

    def __init__(self, dsn: str, scope: TenantScope | None) -> None:
        """Принимает DSN роли приложения (без BYPASSRLS) и скоуп арендатора.

        Args:
            dsn: DSN роли приложения PostgreSQL (RLS-дисциплина ролей CH-002).
            scope: скоуп арендатора адаптера; операции без скоупа отвергаются.
        """
        self._scoped = ScopedPostgres(dsn)
        self._scope = scope

    def upsert(self, collection: str, batch: Sequence[VectorRecord]) -> None:
        """Записывает батч векторов идемпотентно по ``vector_id``.

        Таблица коллекции создаётся лениво при первой записи (размерность —
        из первой записи батча; несовпадение размерности с существующей
        таблицей отвергает СУБД — fail fast). Повтор батча при возобновлении
        ``DataRun`` безопасен: ``ON CONFLICT (vector_id) DO UPDATE``
        перезаписывает запись тем же значением, не удваивая вектор.

        Args:
            collection: имя целевой коллекции (== имя таблицы).
            batch: записываемые векторы; пустой батч — no-op.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        if not batch:
            return
        checked = require_scope(self._scope)
        dimension = batch[0].embedding.dimension
        insert = sql.SQL(
            "INSERT INTO {table} (vector_id, {tenant}, embedding, record)"
            " VALUES (%s, %s, %s::vector, %s)"
            " ON CONFLICT (vector_id) DO UPDATE SET"
            " {tenant} = EXCLUDED.{tenant},"
            " embedding = EXCLUDED.embedding,"
            " record = EXCLUDED.record"
        ).format(
            table=sql.Identifier(collection), tenant=sql.Identifier(_TENANT_COLUMN)
        )
        with self._scoped.connection(checked) as conn:
            self._ensure_collection(conn, collection, dimension)
            for record in batch:
                conn.execute(
                    insert,
                    (
                        record.vector_id,
                        checked.tenant_id,
                        _vector_literal(record.values),
                        Jsonb(record.model_dump(mode="json")),
                    ),
                )

    def build_index(self, collection: str) -> None:
        """Строит ANN-индекс коллекции: HNSW дефолтными параметрами MVP.

        HNSW (не ivfflat): не требует обученных центроидов, корректен при
        инкрементальных вставках; параметры — дефолты pgvector (m=16,
        ef_construction=64), opclass ``vector_cosine_ops``. Идемпотентно
        (``IF NOT EXISTS``); отсутствующая коллекция (ни одной записи ещё не
        было) — no-op: индексировать нечего.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        with self._scoped.connection(checked) as conn:
            if not self._collection_exists(conn, collection):
                return
            conn.execute(
                sql.SQL(
                    "CREATE INDEX IF NOT EXISTS {index} ON {table}"
                    " USING hnsw (embedding vector_cosine_ops)"
                ).format(
                    index=sql.Identifier(f"{collection}_embedding_hnsw"),
                    table=sql.Identifier(collection),
                )
            )

    def count(self, collection: str) -> int:
        """Возвращает число векторов коллекции под скоупом арендатора (RLS).

        Отсутствующая коллекция считается пустой (0) — до первой записи
        таблицы нет; чужой арендатор видит 0 (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        with self._scoped.connection(checked) as conn:
            if not self._collection_exists(conn, collection):
                return 0
            row = conn.execute(
                sql.SQL("SELECT count(*) FROM {table}").format(
                    table=sql.Identifier(collection)
                )
            ).fetchone()
        return int(cast("tuple[int]", row)[0])

    def records(self, collection: str) -> tuple[VectorRecord, ...]:
        """Читает записи коллекции в порядке ``vector_id`` (паритет с in-memory).

        Полный :class:`VectorRecord` восстанавливается из колонки ``record``
        (jsonb) — провенанс каждой записи читается из бэкенда (INV-DATA-001/
        009). Отсутствующая коллекция — пустой кортеж. Не часть порта
        ``VectorWriter`` — наблюдательный метод адаптера (как ``read_rows`` у
        ``SqlProjection``); полноценное чтение/поиск — CH-013.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
        """
        checked = require_scope(self._scope)
        with self._scoped.connection(checked) as conn:
            if not self._collection_exists(conn, collection):
                return ()
            rows = conn.execute(
                sql.SQL("SELECT record FROM {table} ORDER BY vector_id").format(
                    table=sql.Identifier(collection)
                )
            ).fetchall()
        return tuple(VectorRecord.model_validate(row[0]) for row in rows)

    def embedding_of(self, collection: str, vector_id: str) -> tuple[float, ...]:
        """Читает вектор из pgvector-колонки по ``vector_id`` (наблюдательный).

        Читает именно ``embedding vector(D)`` (не jsonb-дубликат) — живой тест
        сверяет, что вектор физически лежит в pgvector-типе.

        Raises:
            FaultError: ``scope.missing_tenant`` — адаптер без скоупа.
            KeyError: записи с таким ``vector_id`` в коллекции нет.
        """
        checked = require_scope(self._scope)
        with self._scoped.connection(checked) as conn:
            row = conn.execute(
                sql.SQL(
                    "SELECT embedding::text FROM {table} WHERE vector_id = %s"
                ).format(table=sql.Identifier(collection)),
                (vector_id,),
            ).fetchone()
        if row is None:
            msg = f"вектор {vector_id!r} в коллекции {collection!r} не найден"
            raise KeyError(msg)
        return tuple(float(value) for value in json.loads(cast("str", row[0])))

    def _ensure_collection(
        self,
        conn: psycopg.Connection[tuple[object, ...]],
        collection: str,
        dimension: int,
    ) -> None:
        """Создаёт таблицу коллекции под RLS-скоупом, если её ещё нет.

        DDL идемпотентен (``IF NOT EXISTS``): существующая таблица (и её
        данные) не трогаются — upsert дозаписывает. RLS — паттерн эталонов:
        FORCE ROW LEVEL SECURITY + политика по ``app.tenant_id`` (USING +
        WITH CHECK — и чтение, и запись только своего арендатора).
        """
        if self._collection_exists(conn, collection):
            return
        conn.execute(
            sql.SQL(
                "CREATE TABLE IF NOT EXISTS {table} ("
                " vector_id text PRIMARY KEY,"
                " {tenant} text NOT NULL,"
                " embedding vector({dimension}) NOT NULL,"
                " record jsonb NOT NULL);"
                "ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;"
                "ALTER TABLE {table} FORCE ROW LEVEL SECURITY;"
                "DROP POLICY IF EXISTS {policy} ON {table};"
                "CREATE POLICY {policy} ON {table}"
                " USING ({tenant} = current_setting('app.tenant_id', true))"
                " WITH CHECK ({tenant} = current_setting('app.tenant_id', true))"
            ).format(
                table=sql.Identifier(collection),
                tenant=sql.Identifier(_TENANT_COLUMN),
                policy=sql.Identifier(f"{collection}_tenant_isolation"),
                dimension=sql.Literal(dimension),
            )
        )

    @staticmethod
    def _collection_exists(
        conn: psycopg.Connection[tuple[object, ...]], collection: str
    ) -> bool:
        """Отвечает, существует ли таблица коллекции (``to_regclass``)."""
        row = conn.execute(
            "SELECT to_regclass(%s)", (f"public.{collection}",)
        ).fetchone()
        return row is not None and row[0] is not None


def _vector_literal(values: tuple[float, ...]) -> str:
    """Строит текстовый литерал pgvector из координат (``[x1,x2,…]``).

    Значение передаётся ПАРАМЕТРОМ запроса с кастом ``%s::vector`` — не
    конкатенацией в SQL (§15 стандарта); ``repr`` float round-trip-точен.
    """
    return "[" + ",".join(repr(value) for value in values) + "]"


__all__ = ["PgVectorWriter"]
