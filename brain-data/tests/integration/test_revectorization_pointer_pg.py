"""Тест 6.8 CH-015 живьём: частично записанный индекс не виден через PG-указатель.

Привязка — Scenario «Частично записанный индекс не публикуется и не виден»
(Req «Единая видимая версия индекса через PG-указатель», spec.md CH-015).

Живой ``PgPublishedIndexPointer`` на PostgreSQL: строка-указатель
``index_pointer`` под FORCE RLS (паттерн CH-002), публикация — атомарный
``INSERT .. ON CONFLICT DO UPDATE``. Дополнительно (задача 5.2, без отдельного
Scenario): ``register_replay`` = INSERT под RLS, повторная регистрация другой
версии той же эпохи отвергается ``revectorization.publish_conflict``.

Живой прогон ОБЯЗАН исполняться (правило проекта «скипается = не готово»);
skip — только окружение без PostgreSQL. Требует DSN суперпользователя в
``BRAIN_DATA_PG_ADMIN_DSN`` и роли приложения в ``BRAIN_DATA_PG_APP_DSN``.
Свои таблицы снимаются в teardown. Помечен ``integration``.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import FaultError, TenantScope

from brain_data import (
    EmbeddingModelRef,
    IndexVersion,
    PgPublishedIndexPointer,
    PgVectorWriter,
    VectorEmbedding,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

_TENANT = "tenant_ch015_it"
_COLLECTION = "ch015_pointer_it"
_COLLECTION_V2 = "ch015_pointer_it_v2"
_DIMENSION = 8
_MODEL = EmbeddingModelRef(
    model_id="stub-embed", model_version="v1", dimension=_DIMENSION
)


def _version(index_version: str, *, collection: str = _COLLECTION) -> IndexVersion:
    """Строит версию индекса для публикации/реплея."""
    return IndexVersion(
        index_version=index_version,
        backend="pgvector",
        collection=collection,
        model_ref=_MODEL,
        lineage=(f"index:{index_version}", "snapshot:epc_1"),
    )


def _record(canonical: str, snapshot_id: str) -> VectorRecord:
    """Provenance-first запись вектора новой версии (пишется ДО публикации)."""
    return VectorRecord(
        vector_id=canonical,
        values=(1.0,) + (0.0,) * (_DIMENSION - 1),
        source=VectorSource(
            system="pg",
            database="fabric",
            table="orders",
            primary_key={"id": canonical},
        ),
        source_version=VectorSourceVersion(snapshot_id=snapshot_id),
        transformation=VectorTransformation(
            strategy="schema_aware_row_embedding", chunker_version="cv1"
        ),
        embedding=VectorEmbedding(
            model_id="stub-embed", model_version="v1", dimension=_DIMENSION
        ),
    )


@pytest.fixture()
def pg_pointer_db() -> Iterator[str]:
    """Готовит живой PG: extension vector, чистые таблицы; снимает их после."""
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            extension = conn.execute(
                "SELECT 1 FROM pg_extension WHERE extname = 'vector'"
            ).fetchone()
            if extension is None:
                pytest.skip("extension pgvector не установлен — живой CH-015-тест")
            conn.execute("DROP TABLE IF EXISTS index_pointer")
            conn.execute("DROP TABLE IF EXISTS index_replay")
            conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION_V2} CASCADE")
            conn.execute("GRANT CREATE ON SCHEMA public TO brain_app")
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный CH-015-тест пропущен")
    yield ADMIN_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS index_pointer")
        conn.execute("DROP TABLE IF EXISTS index_replay")
        conn.execute(f"DROP TABLE IF EXISTS {_COLLECTION_V2} CASCADE")


def test_partial_index_invisible_until_atomic_publish(pg_pointer_db: str) -> None:
    """Scenario: частично записанный индекс не публикуется и не виден.

    WHEN ревекторизация пишет векторы новой версии, но Validation/Lineage ещё
    не завершены (публикация не вызвана) — THEN
    ``PgPublishedIndexPointer.visible`` отдаёт прежнюю целостную
    ``(index_version, lineage)``; новая версия не наблюдаема — AND после
    атомарного ``publish`` (UPDATE строки под RLS) читатель видит новую версию
    целиком — переход атомарен, промежуточного состояния нет.
    """
    assert pg_pointer_db
    scope = TenantScope.for_tenant(_TENANT)
    pointer = PgPublishedIndexPointer(APP_DSN, scope)

    # До первой публикации видимой версии нет — честный отказ, не пустышка.
    with pytest.raises(FaultError) as empty:
        pointer.visible(scope)
    assert empty.value.fault.type == "search.provider_unavailable"

    # Публикация v1 — прежняя целостная версия.
    v1 = _version("idx-v1")
    pointer.publish(scope, v1)
    assert pointer.visible(scope) == v1

    # Векторы новой версии РЕАЛЬНО пишутся в её коллекцию (живой pgvector,
    # fix-раунд 1, m1) — Validation/Lineage «не завершены», публикация НЕ
    # вызвана: указатель продолжает отдавать прежнюю целостную v1 — частично
    # записанный индекс не наблюдаем.
    writer = PgVectorWriter(APP_DSN, scope)
    writer.upsert(
        _COLLECTION_V2,
        (_record("ent-1", "epc_2"), _record("ent-2", "epc_2")),
    )
    assert writer.count(_COLLECTION_V2) == 2  # векторы v2 физически в бэкенде
    v2 = _version("idx-v2", collection=_COLLECTION_V2)
    assert pointer.visible(scope) == v1
    assert pointer.visible(scope).lineage == ("index:idx-v1", "snapshot:epc_1")
    assert pointer.visible(scope).collection == _COLLECTION  # v2 не наблюдаема

    # Атомарный publish: читатель видит v2 целиком (index_version + lineage +
    # коллекция записанных векторов одной строкой), промежуточного состояния нет.
    pointer.publish(scope, v2)
    visible = pointer.visible(scope)
    assert visible == v2
    assert visible.lineage == ("index:idx-v2", "snapshot:epc_1")
    assert visible.collection == _COLLECTION_V2

    # RLS-граница: чужой арендатор не видит указатель A (неотличимо от
    # «не опубликовано»).
    scope_b = TenantScope.for_tenant(f"{_TENANT}_b")
    pointer_b = PgPublishedIndexPointer(APP_DSN, scope_b)
    with pytest.raises(FaultError) as foreign:
        pointer_b.visible(scope_b)
    assert foreign.value.fault.type == "search.provider_unavailable"

    # Задача 5.2 (без отдельного Scenario): реплей-версии — INSERT под RLS;
    # текущая видимая версия реплеем не затронута; повторная регистрация ТОЙ ЖЕ
    # версии идемпотентна, ДРУГОЙ — publish_conflict (не тихая перезапись).
    replay = _version("idxr-epoch-t")
    pointer.register_replay(scope, "epc_T", replay)
    assert pointer.replay(scope, "epc_T") == replay
    assert pointer.visible(scope) == v2
    pointer.register_replay(scope, "epc_T", replay)  # идемпотентный повтор
    with pytest.raises(FaultError) as conflict:
        pointer.register_replay(scope, "epc_T", _version("idxr-epoch-t-other"))
    assert conflict.value.fault.type == "revectorization.publish_conflict"
    with pytest.raises(FaultError) as unresolved:
        pointer.replay(scope, "epc_unknown")
    assert unresolved.value.fault.type == "search.epoch_unresolved"
