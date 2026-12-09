"""Тест 4.6 CH-024: документ не пересекает границу тенанта (живой PG).

Ровно один тест на Scenario «Документ не пересекает границу тенанта (живой
PG)» (Req «Tenant-граница каталога и хранилища», spec.md CH-024). Каталог —
живой PostgreSQL 17 под FORCE ROW LEVEL SECURITY (роль приложения без
BYPASSRLS, без UPDATE/DELETE); хранилище — файловое, tenant-скоуп layout.

Требует живой PostgreSQL 17: DSN суперпользователя в
``BRAIN_DATA_PG_ADMIN_DSN`` и роли приложения в ``BRAIN_DATA_PG_APP_DSN``
(по умолчанию локальная БД ``fabric``). Помечен ``integration`` — живой
прогон обязателен; таблица и функция-страж снимаются в teardown.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import psycopg
import pytest
from brain_fabric import (
    BrainProvenance,
    InMemoryAuditStore,
    PolicyRuntime,
    create_root_context,
)

from brain_data import (
    DocumentIngestor,
    FileDocumentStore,
    InMemorySourceStore,
    PostgresDocumentCatalogStore,
    SourceManifest,
    SourceRegistry,
    document_checksum,
)
from brain_data.infrastructure.document_catalog_store import (
    DOCUMENT_CATALOG_SCHEMA_SQL,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from brain_fabric import BrainContext

pytestmark = pytest.mark.integration

ADMIN_DSN = os.environ.get(
    "BRAIN_DATA_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_DATA_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)

T_A = datetime(2026, 9, 7, 12, 0, 0, tzinfo=UTC)
T_B = datetime(2026, 9, 7, 15, 0, 0, tzinfo=UTC)


class _FixedClock:
    """Фиксированный момент — провенансы двух тенантов заведомо различимы."""

    def __init__(self, moment: datetime) -> None:
        self._moment = moment

    def now(self) -> datetime:
        return self._moment


@pytest.fixture()
def document_db() -> Iterator[str]:
    """Создаёт каталог документов (FORCE RLS) в живом PG; снимает после."""
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
            conn.execute(DOCUMENT_CATALOG_SCHEMA_SQL)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL недоступен — интеграционный RLS-тест пропущен")
    yield APP_DSN
    with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS document_artifacts")
        conn.execute("DROP FUNCTION IF EXISTS document_artifacts_immutable_guard()")


def _build_ingestor(
    tenant_id: str, app_dsn: str, storage_root: Path, moment: datetime
) -> tuple[DocumentIngestor, PostgresDocumentCatalogStore, BrainContext]:
    """Собирает ingestor арендатора: реестр CH-007 + PG-каталог под RLS."""
    context = create_root_context(tenant_id=tenant_id, actor=f"admin_{tenant_id}")
    registry = SourceRegistry(
        context=context,
        store=InMemorySourceStore(),
        audit=InMemoryAuditStore(),
        clock=_FixedClock(moment),
    )
    registry.register(
        SourceManifest(
            source_id="src_docs",
            tenant_id=tenant_id,
            kind="document",
            mode="SNAPSHOT",
            credential_ref="doc_uploads",
            provenance=BrainProvenance(
                source="registration",
                producer="brain-data",
                inputs=("src_docs",),
                created_at=moment,
            ),
        )
    )
    catalog = PostgresDocumentCatalogStore(app_dsn)
    ingestor = DocumentIngestor(
        registry=registry,
        policy_runtime=PolicyRuntime(policy_id="ch024_it"),
        store=FileDocumentStore(storage_root),
        catalog=catalog,
        audit=InMemoryAuditStore(),
        clock=_FixedClock(moment),
    )
    return ingestor, catalog, context


def test_document_does_not_cross_tenant_boundary(
    document_db: str, tmp_path: Path
) -> None:
    """Scenario: Документ не пересекает границу тенанта (живой PG).

    WHEN документ принят в тенанте A, а каталог/fetch вызываются со scope
    тенанта B — THEN «нет строки»/артефакт не выдаётся — живой RLS-тест —
    AND тот же байтовый контент, принятый в B, живёт независимым артефактом
    со своим провенансом.
    """
    storage_root = tmp_path / "doc_store"
    ingestor_a, catalog_a, context_a = _build_ingestor(
        "tenant_rls_a", document_db, storage_root, T_A
    )
    ingestor_b, catalog_b, context_b = _build_ingestor(
        "tenant_rls_b", document_db, storage_root, T_B
    )
    payload = b"id,name\n1,alice\n"

    artifact_a = ingestor_a.ingest("src_docs", "orders.csv", payload, context_a)
    assert artifact_a.document_id == document_checksum(payload)

    # Живой RLS: со scope B строки A не существует — «нет строки», не «запрещено».
    scope_b = ingestor_b.scope
    assert catalog_b.get(scope_b, artifact_a.document_id) is None
    assert catalog_b.query(scope_b) == []
    assert ingestor_b.fetch(artifact_a.document_id, context_b) is None

    # Тот же байтовый контент в B — независимый артефакт со своим провенансом.
    artifact_b = ingestor_b.ingest("src_docs", "orders.csv", payload, context_b)
    assert artifact_b.document_id == artifact_a.document_id
    assert artifact_b.tenant_id == "tenant_rls_b"
    assert artifact_b.provenance.created_at != artifact_a.provenance.created_at

    # Каждый арендатор видит ровно свой артефакт; строка A не изменилась.
    scope_a = ingestor_a.scope
    rows_a = catalog_a.query(scope_a)
    assert [a.tenant_id for a in rows_a] == ["tenant_rls_a"]
    assert rows_a[0].provenance.created_at == artifact_a.provenance.created_at
    rows_b = catalog_b.query(scope_b)
    assert [a.tenant_id for a in rows_b] == ["tenant_rls_b"]

    # Хранилище tenant-скоуп: у каждого арендатора своя физическая копия байтов.
    content_files = sorted(storage_root.rglob("content.bin"))
    assert len(content_files) == 2
    assert {p.read_bytes() for p in content_files} == {payload}

    # Выдача в своём скоупе штатна — checksum сходится.
    fetched_a = ingestor_a.fetch(artifact_a.document_id, context_a)
    assert fetched_a is not None
    assert fetched_a.content == payload
