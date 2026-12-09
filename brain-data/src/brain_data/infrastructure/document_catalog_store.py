"""Каталог документов под FORCE RLS + InMemory той же формы (infrastructure, CH-024).

Прецедент CH-002/CH-010/ML-005: каждая точка доступа требует ``TenantScope``,
чужой арендатор неотличим от «нет строки» — принуждение в СУБД (политика RLS
по ``current_setting('app.tenant_id')``, FORCE ROW LEVEL SECURITY). Каталог
append-only: роль приложения без UPDATE/DELETE + триггер-страж (приём CH-003).

Идемпотентность content-address: PRIMARY KEY ``(tenant_id, document_id)`` —
повторная вставка того же адреса в том же тенанте невыразима как дубль
(``ON CONFLICT DO NOTHING``: документ тот же по построению — sha256
содержимого). Одинаковое содержимое в двух тенантах — две независимые строки.

:class:`InMemoryDocumentCatalogStore` — референс той же формы для юнит-тестов.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg.types.json import Jsonb

from brain_data.domain.document import DocumentArtifact

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

DOCUMENT_CATALOG_SCHEMA_SQL = """
DROP TABLE IF EXISTS document_artifacts;
CREATE TABLE document_artifacts (
    tenant_id text NOT NULL,
    document_id text NOT NULL,
    source_id text NOT NULL,
    filename text NOT NULL,
    media_type text NOT NULL,
    size_bytes bigint NOT NULL,
    checksum text NOT NULL,
    provenance jsonb NOT NULL,
    PRIMARY KEY (tenant_id, document_id)
);
ALTER TABLE document_artifacts ENABLE ROW LEVEL SECURITY;
ALTER TABLE document_artifacts FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON document_artifacts;
CREATE POLICY tenant_isolation ON document_artifacts
    USING (tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT ON document_artifacts TO brain_app;
REVOKE UPDATE, DELETE ON document_artifacts FROM brain_app;
CREATE OR REPLACE FUNCTION document_artifacts_immutable_guard() RETURNS trigger
LANGUAGE plpgsql AS $guard$
BEGIN
    RAISE EXCEPTION 'ingestion.immutable_violation: % по document_artifacts отвергнут',
        TG_OP;
END;
$guard$;
CREATE TRIGGER document_artifacts_immutable
    BEFORE UPDATE OR DELETE ON document_artifacts
    FOR EACH ROW EXECUTE FUNCTION document_artifacts_immutable_guard();
"""

# Повтор content-address того же тенанта — идемпотентный no-op (тот же документ
# по построению: id = sha256 содержимого); перезапись строки невыразима.
_INSERT_SQL = (
    "INSERT INTO document_artifacts"
    " (tenant_id, document_id, source_id, filename, media_type, size_bytes,"
    " checksum, provenance)"
    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
    " ON CONFLICT (tenant_id, document_id) DO NOTHING"
)

_SELECT_ONE_SQL = (
    "SELECT document_id, source_id, filename, media_type, size_bytes,"
    " checksum, provenance"
    " FROM document_artifacts WHERE document_id = %s"
)

_SELECT_ALL_SQL = (
    "SELECT document_id, source_id, filename, media_type, size_bytes,"
    " checksum, provenance"
    " FROM document_artifacts ORDER BY document_id"
)


def _to_artifact(tenant_id: str, row: tuple[object, ...]) -> DocumentArtifact:
    """Собирает :class:`DocumentArtifact` из строки каталога (provenance — JSONB)."""
    return DocumentArtifact.model_validate(
        {
            "document_id": cast("str", row[0]),
            "source_id": cast("str", row[1]),
            "tenant_id": tenant_id,
            "filename": cast("str", row[2]),
            "media_type": cast("str", row[3]),
            "size_bytes": cast("int", row[4]),
            "checksum": cast("str", row[5]),
            "provenance": row[6],
        }
    )


class InMemoryDocumentCatalogStore:
    """In-memory каталог документов со скоупингом по арендатору (референс)."""

    def __init__(self) -> None:
        """Создаёт пустой каталог."""
        self._rows: dict[tuple[str, str], DocumentArtifact] = {}

    def insert(
        self, scope: TenantScope | None, artifact: DocumentArtifact
    ) -> DocumentArtifact:
        """Вставляет артефакт; повтор того же content-address идемпотентен.

        Существующая строка НЕ перезаписывается (append-only): при повторе
        возвращается ранее принятая — документ тот же по построению
        (``document_id`` = sha256 содержимого).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор артефакта не совпадает
                со скоупом.
        """
        checked = require_scope(scope)
        if artifact.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"документ арендатора {artifact.tenant_id!r}"
                f" в скоупе {checked.tenant_id!r}",
            )
        key = (checked.tenant_id, artifact.document_id)
        existing = self._rows.get(key)
        if existing is not None:
            return existing
        self._rows[key] = artifact
        return artifact

    def get(
        self, scope: TenantScope | None, document_id: str
    ) -> DocumentArtifact | None:
        """Возвращает артефакт своего арендатора; чужой неотличим от «нет строки».

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return self._rows.get((checked.tenant_id, document_id))

    def query(self, scope: TenantScope | None) -> list[DocumentArtifact]:
        """Возвращает артефакты только своего арендатора (скоупленный листинг).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return [
            artifact
            for (tenant_id, _), artifact in sorted(self._rows.items())
            if tenant_id == checked.tenant_id
        ]


class PostgresDocumentCatalogStore:
    """Каталог документов поверх FORCE RLS (эталонное принуждение, CH-002/003)."""

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (SELECT + INSERT, без UPDATE/DELETE)."""
        self._scoped = ScopedPostgres(dsn)

    def insert(
        self, scope: TenantScope | None, artifact: DocumentArtifact
    ) -> DocumentArtifact:
        """Вставляет строку каталога; повтор content-address — идемпотентный no-op.

        Идемпотентность — на СУБД: ``ON CONFLICT (tenant_id, document_id)
        DO NOTHING`` (документ тот же по построению); UPDATE невыразим (REVOKE
        + триггер-страж).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор артефакта не совпадает
                со скоупом (вставку чужой строки дополнительно отвергла бы RLS).
        """
        checked = require_scope(scope)
        if artifact.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"документ арендатора {artifact.tenant_id!r}"
                f" в скоупе {checked.tenant_id!r}",
            )
        with self._scoped.connection(checked) as conn:
            conn.execute(
                _INSERT_SQL,
                (
                    artifact.tenant_id,
                    artifact.document_id,
                    artifact.source_id,
                    artifact.filename,
                    artifact.media_type,
                    artifact.size_bytes,
                    artifact.checksum,
                    Jsonb(artifact.provenance.model_dump(mode="json")),
                ),
            )
        return artifact

    def get(
        self, scope: TenantScope | None, document_id: str
    ) -> DocumentArtifact | None:
        """Возвращает артефакт своего арендатора; чужой — «нет строки» (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        with self._scoped.connection(checked) as conn:
            row = conn.execute(_SELECT_ONE_SQL, (document_id,)).fetchone()
        if row is None:
            return None
        return _to_artifact(checked.tenant_id, row)

    def query(self, scope: TenantScope | None) -> list[DocumentArtifact]:
        """Возвращает артефакты только своего арендатора (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        with self._scoped.connection(checked) as conn:
            rows = conn.execute(_SELECT_ALL_SQL).fetchall()
        return [_to_artifact(checked.tenant_id, row) for row in rows]


__all__ = [
    "DOCUMENT_CATALOG_SCHEMA_SQL",
    "InMemoryDocumentCatalogStore",
    "PostgresDocumentCatalogStore",
]
