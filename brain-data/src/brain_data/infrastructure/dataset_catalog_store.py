"""Каталог датасетов под RLS + InMemory той же формы (infrastructure, CH-010).

Каталог хранит записи артефактов датасетов (манифест + путь + контрольная сумма)
под скоупом арендатора. Форма — та же, что у скоуп-сторов CH-002/аудита
CH-003/epoch-стора CH-008: каждая точка доступа требует ``TenantScope`` первым
аргументом, чужой арендатор неотличим от «не существует».

Версионирование (design.md решение 2):
* монотонный номер версии в рамках (отпечаток селектора, арендатор) присваивается
  АТОМАРНО в момент вставки: :meth:`insert` считает ``COALESCE(MAX(version),0)+1``
  тем же оператором, что INSERT (в PostgreSQL — единый ``INSERT … SELECT``; в
  InMemory — последовательный доступ в рамках процесса, GIL-контракт), и
  возвращает артефакт с присвоенной версией. Провизорный номер вызывающей стороны
  игнорируется — гонка монотонности исключена (Important ревью F1).
  :meth:`max_version` остаётся для подсказки следующего номера;
* уникальность пары (селектор, epoch) И монотонность версии — на каталоге:
  повторная материализация той же пары отвергается ``dataset.duplicate`` (не тихий
  дубль). В PostgreSQL — два UNIQUE-ограничения:
  ``(tenant_id, selector_fingerprint, epoch_id)`` и
  ``(tenant_id, selector_fingerprint, version)`` (страховка монотонности от
  параллельных вставок); нарушение (``UniqueViolation``) преобразуется в
  ``FaultError`` того же смысла.

Каталог append-only по смыслу (артефакт версии иммутабелен, INV-DATA-003);
эталонное принуждение неизменяемости строк — приём CH-003 (REVOKE UPDATE/DELETE +
триггер-страж), как в :mod:`epoch_store`.

:class:`InMemoryDatasetCatalogStore` — референс той же формы для юнит-тестов.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import psycopg
from brain_fabric.domain.fault import raise_fault
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres
from brain_fabric.infrastructure.scoped_store import require_scope
from psycopg.types.json import Jsonb

from brain_data.domain.dataset import DataProductManifest, DatasetArtifact

if TYPE_CHECKING:
    from brain_fabric.domain.scope import TenantScope

DATASET_CATALOG_SCHEMA_SQL = """
DROP TABLE IF EXISTS dataset_artifacts;
CREATE TABLE dataset_artifacts (
    dataset_id text PRIMARY KEY,
    tenant_id text NOT NULL,
    selector_fingerprint text NOT NULL,
    epoch_id text NOT NULL,
    version integer NOT NULL,
    content_path text NOT NULL,
    checksum text NOT NULL,
    manifest jsonb NOT NULL,
    UNIQUE (tenant_id, selector_fingerprint, epoch_id),
    UNIQUE (tenant_id, selector_fingerprint, version)
);
CREATE INDEX ON dataset_artifacts (tenant_id, selector_fingerprint);
ALTER TABLE dataset_artifacts ENABLE ROW LEVEL SECURITY;
ALTER TABLE dataset_artifacts FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON dataset_artifacts;
CREATE POLICY tenant_isolation ON dataset_artifacts
    USING (tenant_id = current_setting('app.tenant_id', true));
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'brain_app') THEN
        CREATE ROLE brain_app LOGIN;
    END IF;
END $$;
GRANT SELECT, INSERT ON dataset_artifacts TO brain_app;
REVOKE UPDATE, DELETE ON dataset_artifacts FROM brain_app;
CREATE OR REPLACE FUNCTION dataset_artifacts_immutable_guard() RETURNS trigger
LANGUAGE plpgsql AS $guard$
BEGIN
    RAISE EXCEPTION 'dataset.immutable_violation: % по dataset_artifacts отвергнут',
        TG_OP;
END;
$guard$;
CREATE TRIGGER dataset_artifacts_immutable
    BEFORE UPDATE OR DELETE ON dataset_artifacts
    FOR EACH ROW EXECUTE FUNCTION dataset_artifacts_immutable_guard();
"""

# Версия присваивается атомарно тем же оператором, что INSERT: подзапрос
# COALESCE(MAX(version),0)+1 по отпечатку в скоупе считается в одной транзакции со
# вставкой (закрытие гонки монотонности, Important ревью F1). manifest.version
# синхронизируется с присвоенным номером через jsonb_set — jsonb каталога всегда
# сходится с колонкой version. RETURNING отдаёт присвоенный номер вызывающему.
_INSERT_SQL = (
    "INSERT INTO dataset_artifacts"
    " (dataset_id, tenant_id, selector_fingerprint, epoch_id, version,"
    " content_path, checksum, manifest)"
    " SELECT %(dataset_id)s, %(tenant_id)s, %(fingerprint)s, %(epoch_id)s,"
    " assigned.version, %(content_path)s, %(checksum)s,"
    " jsonb_set(%(manifest)s, '{version}', to_jsonb(assigned.version))"
    " FROM (SELECT COALESCE(MAX(version), 0) + 1 AS version"
    " FROM dataset_artifacts WHERE selector_fingerprint = %(fingerprint)s) AS assigned"
    " RETURNING version"
)

_MAX_VERSION_SQL = (
    "SELECT COALESCE(MAX(version), 0) FROM dataset_artifacts"
    " WHERE selector_fingerprint = %s"
)

_SELECT_SQL = (
    "SELECT content_path, checksum, manifest FROM dataset_artifacts"
    " ORDER BY selector_fingerprint, version"
)


def _to_artifact(row: tuple[object, ...]) -> DatasetArtifact:
    """Собирает :class:`DatasetArtifact` из строки каталога (manifest — JSONB)."""
    return DatasetArtifact(
        manifest=DataProductManifest.model_validate(row[2]),
        content_path=cast("str", row[0]),
        checksum=cast("str", row[1]),
    )


class InMemoryDatasetCatalogStore:
    """In-memory каталог датасетов со скоупингом и уникальностью пары."""

    def __init__(self) -> None:
        """Создаёт пустой каталог."""
        self._artifacts: dict[str, DatasetArtifact] = {}

    def max_version(self, scope: TenantScope | None, selector_fingerprint: str) -> int:
        """Возвращает максимальный номер версии отпечатка в скоупе (0 если нет).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        versions = [
            artifact.manifest.version
            for artifact in self._artifacts.values()
            if artifact.manifest.tenant_id == checked.tenant_id
            and artifact.manifest.selector_fingerprint == selector_fingerprint
        ]
        return max(versions, default=0)

    def insert(
        self, scope: TenantScope | None, artifact: DatasetArtifact
    ) -> DatasetArtifact:
        """Вставляет артефакт; версия присваивается атомарно; дубль пары отвергается.

        Номер версии присваивается стором (``max(version) + 1`` по отпечатку в
        скоупе), а не берётся из манифеста «как есть»: провизорный номер вызывающей
        стороны игнорируется — это закрывает гонку монотонности (Important ревью
        F1). У InMemory та же семантика без гонки потоков: контракт хранилища —
        последовательный доступ в рамках одного процесса (GIL, единый поток
        координации), поэтому чтение ``max`` и запись атомарны по построению; в
        PostgreSQL атомарность обеспечивает единственный ``INSERT … SELECT`` под
        UNIQUE-ограничениями. Возвращается артефакт с присвоенной версией.

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор артефакта не совпадает со
                скоупом; ``dataset.duplicate`` — пара (селектор, epoch) уже есть.
        """
        checked = require_scope(scope)
        manifest = artifact.manifest
        if manifest.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"датасет арендатора {manifest.tenant_id!r}"
                f" в скоупе {checked.tenant_id!r}",
            )
        max_version = 0
        for existing in self._artifacts.values():
            same = existing.manifest
            if (
                same.tenant_id != manifest.tenant_id
                or same.selector_fingerprint != manifest.selector_fingerprint
            ):
                continue
            max_version = max(max_version, same.version)
            if same.epoch_id == manifest.epoch_id:
                raise_fault(
                    "dataset.duplicate",
                    f"пара (селектор, epoch {manifest.epoch_id!r}) уже"
                    f" материализована — повторная материализация отвергнута",
                )
        assigned = artifact.model_copy(
            update={
                "manifest": manifest.model_copy(update={"version": max_version + 1})
            }
        )
        self._artifacts[assigned.manifest.dataset_id] = assigned
        return assigned

    def read(self, scope: TenantScope | None) -> list[DatasetArtifact]:
        """Возвращает артефакты только своего арендатора (скоупленный листинг).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        return [
            artifact
            for artifact in self._artifacts.values()
            if artifact.manifest.tenant_id == checked.tenant_id
        ]


class PostgresDatasetCatalogStore:
    """Каталог датасетов поверх RLS и UNIQUE-ограничения пары (CH-002/003)."""

    def __init__(self, dsn: str) -> None:
        """Принимает DSN роли приложения (SELECT + INSERT, без UPDATE/DELETE)."""
        self._scoped = ScopedPostgres(dsn)

    def max_version(self, scope: TenantScope | None, selector_fingerprint: str) -> int:
        """Возвращает максимальный номер версии отпечатка в скоупе (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        checked = require_scope(scope)
        with self._scoped.connection(checked) as conn:
            row = conn.execute(_MAX_VERSION_SQL, (selector_fingerprint,)).fetchone()
        return cast("int", row[0]) if row is not None else 0

    def insert(
        self, scope: TenantScope | None, artifact: DatasetArtifact
    ) -> DatasetArtifact:
        """Вставляет артефакт; версия присваивается атомарно; UNIQUE → ``duplicate``.

        Номер версии присваивается тем же оператором, что INSERT (подзапрос
        ``COALESCE(MAX(version),0)+1`` по отпечатку в одной транзакции со
        вставкой) — провизорный номер манифеста игнорируется, гонка монотонности
        исключена (Important ревью F1). Возвращается артефакт с присвоенной
        версией (её же несёт ``manifest.version`` через ``jsonb_set``).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа;
                ``scope.escalation_denied`` — арендатор артефакта не совпадает со
                скоупом; ``dataset.duplicate`` — пара (селектор, epoch) уже есть
                (нарушение UNIQUE-ограничения каталога).
        """
        checked = require_scope(scope)
        manifest = artifact.manifest
        if manifest.tenant_id != checked.tenant_id:
            raise_fault(
                "scope.escalation_denied",
                f"датасет арендатора {manifest.tenant_id!r}"
                f" в скоупе {checked.tenant_id!r}",
            )
        try:
            with self._scoped.connection(checked) as conn:
                row = conn.execute(
                    _INSERT_SQL,
                    {
                        "dataset_id": manifest.dataset_id,
                        "tenant_id": manifest.tenant_id,
                        "fingerprint": manifest.selector_fingerprint,
                        "epoch_id": manifest.epoch_id,
                        "content_path": artifact.content_path,
                        "checksum": artifact.checksum,
                        "manifest": Jsonb(
                            manifest.model_dump(mode="json", by_alias=True)
                        ),
                    },
                ).fetchone()
        except psycopg.errors.UniqueViolation:
            raise_fault(
                "dataset.duplicate",
                f"пара (селектор, epoch {manifest.epoch_id!r}) уже"
                f" материализована — повторная материализация отвергнута",
            )
        assigned_version = cast("int", row[0]) if row is not None else manifest.version
        return artifact.model_copy(
            update={
                "manifest": manifest.model_copy(update={"version": assigned_version})
            }
        )

    def read(self, scope: TenantScope | None) -> list[DatasetArtifact]:
        """Возвращает артефакты только своего арендатора (RLS).

        Raises:
            FaultError: ``scope.missing_tenant`` — доступ без скоупа.
        """
        with self._scoped.connection(scope) as conn:
            rows = conn.execute(_SELECT_SQL).fetchall()
        return [_to_artifact(row) for row in rows]


__all__ = [
    "DATASET_CATALOG_SCHEMA_SQL",
    "InMemoryDatasetCatalogStore",
    "PostgresDatasetCatalogStore",
]
