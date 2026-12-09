"""Append-only PostgreSQL источники за существующим EvidenceVerifier port."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

from brain_memory.domain.learning import ARTIFACT
from brain_memory.domain.models import MemoryState
from brain_memory.domain.source_ledger import NamespaceExport, SourceEntry
from brain_memory.infrastructure.projection_store import PostgresProjectionStore

if TYPE_CHECKING:
    from brain_fabric.application.identity import PermissionChecker
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import EvidenceRef, Freshness, MemoryNamespace
    from brain_memory.domain.source_ledger import SourceInput

_SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_sources_v1 (
 tenant_id text NOT NULL,
 namespace_key text NOT NULL,
 source_id text NOT NULL,
 revision integer NOT NULL CHECK (revision > 0),
 body jsonb NOT NULL CHECK (octet_length(body::text) <= 200000),
 PRIMARY KEY (tenant_id, namespace_key, source_id, revision)
);
ALTER TABLE remnexa_sources_v1 ENABLE ROW LEVEL SECURITY;
ALTER TABLE remnexa_sources_v1 FORCE ROW LEVEL SECURITY;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname=current_schema()
 AND tablename='remnexa_sources_v1' AND policyname='remnexa_sources_tenant') THEN
 CREATE POLICY remnexa_sources_tenant ON remnexa_sources_v1
 USING (tenant_id = current_setting('app.tenant_id', true))
 WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
 END IF;
END $$;
"""


class PostgresSourceLedger:
    """Ограниченный журнал исходников с текущей проверкой revision и прав."""

    def __init__(
        self,
        scoped: ScopedPostgres,
        namespace: MemoryNamespace,
        permissions: PermissionChecker,
    ) -> None:
        """Фиксирует namespace из серверной конфигурации, не из входного текста."""
        self._scoped = scoped
        self._ns = namespace
        self._permissions = permissions

    def initialize(self) -> None:
        """Применяет только аддитивную схему; вызывается оператором отдельно."""
        with self._scoped.connection(self._ns.scope) as conn:
            conn.execute(_SCHEMA)
        PostgresProjectionStore(self._scoped, self._ns).initialize()

    def _allowed(self, context: BrainContext, action: str) -> bool:
        if TenantScope.from_context(context) != self._ns.scope:
            return False
        permission = f"memory.{action}:{self._ns.key}"
        decision = self._permissions.check(context, permission)
        return (
            decision.kind == "allow"
            and decision.principal_id == context.actor
            and decision.permission == permission
        )

    def append(
        self,
        context: BrainContext,
        identifier: str,
        payload: SourceInput,
    ) -> SourceEntry:
        """Сохраняет новую версию без перезаписи оригинала; повтор идемпотентен."""
        if not self._allowed(context, "write"):
            raise_fault("memory.denied", "source write denied")
        ns = self._ns
        entry = SourceEntry(
            identifier=identifier,
            payload=payload,
            sha256=hashlib.sha256(payload.text.encode()).hexdigest(),
            observed_at=datetime.now(UTC),
            actor=context.actor,
            context=context,
        )
        with self._scoped.connection(ns.scope) as conn:
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (int(ns.key[:15], 16),))
            rows = conn.execute(
                "SELECT body FROM remnexa_sources_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s AND source_id=%s "
                "ORDER BY revision DESC",
                (ns.scope.tenant_id, ns.key, identifier),
            ).fetchall()
            existing = [SourceEntry.model_validate(row[0]) for row in rows]
            repeated = next(
                (e for e in existing if e.payload.revision == payload.revision), None
            )
            if repeated is not None:
                if repeated.payload.fingerprint != payload.fingerprint:
                    raise_fault("memory.conflict", "source revision already exists")
                return repeated
            if existing and payload.revision <= existing[0].payload.revision:
                raise_fault("memory.conflict", "source revision must increase")
            erased = conn.execute(
                "SELECT 1 FROM brain_memory_projection_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND kind='erasure' AND source_id=%s",
                (ns.scope.tenant_id, ns.key, identifier),
            ).fetchone()
            if erased:
                raise_fault("memory.denied", "source was explicitly erased")
            body = entry.model_dump_json()
            conn.execute(
                "INSERT INTO remnexa_sources_v1 VALUES (%s,%s,%s,%s,%s::jsonb)",
                (ns.scope.tenant_id, ns.key, identifier, payload.revision, body),
            )
        return entry

    def read(
        self,
        context: BrainContext,
        identifier: str,
        revision: int | None = None,
    ) -> SourceEntry | None:
        """Читает текущую или явно выбранную старую версию под namespace grant."""
        if not self._allowed(context, "read"):
            raise_fault("memory.denied", "source read denied")
        ns = self._ns
        with self._scoped.connection(ns.scope) as conn:
            row = conn.execute(
                "SELECT body FROM remnexa_sources_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND source_id=%s "
                "AND (%s::integer IS NULL OR revision=%s) ORDER "
                "BY revision DESC LIMIT 1",
                (ns.scope.tenant_id, ns.key, identifier, revision, revision),
            ).fetchone()
        return SourceEntry.model_validate(row[0]) if row else None

    def verify(self, context: BrainContext, source: EvidenceRef) -> Freshness:
        """Проверяет реальные текущие bytes; архивная ссылка не становится current."""
        if not self._allowed(context, "read"):
            return "denied"
        if source.source != "remnexa-upload":
            return "unknown"
        entry = self.read(context, source.ref)
        if entry is None:
            return "unknown"
        return "current" if entry.evidence == source else "stale"

    def export(self, context: BrainContext) -> NamespaceExport:
        """Читает обе таблицы в одном repeatable-read snapshot без потери истории."""
        if not self._allowed(context, "read"):
            raise_fault("memory.denied", "export denied")
        ns = self._ns
        with self._scoped.connection(ns.scope) as conn:
            # ScopedPostgres уже установил tenant GUC. Изоляцию задаём до чтения
            # бизнес-таблиц через session characteristic после первой транзакции.
            conn.commit()
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            row = conn.execute(
                "SELECT body FROM brain_memory_state_v1 WHERE "
                "tenant_id=%s AND namespace_key=%s",
                (ns.scope.tenant_id, ns.key),
            ).fetchone()
            rows = conn.execute(
                "SELECT body FROM remnexa_sources_v1 WHERE "
                "tenant_id=%s AND namespace_key=%s "
                "ORDER BY source_id,revision",
                (ns.scope.tenant_id, ns.key),
            ).fetchall()
            artifacts = conn.execute(
                "SELECT body FROM brain_memory_projection_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s ORDER BY identifier",
                (ns.scope.tenant_id, ns.key),
            ).fetchall()
        memory = (
            MemoryState.model_validate(row[0]) if row else MemoryState(namespace=ns)
        )
        return NamespaceExport(
            exported_at=datetime.now(UTC),
            memory=memory,
            sources=tuple(SourceEntry.model_validate(item[0]) for item in rows),
            artifacts=tuple(ARTIFACT.validate_python(item[0]) for item in artifacts),
        )

    def page(
        self, context: BrainContext, after_id: str = "", after_revision: int = 0
    ) -> tuple[SourceEntry, ...]:
        """Постранично читает весь журнал без фиксированного лимита истории."""
        if not self._allowed(context, "read"):
            raise_fault("memory.denied", "history denied")
        with self._scoped.connection(self._ns.scope) as conn:
            rows = conn.execute(
                "SELECT body FROM remnexa_sources_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND (source_id,revision)>(%s,%s) "
                "ORDER BY source_id,revision LIMIT 100",
                (self._ns.scope.tenant_id, self._ns.key, after_id, after_revision),
            ).fetchall()
        return tuple(SourceEntry.model_validate(row[0]) for row in rows)
