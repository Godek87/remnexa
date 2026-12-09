"""Нормализованные производные записи: namespace, индексы и атомарный commit."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.learning import ARTIFACT, Erasure, Fact, Job
from brain_memory.domain.models import MemoryState
from brain_memory.domain.retrieval import tokens

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.learning import Artifact, JournalQuery
    from brain_memory.domain.models import MemoryNamespace

_SCHEMA = """
CREATE TABLE IF NOT EXISTS brain_memory_projection_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 kind text NOT NULL, identifier text NOT NULL, source_id text NOT NULL,
 body jsonb NOT NULL, search_text text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,identifier)
);
CREATE INDEX IF NOT EXISTS memory_projection_kind_v1
 ON brain_memory_projection_v1(tenant_id,namespace_key,kind,identifier);
CREATE INDEX IF NOT EXISTS memory_projection_source_v1
 ON brain_memory_projection_v1(tenant_id,namespace_key,source_id);
CREATE INDEX IF NOT EXISTS memory_projection_search_v1
 ON brain_memory_projection_v1 USING gin(to_tsvector('simple',search_text));
ALTER TABLE brain_memory_projection_v1 ENABLE ROW LEVEL SECURITY;
ALTER TABLE brain_memory_projection_v1 FORCE ROW LEVEL SECURITY;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname=current_schema()
 AND tablename='brain_memory_projection_v1'
 AND policyname='memory_projection_tenant') THEN
 CREATE POLICY memory_projection_tenant ON brain_memory_projection_v1
 USING(tenant_id=current_setting('app.tenant_id',true))
 WITH CHECK(tenant_id=current_setting('app.tenant_id',true));
 END IF;
END $$;
"""


class PostgresProjectionStore:
    """Проекции разделяют Source Ledger и Fabric scope, не создают второй архив."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Принимает только доверенную конфигурацию области."""
        self._scoped = scoped
        self.namespace = namespace

    def initialize(self) -> None:
        """Аддитивная миграция v1, без изменения старых таблиц."""
        with self._scoped.connection(self.namespace.scope) as conn:
            conn.execute(_SCHEMA)

    @property
    def key(self) -> tuple[str, str]:
        """Возвращает SQL scope; ключ не является полномочием."""
        return self.namespace.scope.tenant_id, self.namespace.key

    def get(self, identifier: str) -> Artifact | None:
        """Читает точный артефакт внутри namespace."""
        with self._scoped.connection(self.namespace.scope) as conn:
            row = conn.execute(
                "SELECT body FROM brain_memory_projection_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s",
                (*self.key, identifier),
            ).fetchone()
        return ARTIFACT.validate_python(row[0]) if row else None

    def put(self, artifact: Artifact, *, replace: bool = False) -> None:
        """Добавляет неизменяемый артефакт; состояние job можно обновить явно."""
        with self._scoped.connection(self.namespace.scope) as conn:
            self.lock(conn)
            self.write(conn, artifact, replace=replace)

    def lock(self, conn: psycopg.Connection) -> None:
        """Сериализует source deletion и публикацию производных результатов."""
        conn.execute(
            "SELECT pg_advisory_xact_lock(%s)", (int(self.namespace.key[:15], 16),)
        )

    def write(
        self, conn: psycopg.Connection, artifact: Artifact, *, replace: bool = False
    ) -> None:
        """Пишет внутри транзакции; используемые источники обязаны ещё существовать."""
        source_id = (
            artifact.source_id if isinstance(artifact, Erasure) else artifact.source.ref
        )
        if not isinstance(artifact, Erasure):
            row = conn.execute(
                "SELECT body FROM remnexa_sources_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND source_id=%s AND revision=%s",
                (*self.key, source_id, int(artifact.source.revision)),
            ).fetchone()
            if row is None or row[0]["sha256"] != artifact.source.sha256:
                raise_fault("memory.denied", "projection source unavailable")
        previous = conn.execute(
            "SELECT body FROM brain_memory_projection_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s AND identifier=%s FOR UPDATE",
            (*self.key, artifact.identifier),
        ).fetchone()
        if previous:
            old = ARTIFACT.validate_python(previous[0])
            if old == artifact:
                return
            if not replace or not isinstance(old, Job) or not isinstance(artifact, Job):
                raise_fault("memory.conflict", "artifact identity already exists")
            if old.state == "completed" or (
                artifact.state in {"failed", "completed"}
                and old.lease_token != artifact.lease_token
            ):
                raise_fault("memory.conflict", "stale processing lease")
            conn.execute(
                "UPDATE brain_memory_projection_v1 SET body=%s::jsonb "
                "WHERE tenant_id=%s AND namespace_key=%s AND identifier=%s",
                (artifact.model_dump_json(), *self.key, artifact.identifier),
            )
            return
        text = (
            " ".join(
                (
                    artifact.claim.subject,
                    artifact.claim.predicate,
                    artifact.claim.value,
                    artifact.claim.quote,
                )
            )
            if isinstance(artifact, Fact)
            else ""
        )
        conn.execute(
            "INSERT INTO brain_memory_projection_v1 VALUES "
            "(%s,%s,%s,%s,%s,%s::jsonb,%s)",
            (
                *self.key,
                artifact.kind,
                artifact.identifier,
                source_id,
                artifact.model_dump_json(),
                text,
            ),
        )

    def complete(self, job: Job, facts: tuple[Fact, ...]) -> None:
        """Публикует весь batch и completed job одним commit до transport ack."""
        with self._scoped.connection(self.namespace.scope) as conn:
            self.lock(conn)
            current = conn.execute(
                "SELECT body FROM brain_memory_projection_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s FOR UPDATE",
                (*self.key, job.identifier),
            ).fetchone()
            if current is None:
                raise_fault("memory.denied", "job removed")
            active = Job.model_validate(current[0])
            if active.state != "running" or active.lease_token != job.lease_token:
                raise_fault("memory.conflict", "stale processing lease")
            for fact in facts:
                self.write(conn, fact)
            self.write(conn, job, replace=True)

    def page(
        self, kind: str, after: str = "", limit: int = 100
    ) -> tuple[Artifact, ...]:
        """Пагинация по стабильному ID, максимум 500 результатов за вызов."""
        if not 1 <= limit <= 500:
            raise_fault("memory.invalid", "invalid page size")
        with self._scoped.connection(self.namespace.scope) as conn:
            rows = conn.execute(
                "SELECT body FROM brain_memory_projection_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND kind=%s AND identifier>%s "
                "ORDER BY identifier LIMIT %s",
                (*self.key, kind, after, limit),
            ).fetchall()
        return tuple(ARTIFACT.validate_python(row[0]) for row in rows)

    def candidates(
        self, query: JournalQuery, terms: tuple[str, ...]
    ) -> tuple[Fact, ...]:
        """Полнотекстовый поиск фильтрует области и оба времени до выдачи."""
        expression = " | ".join(dict.fromkeys(tokens(" ".join(terms))))
        if not expression:
            return ()
        with self._scoped.connection(self.namespace.scope) as conn:
            rows = conn.execute(
                "SELECT p.body FROM brain_memory_projection_v1 p "
                "JOIN remnexa_sources_v1 s ON s.tenant_id=p.tenant_id "
                "AND s.namespace_key=p.namespace_key AND s.source_id=p.source_id "
                "AND s.revision=(p.body->'source'->>'revision')::integer "
                "WHERE p.tenant_id=%s AND p.namespace_key=%s AND p.kind='fact' "
                "AND (s.body->'payload'->>'event_time')::timestamptz<=%s "
                "AND (s.body->>'observed_at')::timestamptz<=%s "
                "AND NOT EXISTS(SELECT 1 FROM remnexa_sources_v1 n "
                "WHERE n.tenant_id=s.tenant_id AND n.namespace_key=s.namespace_key "
                "AND n.source_id=s.source_id AND n.revision>s.revision "
                "AND (n.body->>'observed_at')::timestamptz<=%s "
                "AND (n.body->'payload'->>'event_time')::timestamptz<=%s) "
                "AND to_tsvector('simple',p.search_text) @@ to_tsquery('simple',%s) "
                "ORDER BY ts_rank_cd(to_tsvector('simple',p.search_text), "
                "to_tsquery('simple',%s)) DESC,p.identifier LIMIT 500",
                (
                    *self.key,
                    query.valid_at,
                    query.known_at,
                    query.known_at,
                    query.valid_at,
                    expression,
                    expression,
                ),
            ).fetchall()
        return tuple(Fact.model_validate(row[0]) for row in rows)

    def erase(self, source_id: str) -> None:
        """Удаляет живой оригинал, проекции и транзитивные curated-зависимости."""
        with self._scoped.connection(self.namespace.scope) as conn:
            self.lock(conn)
            removed = conn.execute(
                "DELETE FROM brain_memory_projection_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND source_id=%s AND kind<>'erasure' "
                "RETURNING identifier",
                (*self.key, source_id),
            ).fetchall()
            ids = [str(row[0]) for row in removed]
            while ids:
                dependents = conn.execute(
                    "DELETE FROM brain_memory_projection_v1 WHERE tenant_id=%s "
                    "AND namespace_key=%s AND (body->>'method_id'=ANY(%s) "
                    "OR body->>'previous'=ANY(%s) OR body->>'selected'=ANY(%s) "
                    "OR body->'rejected' ?| %s) RETURNING identifier",
                    (*self.key, ids, ids, ids, ids),
                ).fetchall()
                ids = [str(row[0]) for row in dependents]
            conn.execute(
                "DELETE FROM remnexa_sources_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND source_id=%s",
                (*self.key, source_id),
            )
            self._erase_curated(conn, source_id)
            existing = conn.execute(
                "SELECT 1 FROM brain_memory_projection_v1 WHERE tenant_id=%s "
                "AND namespace_key=%s AND identifier=%s",
                (*self.key, "erased-" + source_id),
            ).fetchone()
            if not existing:
                self.write(
                    conn,
                    Erasure(
                        identifier="erased-" + source_id,
                        source_id=source_id,
                        at=datetime.now(UTC),
                    ),
                )

    def _erase_curated(self, conn: psycopg.Connection, source_id: str) -> None:
        row = conn.execute(
            "SELECT body FROM brain_memory_state_v1 WHERE tenant_id=%s "
            "AND namespace_key=%s FOR UPDATE",
            self.key,
        ).fetchone()
        if row is None:
            return
        state = MemoryState.model_validate(row[0])
        removed = {
            r.draft.id
            for r in state.records
            if any(
                s.ref == source_id and s.source == "remnexa-upload"
                for s in r.draft.sources
            )
        }
        for _ in range(len(state.records)):
            dependents = {
                r.draft.id
                for r in state.records
                if {*r.draft.supporting_ids, *r.draft.supersedes} & removed
            }
            if dependents <= removed:
                break
            removed |= dependents
        from brain_memory.infrastructure.consolidation_store import purge_derived

        purge_derived(conn, self.key, removed)
        updated = state.model_copy(
            update={
                "generation": state.generation + 1,
                "records": tuple(r for r in state.records if r.draft.id not in removed),
                "forgotten": tuple(i for i in state.forgotten if i not in removed),
                "receipts": tuple(
                    r for r in state.receipts if r.record_id not in removed
                ),
            }
        )
        conn.execute(
            "UPDATE brain_memory_state_v1 SET generation=%s,body=%s::jsonb "
            "WHERE tenant_id=%s AND namespace_key=%s",
            (updated.generation, updated.model_dump_json(), *self.key),
        )
