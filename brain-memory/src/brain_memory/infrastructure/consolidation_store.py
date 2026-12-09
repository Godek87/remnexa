"""PostgreSQL long-term memory and the append-only consolidation decision log.

Short-term records are read from the curated snapshot and never written here.
A pass plans and applies its effects together with the fenced work completion
in one transaction, so a crash or a lost lease leaves no partial effect.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from psycopg.types.json import Jsonb
from pydantic import AwareDatetime

from brain_memory.domain.consolidation import (
    TERMINAL,
    DecisionEntry,
    EvidenceLink,
    LongTermRecord,
    Plan,
    ShortTermRecord,
    plan,
)
from brain_memory.domain.models import MemoryModel, MemoryState
from brain_memory.domain.work import LeaseLostError
from brain_memory.infrastructure.optional_schema import OptionalSchema
from brain_memory.infrastructure.work_store import complete_in

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from datetime import datetime

    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.consolidation import Proposal, RecordKey
    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.domain.work import WorkLease

TABLES = (
    "remnexa_consolidation_schema_v1",
    "remnexa_longterm_v1",
    "remnexa_longterm_evidence_v1",
    "remnexa_consolidation_log_v1",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_consolidation_schema_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 version integer NOT NULL, checksum text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,version)
);
CREATE TABLE IF NOT EXISTS remnexa_longterm_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, record_id text NOT NULL,
 kind text NOT NULL CHECK(kind IN ('fact','experience')),
 evidence_kind text NOT NULL
  CHECK(evidence_kind IN ('observed','reported','inferred','simulated')),
 topic text NOT NULL, statement text NOT NULL, statement_key text NOT NULL,
 valid_from timestamptz NOT NULL, valid_until timestamptz,
 known_from timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(tenant_id,namespace_key,record_id)
);
CREATE INDEX IF NOT EXISTS remnexa_longterm_key_v1 ON remnexa_longterm_v1
 (tenant_id,namespace_key,statement_key);
CREATE TABLE IF NOT EXISTS remnexa_longterm_evidence_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL, record_id text NOT NULL,
 source_record_id text NOT NULL, source_revision text NOT NULL,
 source_refs jsonb NOT NULL,
 known_from timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(tenant_id,namespace_key,record_id,source_record_id,source_revision),
 FOREIGN KEY(tenant_id,namespace_key,record_id)
  REFERENCES remnexa_longterm_v1 ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS remnexa_longterm_evidence_source_v1
 ON remnexa_longterm_evidence_v1(tenant_id,namespace_key,source_record_id);
CREATE TABLE IF NOT EXISTS remnexa_consolidation_log_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 seq bigint GENERATED ALWAYS AS IDENTITY, input_hash text NOT NULL,
 record_id text NOT NULL, revision text NOT NULL,
 decision text NOT NULL
  CHECK(decision IN ('promote','merge','keep','expire','conflict')),
 reason text NOT NULL CHECK(reason IN (
  'repeated_across_sources','model_grounded','same_statement',
  'exact_duplicate','single_source','ungrounded_quote','evidence_kind_differs',
  'not_promotable_kind','valid_until_passed','contradicts_active_fact')),
 target text, rules_version text NOT NULL, model_version text,
 decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(tenant_id,namespace_key,seq),
 UNIQUE(tenant_id,namespace_key,input_hash)
);
CREATE OR REPLACE FUNCTION remnexa_consolidation_log_append_only()
 RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'consolidation log is append-only'; END $$;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_trigger
  WHERE tgname='remnexa_consolidation_log_append_only') THEN
  CREATE TRIGGER remnexa_consolidation_log_append_only
   BEFORE UPDATE OR DELETE ON remnexa_consolidation_log_v1
   FOR EACH ROW EXECUTE FUNCTION remnexa_consolidation_log_append_only();
 END IF;
END $$;
"""
CONSOLIDATION_SCHEMA = OptionalSchema(
    name="consolidation", ddl=SCHEMA, tables=TABLES, lock=75681394033
)
install = CONSOLIDATION_SCHEMA.install
ready = CONSOLIDATION_SCHEMA.ready


class LoggedDecision(DecisionEntry):
    """A decision as stored, with its position in the log."""

    seq: int


class ConflictMark(MemoryModel):
    """A short-term statement that contradicts a visible long-term fact."""

    longterm_id: str
    record_id: str
    revision: str
    statement: str
    decided_at: AwareDatetime


class LongTermReadout(MemoryModel):
    """Long-term records visible at both times, with their open conflicts."""

    records: tuple[LongTermRecord, ...]
    conflicts: tuple[ConflictMark, ...]
    hidden: int


class PostgresConsolidationStore:
    """One namespace; every statement is tenant- and namespace-bound."""

    def __init__(self, scoped: ScopedPostgres, namespace: MemoryNamespace) -> None:
        """Bind the trusted namespace at composition time."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)

    def pending(self, model_version: str) -> tuple[ShortTermRecord, ...]:
        """Records the deterministic tier would keep as single-source.

        Read-only; used to ask the optional model outside the write transaction.
        """
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            now = _clock(conn)
            state = _state(conn, self.scope)
            records = _short_term(state)
            terminal, rejected = self._decided(conn, model_version)
            draft = plan(
                records,
                _active(self._existing(conn), state),
                decided=terminal,
                rejected=rejected,
                now=now,
            )
        wanted = {
            (d.record_id, d.revision)
            for d in draft.decisions
            if d.reason == "single_source"
        }
        return tuple(r for r in records if r.key in wanted)

    def consolidate(
        self,
        lease: WorkLease,
        proposals: Mapping[RecordKey, Proposal | None] | None = None,
        model_version: str | None = None,
    ) -> Plan:
        """Plan and apply one pass; commits only together with the lease."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s)", (int(self.ns.key[:15], 16) ^ 7,)
            )
            now = _clock(conn)
            state = _state(conn, self.scope)
            terminal, rejected = self._decided(conn, model_version)
            result = plan(
                _short_term(state),
                _active(self._existing(conn), state),
                decided=terminal,
                rejected=rejected,
                now=now,
                proposals=proposals,
                model_version=model_version,
            )
            self._apply(conn, result)
            if not complete_in(conn, self.scope, lease):
                raise LeaseLostError
        return result

    def _apply(self, conn: psycopg.Connection, result: Plan) -> None:
        for record in result.records:
            conn.execute(
                "INSERT INTO remnexa_longterm_v1(tenant_id,namespace_key,record_id,"
                "kind,evidence_kind,topic,statement,statement_key,valid_from,"
                "valid_until) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT DO NOTHING",
                (
                    *self.scope,
                    record.id,
                    record.kind,
                    record.evidence_kind,
                    record.topic,
                    record.statement,
                    record.statement_key,
                    record.valid_from,
                    record.valid_until,
                ),
            )
        for target, link in result.evidence:
            conn.execute(
                "INSERT INTO remnexa_longterm_evidence_v1(tenant_id,namespace_key,"
                "record_id,source_record_id,source_revision,source_refs) "
                "VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (
                    *self.scope,
                    target,
                    link.record_id,
                    link.revision,
                    Jsonb(list(link.source_refs)),
                ),
            )
        for entry in result.decisions:
            conn.execute(
                "INSERT INTO remnexa_consolidation_log_v1(tenant_id,namespace_key,"
                "input_hash,record_id,revision,decision,reason,target,rules_version,"
                "model_version) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT DO NOTHING",
                (
                    *self.scope,
                    entry.input_hash,
                    entry.record_id,
                    entry.revision,
                    entry.decision,
                    entry.reason,
                    entry.target,
                    entry.rules_version,
                    entry.model_version,
                ),
            )

    def _decided(
        self, conn: psycopg.Connection, model_version: str | None
    ) -> tuple[frozenset[RecordKey], frozenset[RecordKey]]:
        rows = conn.execute(
            "SELECT record_id,revision,decision,reason,model_version "
            "FROM remnexa_consolidation_log_v1 WHERE tenant_id=%s AND namespace_key=%s",
            self.scope,
        ).fetchall()
        terminal = frozenset((str(r[0]), str(r[1])) for r in rows if r[2] in TERMINAL)
        rejected = frozenset(
            (str(r[0]), str(r[1]))
            for r in rows
            if r[3] == "ungrounded_quote" and model_version and r[4] == model_version
        )
        return terminal, rejected

    def _existing(
        self, conn: psycopg.Connection, known_at: datetime | None = None
    ) -> list[LongTermRecord]:
        bound = (known_at, known_at)
        rows = conn.execute(
            "SELECT record_id,kind,evidence_kind,topic,statement,statement_key,"
            "valid_from,valid_until,known_from FROM remnexa_longterm_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s "
            "AND (%s::timestamptz IS NULL OR known_from<=%s) ORDER BY record_id",
            (*self.scope, *bound),
        ).fetchall()
        links: dict[str, list[EvidenceLink]] = {}
        for row in conn.execute(
            "SELECT record_id,source_record_id,source_revision,source_refs,known_from "
            "FROM remnexa_longterm_evidence_v1 WHERE tenant_id=%s AND namespace_key=%s "
            "AND (%s::timestamptz IS NULL OR known_from<=%s) "
            "ORDER BY known_from,source_record_id",
            (*self.scope, *bound),
        ).fetchall():
            links.setdefault(str(row[0]), []).append(
                EvidenceLink(
                    record_id=row[1],
                    revision=row[2],
                    source_refs=tuple(row[3]),
                    known_from=row[4],
                )
            )
        return [
            LongTermRecord(
                id=row[0],
                kind=row[1],
                evidence_kind=row[2],
                topic=row[3],
                statement=row[4],
                statement_key=row[5],
                valid_from=row[6],
                valid_until=row[7],
                known_from=row[8],
                evidence=tuple(links.get(str(row[0]), ())),
            )
            for row in rows
        ]

    def readout(self, valid_at: datetime, known_at: datetime) -> LongTermReadout:
        """Visible records: known by ``known_at``, valid at ``valid_at``, live sources.

        A record is hidden whenever any of its source records is forgotten, at
        every ``known_at``; evidence whose source record is gone does not count.
        """
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            state = _state(conn, self.scope)
            known = self._existing(conn, known_at)
            conflict_rows = conn.execute(
                "SELECT target,record_id,revision,decided_at FROM "
                "remnexa_consolidation_log_v1 WHERE tenant_id=%s AND namespace_key=%s "
                "AND decision='conflict' AND decided_at<=%s ORDER BY seq",
                (*self.scope, known_at),
            ).fetchall()
        live = _active(known, state)
        visible = [
            r
            for r in live
            if r.valid_from <= valid_at
            and (r.valid_until is None or valid_at < r.valid_until)
        ]
        ids = {r.id for r in visible}
        current = _live_records(state)
        conflicts = tuple(
            ConflictMark(
                longterm_id=row[0],
                record_id=row[1],
                revision=row[2],
                statement=current[row[1], row[2]].statement,
                decided_at=row[3],
            )
            for row in conflict_rows
            if row[0] in ids and (row[1], row[2]) in current
        )
        return LongTermReadout(
            records=tuple(visible), conflicts=conflicts, hidden=len(known) - len(live)
        )

    def decisions(self, after: int = 0, limit: int = 100) -> tuple[LoggedDecision, ...]:
        """Log page in insertion order."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                "SELECT seq,record_id,revision,decision,reason,target,rules_version,"
                "model_version,decided_at FROM remnexa_consolidation_log_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s AND seq>%s "
                "ORDER BY seq LIMIT %s",
                (*self.scope, after, max(1, min(limit, 500))),
            ).fetchall()
        return tuple(
            LoggedDecision(
                seq=row[0],
                record_id=row[1],
                revision=row[2],
                decision=row[3],
                reason=row[4],
                target=row[5],
                rules_version=row[6],
                model_version=row[7],
                decided_at=row[8],
            )
            for row in rows
        )

    def counts(self) -> dict[str, int]:
        """Rows per table, for operators and repeat-run checks."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            return {
                table: int(
                    conn.execute(
                        f"SELECT count(*) FROM {table} "  # noqa: S608
                        "WHERE tenant_id=%s AND namespace_key=%s",
                        self.scope,
                    ).fetchone()[0]  # type: ignore[index]
                )
                for table in TABLES[1:]
            }


def _clock(conn: psycopg.Connection) -> datetime:
    row = conn.execute("SELECT clock_timestamp()").fetchone()
    if row is None:
        raise LookupError("database clock unavailable")
    value: datetime = row[0]
    return value


def _state(conn: psycopg.Connection, scope: tuple[str, str]) -> MemoryState | None:
    row = conn.execute(
        "SELECT body FROM brain_memory_state_v1 WHERE tenant_id=%s "
        "AND namespace_key=%s",
        scope,
    ).fetchone()
    return MemoryState.model_validate(row[0]) if row else None


def _short_term(state: MemoryState | None) -> tuple[ShortTermRecord, ...]:
    return tuple(_live_records(state).values())


def _live_records(state: MemoryState | None) -> dict[RecordKey, ShortTermRecord]:
    if state is None:
        return {}
    forgotten = set(state.forgotten)
    records = (
        ShortTermRecord.of(record)
        for record in state.records
        if record.draft.id not in forgotten
    )
    return {record.key: record for record in records}


def _active(
    records: Iterable[LongTermRecord], state: MemoryState | None
) -> list[LongTermRecord]:
    """Drop records with a forgotten source; keep only evidence still present."""
    forgotten = set(state.forgotten) if state else set()
    present = set(_live_records(state))
    active = []
    for record in records:
        if any(link.record_id in forgotten for link in record.evidence):
            continue
        evidence = tuple(
            link
            for link in record.evidence
            if (link.record_id, link.revision) in present
        )
        if evidence:
            active.append(record.model_copy(update={"evidence": evidence}))
    return active


def purge_derived(
    conn: psycopg.Connection, scope: tuple[str, str], removed: Iterable[str]
) -> None:
    """Erasure inside the caller's transaction: drop evidence, then orphans."""
    installed = conn.execute(
        "SELECT to_regclass('remnexa_longterm_evidence_v1')"
    ).fetchone()
    ids = sorted(removed)
    if not ids or installed is None or installed[0] is None:
        return
    conn.execute(
        "DELETE FROM remnexa_longterm_evidence_v1 WHERE tenant_id=%s "
        "AND namespace_key=%s AND source_record_id=ANY(%s)",
        (*scope, ids),
    )
    conn.execute(
        "DELETE FROM remnexa_longterm_v1 l WHERE l.tenant_id=%s "
        "AND l.namespace_key=%s AND NOT EXISTS (SELECT 1 FROM "
        "remnexa_longterm_evidence_v1 e WHERE e.tenant_id=l.tenant_id "
        "AND e.namespace_key=l.namespace_key AND e.record_id=l.record_id)",
        scope,
    )
