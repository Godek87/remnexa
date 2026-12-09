"""PostgreSQL work ledger: SKIP LOCKED leases, fenced completion, dead letters.

Time is the database clock, so workers on different hosts agree on expiry.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final
from uuid import uuid4

from brain_memory.domain.work import (
    CLAIM_WORK,
    CONSOLIDATE_SUBJECT,
    CONSOLIDATE_WORK,
    WorkItem,
    WorkLease,
    WorkPolicy,
)
from brain_memory.infrastructure.optional_schema import OptionalSchema

if TYPE_CHECKING:
    import psycopg
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.models import MemoryNamespace

TABLES = ("remnexa_work_schema_v1", "remnexa_work_v1")
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_work_schema_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 version integer NOT NULL, checksum text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,version)
);
CREATE TABLE IF NOT EXISTS remnexa_work_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 kind text NOT NULL, subject text NOT NULL, version text NOT NULL,
 status text NOT NULL CHECK(status IN ('queued','leased','done','dead')),
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
 available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 lease_token text, lease_until timestamptz,
 last_error text CHECK(last_error IS NULL OR length(last_error)<=64),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(tenant_id,namespace_key,kind,subject)
);
CREATE INDEX IF NOT EXISTS remnexa_work_ready_v1 ON remnexa_work_v1
 (tenant_id,namespace_key,status,available_at);
"""
WORK_SCHEMA = OptionalSchema(name="work", ddl=SCHEMA, tables=TABLES, lock=75681394032)
install = WORK_SCHEMA.install
ready = WORK_SCHEMA.ready
_COLUMNS = "kind,subject,version,status,attempts,last_error"
CLAIMABLE_MEDIA: Final = frozenset({"text/plain", "text/markdown"})


class PostgresWorkLedger:
    """One namespace's queue; every statement is tenant- and namespace-bound."""

    def __init__(
        self,
        scoped: ScopedPostgres,
        namespace: MemoryNamespace,
        policy: WorkPolicy | None = None,
    ) -> None:
        """Bind the trusted namespace and retry policy at composition time."""
        self.scoped, self.ns = scoped, namespace
        self.scope = (namespace.scope.tenant_id, namespace.key)
        self.policy = policy or WorkPolicy()

    def enqueue(self, kind: str, subject: str, version: str) -> WorkItem:
        """Queue work; a new version supersedes any earlier state or lease."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            enqueue_in(conn, self.scope, kind, subject, version)
            return self._item(conn, kind, subject)

    def claim(self, kinds: tuple[str, ...]) -> WorkLease | None:
        """Lease the oldest due item, recovering expired leases."""
        ready(self.scoped, self.ns)
        token = uuid4().hex
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "UPDATE remnexa_work_v1 SET status='dead',last_error='lease_expired',"
                "lease_token=NULL,lease_until=NULL,updated_at=clock_timestamp() "
                "WHERE tenant_id=%s AND namespace_key=%s AND kind=ANY(%s) "
                "AND status='leased' AND lease_until<clock_timestamp() "
                "AND attempts>=%s",
                (*self.scope, list(kinds), self.policy.max_attempts),
            )
            row = conn.execute(
                "WITH due AS MATERIALIZED (SELECT kind,subject FROM remnexa_work_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s AND kind=ANY(%s) "
                "AND ((status='queued' AND available_at<=clock_timestamp()) OR "
                "(status='leased' AND lease_until<clock_timestamp())) "
                "ORDER BY available_at,subject LIMIT 1 FOR UPDATE SKIP LOCKED) "
                "UPDATE remnexa_work_v1 w SET status='leased',attempts=w.attempts+1,"
                "lease_token=%s,lease_until=clock_timestamp()+make_interval(secs=>%s),"
                "updated_at=clock_timestamp() FROM due WHERE w.tenant_id=%s "
                "AND w.namespace_key=%s AND w.kind=due.kind AND w.subject=due.subject "
                "RETURNING w.kind,w.subject,w.version,w.status,w.attempts,w.last_error",
                (
                    *self.scope,
                    list(kinds),
                    token,
                    self.policy.lease_seconds,
                    *self.scope,
                ),
            ).fetchone()
        if row is None:
            return None
        return WorkLease(item=_row(row), token=token)

    def renew(self, lease: WorkLease) -> bool:
        """Extend a live lease; False means another worker owns the work now."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            return (
                conn.execute(
                    "UPDATE remnexa_work_v1 SET "
                    "lease_until=clock_timestamp()+make_interval(secs=>%s) "
                    "WHERE tenant_id=%s AND namespace_key=%s AND kind=%s "
                    "AND subject=%s AND lease_token=%s AND status='leased' "
                    "AND lease_until>clock_timestamp()",
                    (self.policy.lease_seconds, *self.scope, *_key(lease), lease.token),
                ).rowcount
                == 1
            )

    def complete(self, lease: WorkLease) -> bool:
        """Mark done unless superseded; idempotent for the same lease."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            return complete_in(conn, self.scope, lease)

    def fail(self, lease: WorkLease, code: str, *, retryable: bool = True) -> WorkItem:
        """Back off and retry, or dead-letter once attempts are exhausted."""
        ready(self.scoped, self.ns)
        delay = self.policy.backoff(lease.item.attempts).total_seconds()
        with self.scoped.connection(self.ns.scope) as conn:
            conn.execute(
                "UPDATE remnexa_work_v1 SET status=CASE WHEN %s OR attempts>=%s "
                "THEN 'dead' ELSE 'queued' END,"
                "available_at=clock_timestamp()+make_interval(secs=>%s),"
                "lease_token=NULL,lease_until=NULL,last_error=%s,"
                "updated_at=clock_timestamp() WHERE tenant_id=%s "
                "AND namespace_key=%s AND kind=%s AND subject=%s AND lease_token=%s "
                "AND status='leased'",
                (
                    not retryable,
                    self.policy.max_attempts,
                    delay,
                    code[:64],
                    *self.scope,
                    *_key(lease),
                    lease.token,
                ),
            )
            return self._item(conn, *_key(lease))

    def replay(self, kind: str, subject: str) -> bool:
        """Operator action: return a dead item to the queue with fresh attempts."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            return (
                conn.execute(
                    "UPDATE remnexa_work_v1 SET status='queued',attempts=0,"
                    "available_at=clock_timestamp(),last_error=NULL,"
                    "updated_at=clock_timestamp() WHERE tenant_id=%s "
                    "AND namespace_key=%s AND kind=%s AND subject=%s "
                    "AND status='dead'",
                    (*self.scope, kind, subject),
                ).rowcount
                == 1
            )

    def dead(self, limit: int = 100) -> tuple[WorkItem, ...]:
        """Dead letters for operators, oldest first."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                f"SELECT {_COLUMNS} FROM remnexa_work_v1 WHERE "  # noqa: S608
                "tenant_id=%s AND namespace_key=%s AND status='dead' "
                "ORDER BY updated_at,kind,subject LIMIT %s",
                (*self.scope, limit),
            ).fetchall()
        return tuple(_row(row) for row in rows)

    def counts(self) -> dict[str, int]:
        """Readiness signal: number of items per status."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            rows = conn.execute(
                "SELECT status,count(*) FROM remnexa_work_v1 "
                "WHERE tenant_id=%s AND namespace_key=%s GROUP BY status",
                self.scope,
            ).fetchall()
        return {str(row[0]): int(row[1]) for row in rows}

    def item(self, kind: str, subject: str) -> WorkItem | None:
        """Current state of one unit of work."""
        ready(self.scoped, self.ns)
        with self.scoped.connection(self.ns.scope) as conn:
            return self._find(conn, kind, subject)

    def _find(
        self, conn: psycopg.Connection, kind: str, subject: str
    ) -> WorkItem | None:
        row = conn.execute(
            f"SELECT {_COLUMNS} FROM remnexa_work_v1 WHERE tenant_id=%s "  # noqa: S608
            "AND namespace_key=%s AND kind=%s AND subject=%s",
            (*self.scope, kind, subject),
        ).fetchone()
        return _row(row) if row else None

    def _item(self, conn: psycopg.Connection, kind: str, subject: str) -> WorkItem:
        found = self._find(conn, kind, subject)
        if found is None:
            msg = "work item vanished"
            raise LookupError(msg)
        return found


def enqueue_in(
    conn: psycopg.Connection,
    scope: tuple[str, str],
    kind: str,
    subject: str,
    version: str,
) -> None:
    """Enqueue inside the caller's transaction (e.g. the original's finalize)."""
    conn.execute(
        "INSERT INTO remnexa_work_v1(tenant_id,namespace_key,kind,subject,version,"
        "status) VALUES(%s,%s,%s,%s,%s,'queued') "
        "ON CONFLICT(tenant_id,namespace_key,kind,subject) DO UPDATE SET "
        "version=EXCLUDED.version,status='queued',attempts=0,"
        "available_at=clock_timestamp(),lease_token=NULL,lease_until=NULL,"
        "last_error=NULL,updated_at=clock_timestamp() "
        "WHERE remnexa_work_v1.version<>EXCLUDED.version",
        (*scope, kind, subject, version),
    )


def enqueue_if_installed(
    conn: psycopg.Connection, scope: tuple[str, str], asset_id: str, sha256: str
) -> bool:
    """Queue claim extraction in the finalize transaction when the ledger exists."""
    installed = conn.execute("SELECT to_regclass('remnexa_work_v1')").fetchone()
    if installed is None or installed[0] is None:
        return False
    enqueue_in(conn, scope, CLAIM_WORK, asset_id, sha256)
    return True


def enqueue_consolidation_if_installed(
    conn: psycopg.Connection, scope: tuple[str, str], version: str
) -> bool:
    """Queue a consolidation pass in the caller's transaction when installed."""
    row = conn.execute(
        "SELECT to_regclass('remnexa_work_schema_v1'),"
        "to_regclass('remnexa_consolidation_schema_v1')"
    ).fetchone()
    if row is None or row[0] is None or row[1] is None:
        return False
    for table in ("remnexa_work_schema_v1", "remnexa_consolidation_schema_v1"):
        if (
            conn.execute(
                f"SELECT 1 FROM {table} WHERE tenant_id=%s "  # noqa: S608
                "AND namespace_key=%s",
                scope,
            ).fetchone()
            is None
        ):
            return False
    enqueue_in(conn, scope, CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT, version)
    return True


def complete_in(
    conn: psycopg.Connection, scope: tuple[str, str], lease: WorkLease
) -> bool:
    """Fenced completion inside the transaction that commits the work's effect."""
    return (
        conn.execute(
            "UPDATE remnexa_work_v1 SET status='done',lease_until=NULL,"
            "last_error=NULL,updated_at=clock_timestamp() WHERE tenant_id=%s "
            "AND namespace_key=%s AND kind=%s AND subject=%s AND version=%s "
            "AND lease_token=%s AND status IN ('leased','done')",
            (*scope, *_key(lease), lease.item.version, lease.token),
        ).rowcount
        == 1
    )


def _key(lease: WorkLease) -> tuple[str, str]:
    return lease.item.kind, lease.item.subject


def _row(row: tuple[object, ...]) -> WorkItem:
    return WorkItem.model_validate(dict(zip(_COLUMNS.split(","), row, strict=True)))
