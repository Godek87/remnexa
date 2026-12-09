"""Аддитивная admin-миграция OperationCase с FORCE RLS и immutable audit."""

import re

from brain_fabric.domain.fault import FaultError, new_fault, raise_fault


def checked_case_schema(name: str) -> str:
    """Проверяет ограниченное имя отдельной схемы без SQL-интерполяции."""
    if (
        not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name)
        or name == "public"
        or name.startswith("pg_")
    ):
        raise_fault("operation_case.invalid", "невалидное имя схемы")
    return name


_DDL = """
CREATE TABLE IF NOT EXISTS cases (
    tenant_id text NOT NULL,
    id text NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    created_at timestamptz NOT NULL,
    body jsonb NOT NULL,
    PRIMARY KEY (tenant_id, id)
);
CREATE INDEX IF NOT EXISTS case_listing ON cases (tenant_id, created_at, id);
CREATE TABLE IF NOT EXISTS entries (
    tenant_id text NOT NULL,
    case_id text NOT NULL,
    version integer NOT NULL,
    id text NOT NULL,
    section text NOT NULL,
    body jsonb NOT NULL,
    PRIMARY KEY (tenant_id, case_id, version),
    UNIQUE (tenant_id, case_id, id),
    FOREIGN KEY (tenant_id, case_id) REFERENCES cases (tenant_id, id)
);
CREATE TABLE IF NOT EXISTS audit (
    tenant_id text NOT NULL,
    id text NOT NULL,
    case_id text NOT NULL,
    body jsonb NOT NULL,
    PRIMARY KEY (tenant_id, id)
);
CREATE INDEX IF NOT EXISTS case_audit_listing ON audit (tenant_id, case_id, id);
CREATE TABLE IF NOT EXISTS receipts (
    tenant_id text NOT NULL,
    actor text NOT NULL,
    command_id text NOT NULL,
    fingerprint text NOT NULL,
    result jsonb NOT NULL,
    PRIMARY KEY (tenant_id, actor, command_id)
);
CREATE TABLE IF NOT EXISTS outbox (
    tenant_id text NOT NULL,
    case_id text NOT NULL,
    version integer NOT NULL,
    event jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    sent boolean NOT NULL DEFAULT false,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    PRIMARY KEY (tenant_id, case_id, version),
    FOREIGN KEY (tenant_id, case_id) REFERENCES cases (tenant_id, id)
);
CREATE INDEX IF NOT EXISTS case_outbox_pending ON outbox
    (tenant_id, case_id, version) WHERE NOT sent;
CREATE OR REPLACE FUNCTION immutable_record() RETURNS trigger
LANGUAGE plpgsql AS $$ BEGIN
    RAISE EXCEPTION 'append-only record';
END $$;
CREATE OR REPLACE FUNCTION immutable_outbox() RETURNS trigger
LANGUAGE plpgsql AS $$ BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'outbox cannot be deleted';
    END IF;
    IF (NEW.tenant_id,NEW.case_id,NEW.version,NEW.event,NEW.created_at)
       IS DISTINCT FROM
       (OLD.tenant_id,OLD.case_id,OLD.version,OLD.event,OLD.created_at)
       OR (OLD.sent AND NOT NEW.sent) THEN
        RAISE EXCEPTION 'immutable outbox envelope';
    END IF;
    RETURN NEW;
END $$;
"""


def migrate_operation_cases(
    admin_dsn: str, *, runtime_role: str = "brain_app", schema: str = "brain_cases"
) -> None:
    """Создаёт свою схему; повтор не удаляет данные и не создаёт общих ролей.

    Raises:
        FaultError: invalid для имени схемы, extra_missing без psycopg,
            unavailable при ошибке миграции. DSN не включается в fault.
    """
    try:
        import psycopg
    except ImportError as exc:
        raise FaultError(
            new_fault("operation_case.extra_missing", "нужен psycopg")
        ) from exc
    schema = checked_case_schema(schema)
    sql = psycopg.sql
    try:
        with psycopg.connect(admin_dsn, connect_timeout=5) as conn:
            conn.execute("SET LOCAL statement_timeout = '10s'")
            conn.execute("SET LOCAL lock_timeout = '5s'")
            conn.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema))
            )
            conn.execute(
                sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                    sql.Identifier(schema)
                )
            )
            conn.execute(_DDL)
            for table in ("cases", "entries", "audit", "receipts", "outbox"):
                ident = sql.Identifier(table)
                conn.execute(
                    sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(ident)
                )
                conn.execute(
                    sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(ident)
                )
                # Замена только своей политики внутри атомарной admin-транзакции.
                conn.execute(
                    sql.SQL("DROP POLICY IF EXISTS tenant_isolation ON {}").format(
                        ident
                    )
                )
                conn.execute(
                    sql.SQL(
                        "CREATE POLICY tenant_isolation ON {} "
                        "USING (tenant_id = "
                        "current_setting('app.tenant_id', true)) "
                        "WITH CHECK (tenant_id = "
                        "current_setting('app.tenant_id', true))"
                    ).format(ident)
                )
                conn.execute(
                    sql.SQL("GRANT SELECT, INSERT ON {} TO {}").format(
                        ident, sql.Identifier(runtime_role)
                    )
                )
            for table in ("cases", "outbox"):
                conn.execute(
                    sql.SQL("GRANT UPDATE ON {} TO {}").format(
                        sql.Identifier(table), sql.Identifier(runtime_role)
                    )
                )
            for table in ("entries", "audit", "receipts", "outbox"):
                ident = sql.Identifier(table)
                function = (
                    "immutable_outbox" if table == "outbox" else "immutable_record"
                )
                conn.execute(
                    sql.SQL(
                        "CREATE OR REPLACE TRIGGER protect_record "
                        "BEFORE UPDATE OR DELETE ON {} "
                        "FOR EACH ROW EXECUTE FUNCTION {}()"
                    ).format(ident, sql.Identifier(function))
                )
            conn.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                    sql.Identifier(schema), sql.Identifier(runtime_role)
                )
            )
    except psycopg.Error as exc:
        raise FaultError(
            new_fault("operation_case.unavailable", "миграция PG не выполнена")
        ) from exc
