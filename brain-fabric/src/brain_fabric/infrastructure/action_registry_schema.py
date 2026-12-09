"""Аддитивная миграция неизменяемого PG-каталога действий и аудита."""

import re
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import FaultError, new_fault, raise_fault

if TYPE_CHECKING:
    import psycopg


def checked_action_schema(name: str) -> str:
    """Проверяет имя отдельной схемы БД без SQL-интерполяции значений."""
    if re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name) is None:
        raise_fault("action.invalid_schema", "невалидное имя схемы PG")
    return name


def install_action_registry(
    connection: psycopg.Connection, schema: str = "brain_actions"
) -> None:
    """Устанавливает схему от владельца БД; повтор не удаляет сохранённые данные.

    Роль brain_app должна существовать и не иметь SUPERUSER/BYPASSRLS.
    Транзакцией и commit управляет вызывающий migration runner.
    """
    try:
        from psycopg import sql
    except ImportError as exc:
        raise FaultError(
            new_fault(
                "action.extra_missing", "установите brain-fabric[action-postgres]"
            )
        ) from exc
    namespace = sql.Identifier(checked_action_schema(schema))
    connection.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(namespace))
    connection.execute(
        sql.SQL("""
        CREATE TABLE IF NOT EXISTS {s}.definitions (
            tenant_id text NOT NULL,
            id text NOT NULL,
            version integer NOT NULL CHECK (version > 0),
            body jsonb NOT NULL CHECK (octet_length(body::text) <= 131072),
            compensation_id text,
            compensation_version integer,
            PRIMARY KEY (tenant_id, id, version),
            FOREIGN KEY (tenant_id, compensation_id, compensation_version)
                REFERENCES {s}.definitions (tenant_id, id, version),
            CHECK ((compensation_id IS NULL) = (compensation_version IS NULL)),
            CHECK (body->>'tenant_id' = tenant_id AND body->>'id' = id
                AND (body->>'version')::integer = version)
        );
        CREATE TABLE IF NOT EXISTS {s}.publication_audit (
            tenant_id text NOT NULL,
            action_id text NOT NULL,
            action_version integer NOT NULL,
            record jsonb NOT NULL,
            PRIMARY KEY (tenant_id, action_id, action_version),
            FOREIGN KEY (tenant_id, action_id, action_version)
                REFERENCES {s}.definitions (tenant_id, id, version),
            CHECK (record->'context'->>'tenant_id' = tenant_id)
        );
        CREATE OR REPLACE FUNCTION {s}.reject_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $body$
        BEGIN RAISE EXCEPTION 'action registry is append-only'; END
        $body$;
    """).format(s=namespace)
    )
    for name in ("definitions", "publication_audit"):
        table = sql.Identifier(schema, name)
        connection.execute(
            sql.SQL("""
            ALTER TABLE {t} ENABLE ROW LEVEL SECURITY;
            ALTER TABLE {t} FORCE ROW LEVEL SECURITY;
            DO $body$ BEGIN
                CREATE POLICY action_tenant_isolation ON {t}
                USING (tenant_id = current_setting('app.tenant_id', true))
                WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
            EXCEPTION WHEN duplicate_object THEN NULL; END $body$;
            CREATE OR REPLACE TRIGGER action_immutable
                BEFORE UPDATE OR DELETE ON {t}
                FOR EACH ROW EXECUTE FUNCTION {s}.reject_mutation();
            GRANT SELECT, INSERT ON {t} TO brain_app;
        """).format(t=table, s=namespace)
        )
    connection.execute(
        sql.SQL("GRANT USAGE ON SCHEMA {} TO brain_app").format(namespace)
    )
