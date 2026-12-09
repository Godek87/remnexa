"""Административная миграция CH-047 v1: отдельная schema, без удаления данных."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import psycopg

_TABLES = {
    "topics": """tenant_id text NOT NULL, topic text NOT NULL,
        sequence bigint NOT NULL DEFAULT 0, PRIMARY KEY (tenant_id, topic)""",
    "outbox": """tenant_id text NOT NULL, topic text NOT NULL,
        sequence bigint NOT NULL, event_id text NOT NULL, envelope jsonb NOT NULL,
        PRIMARY KEY (tenant_id, event_id), UNIQUE (tenant_id, topic, sequence)""",
    "subscriptions": """tenant_id text NOT NULL, topic text NOT NULL,
        subscriber text NOT NULL, acknowledged bigint NOT NULL DEFAULT 0,
        issued bigint NOT NULL DEFAULT 0, token text NOT NULL DEFAULT '',
        deadline timestamptz NOT NULL DEFAULT '-infinity',
        PRIMARY KEY (tenant_id, topic, subscriber)""",
    "inbox": """tenant_id text NOT NULL, subscriber text NOT NULL,
        event_id text NOT NULL, PRIMARY KEY (tenant_id, subscriber, event_id)""",
    "audit": """tenant_id text NOT NULL, id text NOT NULL, record jsonb NOT NULL,
        PRIMARY KEY (tenant_id, id)""",
}


def install_event_transport(
    connection: psycopg.Connection, *, schema: str, app_role: str
) -> None:
    """Устанавливает v1 в транзакции владельца; повтор сохраняет данные.

    Args:
        connection: административное соединение; commit принадлежит вызывающему.
        schema: отдельная schema транспорта, не public.
        app_role: существующая runtime роль, не владелец и без BYPASSRLS.

    Raises:
        psycopg.Error: ошибка DDL; вызывающий откатывает всю миграцию.
        ValueError: публичная/системная schema или роль владельца недопустима.
    """
    from psycopg import sql

    if not schema or schema == "public" or schema.startswith("pg_"):
        raise ValueError("требуется отдельная schema транспорта")
    owner = connection.execute("SELECT current_user").fetchone()
    if owner is None or owner[0] == app_role:
        raise ValueError("runtime роль не должна владеть таблицами")
    connection.execute(
        sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema))
    )
    connection.execute(
        sql.SQL("REVOKE CREATE ON SCHEMA {} FROM PUBLIC").format(sql.Identifier(schema))
    )
    connection.execute(
        sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
            sql.Identifier(schema), sql.Identifier(app_role)
        )
    )
    for table, columns in _TABLES.items():
        target = sql.Identifier(schema, table)
        connection.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                target, sql.SQL(columns)
            )
        )
        connection.execute(
            sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(target)
        )
        connection.execute(
            sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(target)
        )
        connection.execute(
            sql.SQL("DROP POLICY IF EXISTS tenant_isolation ON {}").format(target)
        )
        connection.execute(
            sql.SQL(
                "CREATE POLICY tenant_isolation ON {} USING (tenant_id = "
                "current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = "
                "current_setting('app.tenant_id', true))"
            ).format(target)
        )
        connection.execute(sql.SQL("REVOKE ALL ON {} FROM PUBLIC").format(target))
        connection.execute(
            sql.SQL("REVOKE ALL ON {} FROM {}").format(target, sql.Identifier(app_role))
        )
        privileges = (
            "SELECT, INSERT, UPDATE"
            if table in {"topics", "subscriptions"}
            else "SELECT, INSERT"
        )
        connection.execute(
            sql.SQL("GRANT {} ON {} TO {}").format(
                sql.SQL(privileges), target, sql.Identifier(app_role)
            )
        )
    connection.execute(
        sql.SQL("""CREATE OR REPLACE FUNCTION {}() RETURNS trigger
        LANGUAGE plpgsql AS $guard$ BEGIN
        RAISE EXCEPTION 'audit.immutable_violation: immutable transport record';
        END; $guard$""").format(sql.Identifier(schema, "immutable_guard"))
    )
    for table in ("outbox", "audit", "inbox"):
        target = sql.Identifier(schema, table)
        connection.execute(
            sql.SQL(
                "CREATE OR REPLACE TRIGGER immutable_guard BEFORE UPDATE OR "
                "DELETE ON {} FOR EACH ROW EXECUTE FUNCTION {}()"
            ).format(target, sql.Identifier(schema, "immutable_guard"))
        )
